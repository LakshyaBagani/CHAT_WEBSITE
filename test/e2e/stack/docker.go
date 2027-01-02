package stack

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	project      = "chatapp"
	projectLabel = "label=com.docker.compose.project=" + project
	serviceLabel = "label=com.docker.compose.service="
	dockerWait   = 60 * time.Second
	recoverWait  = 90 * time.Second // the longest wait before a client tries again is a minute
)

// Docker stops and starts containers of this project, and no others. It
// remembers what it has touched, so that Restore can put everything back.
type Docker struct {
	mu      sync.Mutex
	touched []string // services
}

func docker(ctx context.Context, args ...string) (string, error) {
	if !Local() {
		return "", errors.New("no containers: the servers are somewhere else")
	}
	ctx, cancel := context.WithTimeout(ctx, dockerWait)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

// container finds the one container of a service.
func container(ctx context.Context, service string) (string, error) {
	out, err := docker(ctx, "ps", "--all", "--quiet", "--filter", projectLabel, "--filter", serviceLabel+service)
	if err != nil {
		return "", err
	}
	if ids := strings.Fields(out); len(ids) == 1 {
		return ids[0], nil
	}
	return "", fmt.Errorf("the project %s does not have exactly one container of %s; run make up", project, service)
}

func (d *Docker) do(ctx context.Context, service string, args ...string) error {
	id, err := container(ctx, service)
	if err != nil {
		return err
	}
	d.mu.Lock()
	if !slices.Contains(d.touched, service) {
		d.touched = append(d.touched, service)
	}
	d.mu.Unlock()
	if _, err := docker(ctx, append(args, id)...); err != nil {
		return fmt.Errorf("%s: %w", service, err)
	}
	return nil
}

// Kill ends a service like a crash, with SIGKILL.
func (d *Docker) Kill(ctx context.Context, service string) error {
	return d.do(ctx, service, "kill", "--signal", "KILL")
}

// Stop ends a service as an update would, with SIGTERM.
func (d *Docker) Stop(ctx context.Context, service string) error {
	return d.do(ctx, service, "stop")
}

// Pause freezes a service.
func (d *Docker) Pause(ctx context.Context, service string) error {
	return d.do(ctx, service, "pause")
}

// Unpause lets it go on.
func (d *Docker) Unpause(ctx context.Context, service string) error {
	return d.do(ctx, service, "unpause")
}

// Start starts a service that was stopped or killed.
func (d *Docker) Start(ctx context.Context, service string) error {
	return d.do(ctx, service, "start")
}

// health is "running/healthy", "paused/healthy", "exited/none" and so on.
func health(ctx context.Context, service string) (string, error) {
	id, err := container(ctx, service)
	if err != nil {
		return "", err
	}
	return docker(ctx, "inspect", "--format", "{{.State.Status}}/{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}", id)
}

// WaitHealthy waits until a service works, or ctx ends.
func WaitHealthy(ctx context.Context, service string) error {
	for {
		state, err := health(ctx, service)
		if err == nil && (state == "running/healthy" || state == "running/none") {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(fmt.Errorf("%s is %s: %w", service, state, ctx.Err()), err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// Restore puts back every service that was touched, and waits until the whole
// project works. A service that does not recover by itself is restarted, and
// that is an error. It can be called at any time and more than once.
func (d *Docker) Restore(ctx context.Context) error {
	d.mu.Lock()
	touched := slices.Clone(d.touched)
	d.mu.Unlock()
	if len(touched) == 0 {
		return nil
	}
	var problems []error
	for _, service := range touched {
		state, err := health(ctx, service)
		switch {
		case err != nil:
		case strings.HasPrefix(state, "paused/"):
			err = d.Unpause(ctx, service)
		case strings.HasPrefix(state, "exited/"), strings.HasPrefix(state, "created/"):
			err = d.Start(ctx, service)
		}
		problems = append(problems, err)
	}
	running, err := docker(ctx, "ps", "--filter", projectLabel, "--format", `{{.Label "com.docker.compose.service"}}`)
	problems = append(problems, err)
	deadline := time.Now().Add(recoverWait) // for all of them together
	for _, service := range strings.Fields(running) {
		// At least a few seconds, so that a service that works is never restarted
		// because another one took all the time.
		limit := max(time.Until(deadline), 5*time.Second)
		recovery, cancel := context.WithTimeout(ctx, limit)
		err := WaitHealthy(recovery, service)
		cancel()
		if err == nil {
			continue
		}
		problems = append(problems, fmt.Errorf("%s did not recover within %v and was restarted", service, recoverWait), d.do(ctx, service, "restart"), WaitHealthy(ctx, service))
	}
	return errors.Join(problems...)
}

// AgeUnlinkedFile lets an hour pass for a file whose last message was deleted. The
// Media service deletes such a file one hour later, which is too long for a
// test. It reports whether the file has really lost its last link.
func AgeUnlinkedFile(ctx context.Context, fileID string) (bool, error) {
	if !Local() {
		return false, errors.New("only for the local installation")
	}
	if strings.Trim(fileID, "0123456789abcdef-") != "" {
		return false, errors.New("not a file id")
	}
	id, err := container(ctx, "postgres")
	if err != nil {
		return false, err
	}
	out, err := docker(ctx, "exec", id, "psql", "--username", "postgres", "--dbname", "media_db", "--no-psqlrc", "--quiet", "--tuples-only", "--no-align",
		"--command", "UPDATE files SET unlinked_at = unlinked_at - interval '61 minutes' WHERE id = '"+fileID+"' AND unlinked_at IS NOT NULL AND unlinked_at > now() - interval '1 minute' RETURNING 1")
	return out == "1", err
}
