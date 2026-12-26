// Package agent runs on every machine of a test. It collects all log lines of
// the containers and of the system, and shows how busy the machine is. The
// monitor fetches both. The lines stay on this disk too, so nothing is lost when
// the monitor is gone for a while.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/host"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
)

// Options say what there is on this machine.
type Options struct {
	Data    string        // folder for the lines
	Docker  string        // the socket; empty if there is no Docker
	Project string        // only the containers of this Compose project
	Disks   []string      // paths whose space is watched
	Since   time.Duration // how much older lines are wanted at the first start
	Log     *slog.Logger
}

// Agent collects. Make it with New and start it with Run.
type Agent struct {
	Options

	docker *docker
	spool  *spool

	mu        sync.Mutex
	last      map[string]time.Time // container, or journal, to the time of its last line
	following map[string]bool
	failed    int64 // lines that could not be written
}

const (
	lookEvery = 2 * time.Second
	journalID = "journal"
	lastFile  = "last.json"
	mostLogs  = 8 << 20 // in one answer
)

// New opens the folder.
func New(o Options) (*Agent, error) {
	s, err := newSpool(filepath.Join(o.Data, "spool"), spoolEach, spoolFiles)
	if err != nil {
		return nil, fmt.Errorf("agent: %w", err)
	}
	a := &Agent{Options: o, spool: s, last: map[string]time.Time{}, following: map[string]bool{}}
	if o.Docker != "" {
		a.docker = newDocker(o.Docker, o.Project)
	}
	raw, err := os.ReadFile(filepath.Join(o.Data, lastFile))
	if err == nil {
		err = json.Unmarshal(raw, &a.last)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		o.Log.Warn("where the lines ended is not known, so some can come twice", "err", err)
	}
	return a, nil
}

// Run collects until ctx ends.
func (a *Agent) Run(ctx context.Context) error {
	start := time.Now()
	var g sync.WaitGroup
	if _, err := exec.LookPath("journalctl"); err == nil {
		g.Go(func() {
			a.again(ctx, journalID, func() error {
				return journal(ctx, a.since(journalID, start), func(e logs.Entry) { a.keep(journalID, e) })
			})
		})
	}
	every := time.NewTicker(lookEvery)
	defer every.Stop()
	complained := false
	for ctx.Err() == nil {
		if a.docker != nil {
			list, err := a.docker.list(ctx)
			if err != nil && !complained && ctx.Err() == nil {
				a.Log.Warn("Docker does not answer", "err", err)
			}
			complained = err != nil
			for _, c := range list {
				if a.begin(c.ID) {
					g.Go(func() {
						defer a.done(c.ID)
						a.container(ctx, c, start)
					})
				}
			}
		}
		a.save()
		select {
		case <-ctx.Done():
		case <-every.C:
		}
	}
	g.Wait()
	a.save()
	return a.spool.close()
}

// begin is false if a container is followed already.
func (a *Agent) begin(id string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.following[id] {
		return false
	}
	a.following[id] = true
	return true
}

func (a *Agent) done(id string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.following, id)
}

// container follows one until it stops. If it starts again, Run comes back to
// it.
func (a *Agent) container(ctx context.Context, c container, start time.Time) {
	service, level := c.service(), logs.Level("")
	err := a.docker.follow(ctx, c, a.since(c.ID, start), func(at time.Time, text string) {
		level = logs.LevelOf(text, level)
		a.keep(c.ID, logs.Entry{Time: at, Service: service, Level: level, Text: text})
	})
	if err != nil && ctx.Err() == nil {
		a.Log.Warn("the log of a container broke off", "service", service, "err", err)
	}
	a.pause(ctx) // a stopped container has an end at once
}

func (a *Agent) pause(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(lookEvery):
	}
}

// again repeats something that should never end.
func (a *Agent) again(ctx context.Context, what string, do func() error) {
	for ctx.Err() == nil {
		if err := do(); err != nil && ctx.Err() == nil {
			a.Log.Warn("a log broke off", "log", what, "err", err)
		}
		a.pause(ctx)
	}
}

// since is the time from which lines are missing.
func (a *Agent) since(id string, start time.Time) time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	if last, ok := a.last[id]; ok {
		return last.Add(1)
	}
	return start.Add(-a.Since)
}

func (a *Agent) keep(id string, e logs.Entry) {
	err := a.spool.add(e)
	a.mu.Lock()
	defer a.mu.Unlock()
	if err != nil {
		if a.failed++; a.failed == 1 {
			a.Log.Error("log lines are lost", "err", err)
		}
		return
	}
	if e.Time.After(a.last[id]) {
		a.last[id] = e.Time
	}
}

// save notes how far the logs have been read, for the next start.
func (a *Agent) save() {
	a.mu.Lock()
	last := maps.Clone(a.last)
	a.mu.Unlock()
	raw, err := json.Marshal(last)
	if err == nil {
		path := filepath.Join(a.Data, lastFile)
		if err = os.WriteFile(path+".new", raw, 0o600); err == nil {
			err = os.Rename(path+".new", path)
		}
	}
	if err != nil {
		a.Log.Warn("where the lines end cannot be saved", "err", err)
	}
}

// Headers of the answer with log lines.
const (
	NextHeader = "X-Next" // the place to go on
	NowHeader  = "X-Now"  // the clock of the machine
)

// Handler shows the metrics to everybody, and the lines to those who pass guard.
func (a *Agent) Handler(guard func(http.Handler) http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", prom.Handler(a.samples))
	mux.Handle("GET /v1/logs", guard(http.HandlerFunc(a.lines)))
	return mux
}

func (a *Agent) lines(w http.ResponseWriter, r *http.Request) {
	from, err := ParsePlace(r.URL.Query().Get("from"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var body buffer
	next, err := a.spool.read(&body, from, mostLogs)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set(NextHeader, next.String())
	w.Header().Set(NowHeader, time.Now().UTC().Format(time.RFC3339Nano))
	w.Header().Set("Content-Type", "application/x-ndjson")
	_, _ = w.Write(body)
}

type buffer []byte

func (b *buffer) Write(p []byte) (int, error) { *b = append(*b, p...); return len(p), nil }

// samples are asked for by Prometheus every ten seconds.
func (a *Agent) samples(ctx context.Context) []prom.Sample {
	list := host.Samples(ctx, a.Disks)
	if a.docker != nil {
		containers, err := a.docker.list(ctx)
		if err != nil {
			a.Log.Warn("the containers cannot be counted", "err", err)
		}
		all := make([][]prom.Sample, len(containers))
		var g sync.WaitGroup
		for i, c := range containers {
			g.Go(func() { all[i] = a.docker.samples(ctx, c) })
		}
		g.Wait()
		for _, s := range all {
			list = append(list, s...)
		}
	}
	a.spool.mu.Lock()
	lines, dropped := a.spool.lines, a.spool.dropped
	a.spool.mu.Unlock()
	a.mu.Lock()
	defer a.mu.Unlock()
	return append(list,
		prom.Sample{Name: "agent_log_lines_total", Value: float64(lines)},
		prom.Sample{Name: "agent_log_files_dropped_total", Value: float64(dropped)},
		prom.Sample{Name: "agent_log_lines_failed_total", Value: float64(a.failed)})
}
