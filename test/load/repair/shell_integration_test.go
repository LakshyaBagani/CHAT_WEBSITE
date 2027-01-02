//go:build integration

package repair

import (
	"os/exec"
	"strings"
	"testing"
	"time"
)

// A real container of our own that has ended is started again: the same one, with
// what it has written before.
func TestRow10ShellRestartsARealContainer(t *testing.T) {
	docker := func(args ...string) string {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), "docker", args...).CombinedOutput() //nolint:gosec // fixed words
		if err != nil {
			t.Fatalf("docker %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	const name = "chatload-repair-test"
	id := docker("run", "--detach", "--quiet", "--name", name, "--network", "none", "busybox:latest", "sh", "-c", "echo again >> /kept; trap 'exit 0' TERM; while :; do sleep 0.1; done")
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "--force", "--volumes", name).Run() }) //nolint:gosec,noctx // a fixed word
	docker("kill", name)
	command, _ := script(t, `case $1 in
diagnose) docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' `+name+` ;;
restart) docker restart `+name+` ;;
esac`)
	s := NewShell(command, []string{"chat-1"})
	defer s.Close()

	state := New("test")
	c := Case{Kind: Stopped, Target: Target{"local", "chat-1"}, Why: "chat-1 does not answer"}
	var last *Result
	orders := 0
	for at := time.Minute; orders < 2 || state.Order != nil; at += tick {
		d := state.Next(Input{At: at, Cases: []Case{c}, Result: last})
		if d.GiveUp != "" {
			t.Fatal(d.GiveUp)
		}
		if d.Order != nil {
			orders++
			if _, err := s.Send(t.Context(), *d.Order); err != nil {
				t.Fatal(err)
			}
			s.Close() // the clock is made up, but the container is not
		}
		if state.Order != nil {
			r, _ := s.Find(t.Context(), *state.Order)
			last = &r
			t.Logf("%s: %s %q", r.Token, r.Status, r.Text)
		}
	}
	if got := docker("inspect", "--format", "{{.Id}} {{.State.Running}}", name); got != id+" true" {
		t.Errorf("it is %s", got)
	}
	if got := docker("exec", name, "cat", "/kept"); got != "again\nagain" {
		t.Errorf("its disk holds %q", got)
	}
}
