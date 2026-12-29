package repair

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	shellLimit  = 2 * time.Minute // for one order
	mostPrinted = 64 << 10        // bytes that are looked at
	afterKill   = 5 * time.Second // for a command that does not end
)

// Shell gives orders to a laptop, where all programs run on one machine. It runs
// one shell command, such as "test/load/local.sh repair", and the document, the
// service and the token follow as its last arguments. The command does nothing for a
// token that it has seen before.
type Shell struct {
	command  string
	services []string
	running  sync.WaitGroup

	mu      sync.Mutex
	results map[string]Result // by token
}

// NewShell is for a command and the services that it may start again, such as
// chat-2.
func NewShell(command string, services []string) *Shell {
	return &Shell{command: command, services: services, results: map[string]Result{}}
}

// Send starts the command and does not wait for its end. The command goes on if
// ctx ends: Close waits for it.
func (s *Shell) Send(ctx context.Context, o Order) (Result, error) {
	r := Result{Token: o.Token, Status: Failed}
	kind := kindOf(o.Target.Service)
	switch {
	case o.Document != Diagnose && o.Document != Restart:
		return r, fmt.Errorf("shell: %q is not a document", o.Document)
	case !goodToken.MatchString(o.Token):
		return r, errors.New("shell: the order has no good token")
	case kind != Stopped && kind != Member || !slices.Contains(s.services, o.Target.Service):
		return r, fmt.Errorf("shell: %q may not be started again", o.Target.Service)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.results[o.Token]; ok {
		return old, nil
	}
	r.Status = Running
	s.results[o.Token] = r
	s.running.Go(func() { s.run(context.WithoutCancel(ctx), o) })
	return r, nil
}

func (s *Shell) run(ctx context.Context, o Order) {
	ctx, cancel := context.WithTimeout(ctx, shellLimit)
	defer cancel()
	out := &tail{}
	// The operator writes the command. The other three are checked in Send, and the
	// shell never reads them as a part of it.
	cmd := exec.CommandContext(ctx, "sh", "-c", s.command+` "$@"`, "repair", string(o.Document), o.Target.Service, o.Token) //nolint:gosec // see above
	cmd.Stdout, cmd.Stderr, cmd.WaitDelay = out, out, afterKill
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")} // none of our secrets
	r := Result{Token: o.Token, Status: Done}
	if err := cmd.Run(); err != nil {
		r.Status = Failed
		out.Write([]byte("\n" + err.Error())) //nolint:errcheck // it cannot fail
	}
	r.Text = clean(out.String())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.results[o.Token] = r
}

// Find says how an order went. It knows only those that this program has sent.
func (s *Shell) Find(_ context.Context, o Order) (Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.results[o.Token]; ok {
		return r, nil
	}
	return Result{Token: o.Token, Status: Unclear}, nil
}

// Close waits for the last command.
func (s *Shell) Close() { s.running.Wait() }

// tail keeps the end of what is printed.
type tail struct {
	kept []byte
	cut  bool
}

func (t *tail) Write(b []byte) (int, error) {
	t.kept = append(t.kept, b...)
	if over := len(t.kept) - mostPrinted; over > 0 {
		t.kept, t.cut = slices.Clone(t.kept[over:]), true
	}
	return len(b), nil
}

// String leaves out the first line if it is not whole: half a secret does not look
// like one.
func (t *tail) String() string {
	text := string(t.kept)
	if t.cut {
		_, text, _ = strings.Cut(text, "\n")
	}
	return text
}
