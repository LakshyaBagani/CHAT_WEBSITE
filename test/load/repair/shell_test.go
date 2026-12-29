package repair

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// script is a command that writes down how it was called.
func script(t *testing.T, body string) (command, calls string) {
	t.Helper()
	dir := t.TempDir()
	command, calls = filepath.Join(dir, "repair.sh"), filepath.Join(dir, "calls")
	if err := os.WriteFile(command, []byte("#!/bin/sh\necho \"$@\" >> "+calls+"\n"+body+"\n"), 0o700); err != nil { //nolint:gosec // it must run
		t.Fatal(err)
	}
	return command, calls
}

func TestShell(t *testing.T) {
	t.Setenv("LOAD_TOKEN", "a-secret-for-the-tests")
	command, calls := script(t, `echo "token=${LOAD_TOKEN:-none}, state of $3: exited"; [ "$1 $2" = "here diagnose" ]`)
	s := NewShell(command+" here", []string{"chat-2", "postgres"}) // with a first argument of its own
	defer s.Close()
	diagnose := Order{Token: "run-7-1-diagnose-chat-2", Document: Diagnose, Target: Target{"local", "chat-2"}}
	restart := Order{Token: "run-7-2-restart-chat-2", Document: Restart, Target: Target{"local", "chat-2"}}
	if r, err := s.Find(t.Context(), diagnose); err != nil || r.Status != Unclear {
		t.Errorf("before it was sent: %+v, %v", r, err)
	}
	for _, o := range []Order{diagnose, restart, restart} { // the same token never does anything twice
		if r, err := s.Send(t.Context(), o); err != nil || r.Token != o.Token {
			t.Errorf("%+v, %v", r, err)
		}
	}
	s.Close()
	if r, _ := s.Find(t.Context(), diagnose); r.Status != Done || !strings.Contains(r.Text, "state of chat-2: exited") || strings.Contains(r.Text, "a-secret") {
		t.Errorf("%+v", r)
	}
	if r, _ := s.Find(t.Context(), restart); r.Status != Failed || !strings.Contains(r.Text, "exit status 1") {
		t.Errorf("%+v", r)
	}
	raw, err := os.ReadFile(calls)
	if err != nil || strings.Count(string(raw), "\n") != 2 || !strings.Contains(string(raw), "here restart chat-2 run-7-2-restart-chat-2\n") {
		t.Errorf("%q, %v", raw, err)
	}

	for name, o := range map[string]Order{
		"another service":  {Token: "run-7-3-x", Document: Restart, Target: Target{"local", "chat-1"}},
		"a database":       {Token: "run-7-4-x", Document: Restart, Target: Target{"local", "postgres"}},
		"another document": {Token: "run-7-5-x", Document: "delete", Target: Target{"local", "chat-2"}},
		"a bad token":      {Token: "a b", Document: Restart, Target: Target{"local", "chat-2"}},
	} {
		if r, err := s.Send(t.Context(), o); err == nil || r.Status != Failed {
			t.Errorf("%s: %+v, %v", name, r, err)
		}
	}
}

func TestShellWithoutItsCommand(t *testing.T) {
	s := NewShell(filepath.Join(t.TempDir(), "nothing"), []string{"chat-1"})
	o := Order{Token: "run-7-1-diagnose-chat-1", Document: Diagnose, Target: Target{"local", "chat-1"}}
	if _, err := s.Send(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if r, _ := s.Find(t.Context(), o); r.Status != Failed {
		t.Errorf("%+v", r)
	}
}

func TestTailLeavesOutHalfALine(t *testing.T) {
	out := &tail{}
	for range 3 {
		_, _ = out.Write([]byte("password=" + strings.Repeat("p", mostPrinted/2) + "\n"))
	}
	_, _ = out.Write([]byte("the end"))
	if text := clean(out.String()); strings.Contains(text, "ppp") || !strings.HasSuffix(text, "the end") {
		t.Errorf("%.80q", text)
	}
}
