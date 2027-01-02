// Command load tests the chat backend from two users to very many. See the
// README next to go.mod.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
)

type command struct {
	name, about string
	run         func(ctx context.Context, args []string) error
}

var commands = []command{
	{"dry-run", "show a plan and check it, without any connection", dryRun},
	{"verify", "check the plan for the goal and its gates, without any connection; with -run, whether a run has met it", verify},
	{"worker", "play users; waits for a controller", playUsers},
	{"agent", "collect the logs of this machine and show how busy it is", watchMachine},
	{"monitor", "collect the logs, metrics and problems of all machines", watchAll},
	{"run", "run a plan with the workers of a config file", runPlan},
	{"audit", "check again that every confirmed message has arrived", auditAgain},
	{"logs", "search the logs of all machines", searchLogs},
	{"report", "write the summary of a run, and close it", writeReport},
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := start(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "load:", err)
		os.Exit(1)
	}
}

func start(ctx context.Context, args []string) error {
	if len(args) > 0 {
		if i := slices.IndexFunc(commands, func(c command) bool { return c.name == args[0] }); i >= 0 {
			return commands[i].run(ctx, args[1:])
		}
	}
	var b strings.Builder
	for _, c := range commands {
		fmt.Fprintf(&b, "  load %-8s %s\n", c.name, c.about)
	}
	return fmt.Errorf("choose a command; -h after it shows its options\n%s", b.String())
}

// options reads the options of a command, which takes nothing else.
func options(name string, args []string, set func(f *flag.FlagSet)) error {
	f := flag.NewFlagSet("load "+name, flag.ContinueOnError)
	set(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() > 0 {
		return fmt.Errorf("%s: what is %q?", name, f.Arg(0))
	}
	return nil
}

func logger() *slog.Logger { return slog.New(slog.NewJSONHandler(os.Stderr, nil)) }

// token is the secret that all parts of a test share.
func token() (access.Token, error) {
	t := access.Token(os.Getenv(access.Variable))
	return t, t.Check()
}

// version is the commit of this program.
func version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	commit, changed := "unknown", ""
	for _, s := range info.Settings {
		switch {
		case s.Key == "vcs.revision":
			commit = s.Value[:min(len(s.Value), 12)]
		case s.Key == "vcs.modified" && s.Value == "true":
			changed = " with changes"
		}
	}
	return commit + changed
}

const goodbye = 5 * time.Second

// serve answers until ctx ends.
func serve(ctx context.Context, address string, h http.Handler, log *slog.Logger) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", address)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	ended := make(chan error, 1)
	go func() { ended <- server.Serve(listener) }()
	log.Info("ready", "address", listener.Addr().String())
	select {
	case err := <-ended:
		return err
	case <-ctx.Done():
	}
	last, cancel := context.WithTimeout(context.WithoutCancel(ctx), goodbye)
	defer cancel()
	if err := server.Shutdown(last); err != nil {
		_ = server.Close()
	}
	return nil
}
