package main

import (
	"context"
	"flag"
	"net/http"
	"os"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/agent"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

func playUsers(ctx context.Context, args []string) error {
	listen, data := "127.0.0.1:7070", "load-worker"
	err := options("worker", args, func(f *flag.FlagSet) {
		f.StringVar(&listen, "listen", listen, "address for the controller")
		f.StringVar(&data, "data", data, "folder for the evidence")
	})
	if err != nil {
		return err
	}
	secret, err := token()
	if err != nil {
		return err
	}
	log := logger()
	w := worker.New(data, log)
	defer w.Close()
	return serve(ctx, listen, secret.Guard(w.Handler()), log)
}

func watchMachine(ctx context.Context, args []string) error {
	listen, disks := "127.0.0.1:7071", "/"
	o := agent.Options{Data: "load-agent", Since: 24 * time.Hour, Log: logger()}
	err := options("agent", args, func(f *flag.FlagSet) {
		f.StringVar(&listen, "listen", listen, "address for the monitor and Prometheus")
		f.StringVar(&o.Data, "data", o.Data, "folder for the log lines")
		f.StringVar(&o.Docker, "docker", o.Docker, "socket of Docker; empty without Docker")
		f.StringVar(&o.Project, "project", o.Project, "only the containers of this Compose project")
		f.StringVar(&disks, "disk", disks, "paths whose space is watched, with commas")
		f.DurationVar(&o.Since, "since", o.Since, "how old the first lines may be")
	})
	if err != nil {
		return err
	}
	secret, err := token()
	if err != nil {
		return err
	}
	o.Disks = strings.Split(disks, ",")
	a, err := agent.New(o)
	if err != nil {
		return err
	}
	return both(ctx, a.Run, listen, a.Handler(secret.Guard), o)
}

// both does the work and answers questions about it, until one of them ends.
func both(ctx context.Context, work func(context.Context) error, listen string, h http.Handler, o agent.Options) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return work(ctx) })
	g.Go(func() error { return serve(ctx, listen, h, o.Log) })
	return g.Wait()
}

func watchAll(ctx context.Context, args []string) error {
	config, listen := "run.json", "127.0.0.1:7072"
	o := monitor.Options{Dir: "monitor", RedisPassword: os.Getenv("LOAD_REDIS_PASSWORD"), PostgresPassword: os.Getenv("LOAD_POSTGRES_PASSWORD"), Log: logger()}
	err := options("monitor", args, func(f *flag.FlagSet) {
		f.StringVar(&config, "config", config, "the file with all addresses")
		f.StringVar(&listen, "listen", listen, "address for the controller and Prometheus")
		f.StringVar(&o.Dir, "out", o.Dir, "folder for the logs and all that is noticed")
	})
	if err != nil {
		return err
	}
	if o.Token, err = token(); err != nil {
		return err
	}
	if o.Site, err = site.Load(ctx, config); err != nil {
		return err
	}
	m, err := monitor.New(o)
	if err != nil {
		return err
	}
	if err := m.Check(ctx); err != nil {
		return err
	}
	return both(ctx, m.Run, listen, m.Handler(), agent.Options{Log: o.Log})
}
