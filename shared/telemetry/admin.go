package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	checkTimeout    = 2 * time.Second
	adminStopWithin = 3 * time.Second
)

// Check answers whether the server can work. It should look only at what this
// service owns, for example its database: a failing neighbour must not take
// this server out of service as well.
type Check func(ctx context.Context) error

// Admin is the server on the admin port: /healthz, /readyz and /metrics, and
// /debug/pprof/ if Options.Profiles asks for it.
type Admin struct {
	mux      *http.ServeMux
	ready    Check
	draining atomic.Bool
}

// NewAdmin makes the admin server. ready may be nil.
func (t *Telemetry) NewAdmin(ready Check) *Admin {
	a := &Admin{mux: http.NewServeMux(), ready: ready}
	a.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n")) // the caller left: nothing to do
	})
	a.mux.HandleFunc("GET /readyz", a.serveReady)
	a.mux.Handle("GET /metrics", promhttp.HandlerFor(t.Registry, promhttp.HandlerOpts{Registry: t.Registry}))
	if t.profiles {
		a.mux.HandleFunc("GET /debug/pprof/", pprof.Index) // heap, allocs, goroutine, mutex, block
		a.mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	}
	return a
}

// Handle adds a page, for example a list of test messages in development. Call
// it before Run.
func (a *Admin) Handle(pattern string, h http.Handler) { a.mux.Handle(pattern, h) }

// Drain makes /readyz fail from now on, so that no new requests are sent here.
// It is the first step of a shutdown.
func (a *Admin) Drain() { a.draining.Store(true) }

func (a *Admin) ServeHTTP(w http.ResponseWriter, r *http.Request) { a.mux.ServeHTTP(w, r) }

func (a *Admin) serveReady(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
		return
	}
	if a.ready != nil {
		ctx, cancel := context.WithTimeout(r.Context(), checkTimeout)
		defer cancel()
		if err := a.ready(ctx); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
	}
	_, _ = w.Write([]byte("ready\n"))
}

// Run serves on addr until ctx ends. Stop it after everything else, so that
// the last metrics and /readyz can still be read during a shutdown.
func (a *Admin) Run(ctx context.Context, addr string) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("admin server: %w", err)
	}
	return a.serve(ctx, listener)
}

func (a *Admin) serve(ctx context.Context, listener net.Listener) error {
	server := &http.Server{Handler: a, ReadHeaderTimeout: 5 * time.Second}
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }() // ends with Shutdown or Close

	select {
	case err := <-failed:
		return fmt.Errorf("admin server: %w", err)
	case <-ctx.Done():
	}
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), adminStopWithin)
	defer cancel()
	err := server.Shutdown(stop)
	if err != nil {
		err = errors.Join(err, server.Close())
	}
	<-failed
	if err != nil {
		return fmt.Errorf("admin server: stop: %w", err)
	}
	return nil
}
