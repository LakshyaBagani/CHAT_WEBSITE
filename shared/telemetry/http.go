package telemetry

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"
)

// WrapHTTP adds traces and http_server_duration_seconds to a router. Pass the
// http.ServeMux itself: the route label is the pattern it matched, because a
// real path contains ids.
//
// WebSocket upgrades are neither traced nor measured. They last for hours, and
// each frame has its own trace.
//
// waiting are the routes that keep a request waiting on purpose, as in the mux.
// LogProblems does not call them slow.
func (t *Telemetry) WrapHTTP(mux http.Handler, waiting ...string) http.Handler {
	measured := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		mux.ServeHTTP(sw, r)

		route, took := routeOf(r), time.Since(start)
		trace.SpanFromContext(r.Context()).SetName(route)
		t.metrics.httpServer.WithLabelValues(route, strconv.Itoa(sw.status)).Observe(took.Seconds())
		t.problems.request(r.Context(), route, sw.status, took, slices.Contains(waiting, route))
	})
	traced := otelhttp.NewHandler(measured, "http",
		otelhttp.WithTracerProvider(t.traces), otelhttp.WithPropagators(t.propagator))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			mux.ServeHTTP(sw, r)
			t.problems.request(r.Context(), routeOf(r), sw.status, time.Since(start), true) // it can be refused
			return
		}
		traced.ServeHTTP(w, r)
	})
}

// routeOf returns the pattern that the mux has found.
func routeOf(r *http.Request) string {
	if r.Pattern == "" {
		return "unmatched"
	}
	return r.Pattern
}

// statusWriter remembers the status code of the answer.
type statusWriter struct {
	http.ResponseWriter
	status  int
	written bool
}

func (w *statusWriter) WriteHeader(code int) {
	// 1xx answers are followed by the real one.
	if !w.written && code >= http.StatusOK {
		w.status, w.written = code, true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	w.written = true
	return w.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach Flush and the deadlines.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
