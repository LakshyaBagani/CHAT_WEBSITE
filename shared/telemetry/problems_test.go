package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const slowLimit = time.Second

// logOf returns telemetry whose lines can be read as they are in production.
func logOf(t *testing.T, slow time.Duration) (*Telemetry, func() []map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	tel := newTelemetry(t, "")
	tel.LogProblems(logging.New(&buf, logging.Options{Service: "user", Instance: "user-1"}, tel.LogHandler()), slow)
	return tel, func() (lines []map[string]any) {
		t.Helper()
		for text := range strings.Lines(buf.String()) {
			var line map[string]any
			if err := json.Unmarshal([]byte(text), &line); err != nil {
				t.Fatalf("line %q is not JSON: %v", text, err)
			}
			for _, always := range []string{"time", "level", "service", "instance", "span_id"} {
				delete(line, always)
			}
			lines = append(lines, line)
		}
		buf.Reset()
		return lines
	}
}

// expect compares the lines without their trace ids.
func expect(t *testing.T, got []map[string]any, want ...map[string]any) {
	t.Helper()
	for _, line := range got {
		delete(line, "trace_id")
	}
	if !slices.EqualFunc(got, want, func(a, b map[string]any) bool { return maps.Equal(a, b) }) {
		t.Errorf("the lines are\n%v\nwant\n%v", got, want)
	}
}

func TestHTTPProblems(t *testing.T) {
	const route, waiting = "GET /v1/devices/{id}", "GET /v1/link/sessions/{link_id}"
	tests := map[string]struct {
		path    string
		upgrade bool
		left    bool // the caller did not wait for the answer
		status  int
		takes   time.Duration
		message string // empty: no line
	}{
		"fine":                      {path: "/v1/devices/7f3c", status: 200, takes: slowLimit - 1},
		"refused":                   {path: "/v1/devices/7f3c", status: 404},
		"too many":                  {path: "/v1/devices/7f3c", status: 429},
		"defect":                    {path: "/v1/devices/7f3c", status: 500, message: "failed"},
		"overload":                  {path: "/v1/devices/7f3c", status: 503, takes: 20 * time.Millisecond, message: "failed"},
		"slow":                      {path: "/v1/devices/7f3c", status: 200, takes: slowLimit, message: "slow"},
		"slow and failed":           {path: "/v1/devices/7f3c", status: 503, takes: 3 * slowLimit, message: "failed"},
		"the caller left":           {path: "/v1/devices/7f3c", status: 503, left: true},
		"the caller left after 10s": {path: "/v1/devices/7f3c", status: 503, takes: 10 * time.Second, left: true, message: "slow"},
		"waits on purpose":          {path: "/v1/link/sessions/7f3c", status: 200, takes: 25 * time.Second},
		"waits and fails":           {path: "/v1/link/sessions/7f3c", status: 503, takes: 25 * time.Second, message: "failed"},
		"WebSocket for hours":       {path: "/v1/devices/7f3c", upgrade: true, status: 101, takes: 5 * time.Hour},
		"WebSocket refused":         {path: "/v1/devices/7f3c", upgrade: true, status: 503, message: "failed"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tel, lines := logOf(t, slowLimit)
				ctx, leave := context.WithCancel(t.Context())
				defer leave()
				answer := func(w http.ResponseWriter, _ *http.Request) {
					time.Sleep(tt.takes)
					if tt.left {
						leave()
					}
					w.WriteHeader(tt.status)
				}
				mux := http.NewServeMux()
				mux.HandleFunc(route, answer)
				mux.HandleFunc(waiting, answer)
				r := httptest.NewRequestWithContext(ctx, "GET", tt.path+"?phone=%2B14155550123", nil)
				if tt.upgrade {
					r.Header.Set("Upgrade", "websocket")
				}
				tel.WrapHTTP(mux, waiting).ServeHTTP(httptest.NewRecorder(), r)

				if tt.message == "" {
					expect(t, lines())
					return
				}
				want := map[string]any{"msg": tt.message, "kind": "http", "route": route,
					"status": float64(tt.status), "duration_ms": float64(tt.takes.Milliseconds())}
				if strings.Contains(tt.path, "link") {
					want["route"] = waiting
				}
				expect(t, lines(), want)
			})
		})
	}
}

func TestRPCProblems(t *testing.T) {
	failures := []codes.Code{codes.Unknown, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Unimplemented,
		codes.Internal, codes.Unavailable, codes.DataLoss}
	const method = "/chat.v1.ChatService/Send"
	synctest.Test(t, func(t *testing.T) {
		tel, lines := logOf(t, slowLimit)
		for code := codes.OK; code <= codes.Unauthenticated; code++ {
			for _, stream := range []bool{false, true} {
				tel.problems.call(t.Context(), method, code, slowLimit-1, stream)
				if !slices.Contains(failures, code) {
					expect(t, lines())
					continue
				}
				expect(t, lines(), map[string]any{"msg": "failed", "kind": "rpc", "method": method, "code": code.String(), "duration_ms": 999.0})
			}
		}
		tel.problems.call(t.Context(), method, codes.NotFound, slowLimit, false)
		tel.problems.call(t.Context(), method, codes.OK, 5*time.Hour, true) // a stream
		expect(t, lines(), map[string]any{"msg": "slow", "kind": "rpc", "method": method, "code": "NotFound", "duration_ms": 1000.0})
	})
}

func TestDependencyProblems(t *testing.T) {
	line := func(message, result string, ms float64, more ...string) map[string]any {
		l := map[string]any{"msg": message, "kind": "dependency", "dependency": "redis", "operation": "routes", "result": result, "duration_ms": ms}
		if len(more) == 2 {
			l[more[0]] = more[1]
		}
		return l
	}
	tests := map[string]struct {
		err   error
		takes time.Duration
		want  map[string]any // nil: no line
	}{
		"fine":              {nil, slowLimit - 1, nil},
		"slow":              {nil, slowLimit, line("slow", "ok", 1000)},
		"failed":            {fmt.Errorf("dial: %w", io.EOF), 0, line("failed", "error", 0, "err", "dial: EOF")},
		"too late":          {context.DeadlineExceeded, 100 * time.Millisecond, line("failed", "timeout", 100, "err", "context deadline exceeded")},
		"the caller left":   {context.Canceled, 0, nil},
		"left after 2s":     {context.Canceled, 2 * time.Second, line("slow", "canceled", 2000, "err", "context canceled")},
		"a refusal":         {status.Error(codes.PermissionDenied, "x"), 0, nil},
		"nothing found":     {status.Error(codes.NotFound, "x"), 0, nil},
		"service is down":   {status.Error(codes.Unavailable, "a text from the app"), 0, line("failed", "error", 0, "code", "Unavailable")},
		"service too late":  {status.Error(codes.DeadlineExceeded, "x"), 0, line("failed", "timeout", 0, "code", "DeadlineExceeded")},
		"wrapped in a text": {fmt.Errorf("a text from the app: %w", status.Error(codes.Internal, "x")), 0, line("failed", "error", 0, "code", "Internal")},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tel, lines := logOf(t, slowLimit)
				done := tel.Dependency(t.Context(), "redis", "routes")
				time.Sleep(tt.takes)
				done(tt.err)
				if tt.want == nil {
					expect(t, lines())
					return
				}
				expect(t, lines(), tt.want)
			})
		})
	}
}

func TestSlowLinesCanBeTurnedOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tel, lines := logOf(t, 0)
		tel.problems.call(t.Context(), "/m", codes.OK, time.Hour, false)
		tel.problems.call(t.Context(), "/m", codes.Internal, time.Hour, false)
		expect(t, lines(), map[string]any{"msg": "failed", "kind": "rpc", "method": "/m", "code": "Internal", "duration_ms": 3.6e6})
	})
}

func TestLinesCarryTheTrace(t *testing.T) {
	tel, lines := logOf(t, slowLimit)
	const parent = "0af7651916cd43dd8448eb211c80319c"
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/me", func(w http.ResponseWriter, r *http.Request) {
		tel.Dependency(r.Context(), "postgres", "profile")(errors.New("no connection"))
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	r := httptest.NewRequest("GET", "/v1/me", nil)
	r.Header.Set("traceparent", "00-"+parent+"-b7ad6b7169203331-01")
	tel.WrapHTTP(mux).ServeHTTP(httptest.NewRecorder(), r)
	got := lines()
	if len(got) != 2 || got[0]["trace_id"] != parent || got[1]["trace_id"] != parent {
		t.Errorf("want two lines with trace %s, got %v", parent, got)
	}
}

// moody is a server that is down or slow, as the caller asks.
type moody struct {
	healthpb.UnimplementedHealthServer
}

func (moody) Check(_ context.Context, r *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	if r.Service == "down" {
		return nil, status.Error(codes.Unavailable, "a text from the app")
	}
	time.Sleep(slowLimit)
	return &healthpb.HealthCheckResponse{}, nil
}

func TestInterceptorsReportProblems(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tel, lines := logOf(t, slowLimit)
		listener := bufconn.Listen(1 << 16)
		server := grpc.NewServer(tel.ServerOptions()...)
		healthpb.RegisterHealthServer(server, moody{})
		go func() { _ = server.Serve(listener) }()
		defer server.Stop()
		conn, err := grpc.NewClient("passthrough:///chat", append(tel.DialOptions("chat"),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))...)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()

		ctx, span := tel.Tracer().Start(t.Context(), "test")
		defer span.End()
		for _, service := range []string{"down", "slow"} {
			_, _ = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: service})
			synctest.Wait() // the server measures after it has answered
		}
		got := lines()
		for _, line := range got {
			if line["trace_id"] != traceID(ctx) {
				t.Errorf("a line has trace %v, want %s", line["trace_id"], traceID(ctx))
			}
		}
		name := func(line map[string]any) string { return fmt.Sprint(line["msg"], line["kind"]) }
		slices.SortFunc(got, func(a, b map[string]any) int { return strings.Compare(name(a), name(b)) })
		const method = "/grpc.health.v1.Health/Check"
		expect(t, got,
			map[string]any{"msg": "failed", "kind": "dependency", "dependency": "chat", "operation": "Check", "result": "error", "code": "Unavailable", "duration_ms": 0.0},
			map[string]any{"msg": "failed", "kind": "rpc", "method": method, "code": "Unavailable", "duration_ms": 0.0},
			map[string]any{"msg": "slow", "kind": "dependency", "dependency": "chat", "operation": "Check", "result": "ok", "duration_ms": 1000.0},
			map[string]any{"msg": "slow", "kind": "rpc", "method": method, "code": "OK", "duration_ms": 1000.0},
		)
	})
}

func TestAnOverloadWritesAFewLinesASecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tel, lines := logOf(t, slowLimit)
		fail := func(route string, status int) { tel.problems.request(t.Context(), route, status, 0, false) }
		for range 1000 {
			fail("GET /a", 503)
		}
		fail("GET /a", 500) // each status and each route has lines of its own
		fail("GET /b", 503)
		if got := lines(); len(got) != maxLines+2 {
			t.Fatalf("%d lines, want %d and one for each of the other two", len(got), maxLines)
		}

		time.Sleep(time.Second - 1)
		fail("GET /a", 503)
		expect(t, lines()) // the second is not over
		time.Sleep(1)
		fail("GET /a", 503)
		fail("GET /a", 503)
		failed := func(more ...any) map[string]any {
			l := map[string]any{"msg": "failed", "kind": "http", "route": "GET /a", "status": 503.0, "duration_ms": 0.0}
			if len(more) == 1 {
				l["skipped"] = more[0]
			}
			return l
		}
		expect(t, lines(), failed(1000.0-maxLines+1), failed())
	})
}

func TestLevelTurnsTheLinesOff(t *testing.T) {
	var buf bytes.Buffer
	tel := newTelemetry(t, "")
	tel.LogProblems(logging.New(&buf, logging.Options{Level: slog.LevelError}), slowLimit)
	tel.problems.request(t.Context(), "GET /a", 503, 0, false)
	if buf.Len() > 0 || len(tel.problems.quotas) > 0 {
		t.Errorf("at level error there is %q", &buf)
	}
}

func TestProblemsFromManyGoroutines(t *testing.T) {
	const goroutines, each = 16, 500
	tel, lines := logOf(t, slowLimit)
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			for range each {
				tel.problems.request(t.Context(), "GET /a", 503, 0, false)
			}
		})
	}
	wg.Wait()
	written, skipped := 0, 0.0
	for _, line := range lines() {
		written++
		if n, ok := line["skipped"].(float64); ok {
			skipped += n
		}
	}
	skipped += float64(tel.problems.quotas[problem{kind: kindHTTP, name: "GET /a", status: 503}].skipped)
	if float64(written)+skipped != goroutines*each {
		t.Errorf("%d lines and %v skipped, want %d together", written, skipped, goroutines*each)
	}
}

// What is fine must stay as cheap as it was: no memory, and no lock.
func TestFineRequestsCostNothing(t *testing.T) {
	tel, _ := logOf(t, slowLimit)
	tel.problems.mu.Lock() // whoever needs the lock now hangs
	defer tel.problems.mu.Unlock()
	ctx := t.Context()
	allocated := testing.AllocsPerRun(100, func() {
		tel.problems.request(ctx, "GET /a", 200, time.Millisecond, false)
		tel.problems.call(ctx, "/chat.v1.ChatService/Send", codes.OK, time.Millisecond, false)
		tel.problems.dependency(ctx, "redis", "routes", "ok", nil, time.Millisecond)
	})
	if allocated != 0 {
		t.Errorf("%v allocations, want none", allocated)
	}
}

func BenchmarkDependency(b *testing.B) {
	tel := benchTelemetry(b)
	b.Run("fine", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			tel.Dependency(b.Context(), "redis", "routes")(nil)
		}
	})
	b.Run("failing", func(b *testing.B) { // nearly every line is left out
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				tel.Dependency(b.Context(), "redis", "routes")(io.EOF)
			}
		})
	})
}

func BenchmarkHTTP(b *testing.B) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /plain", func(http.ResponseWriter, *http.Request) {})
	h := benchTelemetry(b).WrapHTTP(mux)
	r := httptest.NewRequestWithContext(context.Background(), "GET", "/plain", nil)
	w := httptest.NewRecorder()
	b.ReportAllocs()
	for b.Loop() {
		h.ServeHTTP(w, r)
	}
}

func benchTelemetry(b *testing.B) *Telemetry {
	b.Helper()
	tel, err := New(b.Context(), Options{Service: "user", Instance: "user-1"}, slog.New(slog.DiscardHandler))
	if err != nil {
		b.Fatal(err)
	}
	tel.LogProblems(logging.New(io.Discard, logging.Options{Service: "user", Instance: "user-1"}), slowLimit)
	return tel
}
