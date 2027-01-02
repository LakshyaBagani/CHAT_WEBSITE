package telemetry

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
	collectorlogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func newTelemetry(t *testing.T, endpoint string) *Telemetry {
	t.Helper()
	tel, err := New(t.Context(), Options{Service: "user", Instance: "user-1", Endpoint: endpoint}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return tel
}

func traceID(ctx context.Context) string { return trace.SpanContextFromContext(ctx).TraceID().String() }

// metric returns the lines of /metrics that start with prefix.
func metric(t *testing.T, tel *Telemetry, prefix string) string {
	t.Helper()
	w := httptest.NewRecorder()
	tel.NewAdmin(nil).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	var found []string
	for line := range strings.Lines(w.Body.String()) {
		if strings.HasPrefix(line, prefix) {
			found = append(found, strings.TrimSpace(line))
		}
	}
	return strings.Join(found, "\n")
}

func TestHTTPUsesTheRouteAndNotThePath(t *testing.T) {
	tel := newTelemetry(t, "")
	mux := http.NewServeMux()
	var seen string
	mux.HandleFunc("GET /v1/devices/{id}", func(w http.ResponseWriter, r *http.Request) {
		seen = traceID(r.Context())
		w.WriteHeader(http.StatusTeapot)
	})
	mux.HandleFunc("GET /plain", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	mux.HandleFunc("GET /v1/ws", func(http.ResponseWriter, *http.Request) {})
	h := tel.WrapHTTP(mux)

	const parent = "0af7651916cd43dd8448eb211c80319c"
	req := httptest.NewRequest("GET", "/v1/devices/secret-id", nil)
	req.Header.Set("traceparent", "00-"+parent+"-b7ad6b7169203331-01")
	h.ServeHTTP(httptest.NewRecorder(), req)
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/plain", nil))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/nothing/here", nil))
	upgrade := httptest.NewRequest("GET", "/v1/ws", nil)
	upgrade.Header.Set("Upgrade", "WebSocket")
	h.ServeHTTP(httptest.NewRecorder(), upgrade)

	if seen != parent {
		t.Errorf("the handler has trace %s, want the caller's %s", seen, parent)
	}
	got := metric(t, tel, "http_server_duration_seconds_count")
	want := strings.Join([]string{
		`http_server_duration_seconds_count{route="GET /plain",status="200"} 1`,
		`http_server_duration_seconds_count{route="GET /v1/devices/{id}",status="418"} 1`,
		`http_server_duration_seconds_count{route="unmatched",status="404"} 1`,
	}, "\n")
	if got != want {
		t.Errorf("metrics are\n%s\nwant\n%s", got, want)
	}
}

func TestGRPCCarriesTheTraceAndMeasuresBothSides(t *testing.T) {
	tel := newTelemetry(t, "")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var seen string
	server := grpc.NewServer(append(tel.ServerOptions(), grpc.ChainUnaryInterceptor(
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			seen = traceID(ctx)
			return next(ctx, req)
		}))...)
	healthpb.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()

	conn, err := grpc.NewClient(listener.Addr().String(),
		append(tel.DialOptions("chat"), grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, span := tel.Tracer().Start(t.Context(), "test")
	defer span.End()
	client := healthpb.NewHealthClient(conn)
	if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	if seen != traceID(ctx) {
		t.Errorf("the server has trace %s, want %s", seen, traceID(ctx))
	}
	if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: "nobody"}); status.Code(err) != codes.NotFound {
		t.Fatalf("Check = %v, want NotFound", err)
	}

	server.GracefulStop() // the server measures after it has answered
	got := metric(t, tel, "rpc_server_duration_seconds_count")
	want := `rpc_server_duration_seconds_count{code="NotFound",method="/grpc.health.v1.Health/Check"} 1
rpc_server_duration_seconds_count{code="OK",method="/grpc.health.v1.Health/Check"} 1`
	if got != want {
		t.Errorf("server metrics are\n%s\nwant\n%s", got, want)
	}
	got = metric(t, tel, "dependency_duration_seconds_count")
	want = `dependency_duration_seconds_count{dependency="chat",operation="Check",result="error"} 1
dependency_duration_seconds_count{dependency="chat",operation="Check",result="ok"} 1`
	if got != want {
		t.Errorf("client metrics are\n%s\nwant\n%s", got, want)
	}
}

func TestResult(t *testing.T) {
	tests := map[string]struct {
		err  error
		want string
	}{
		"none":          {nil, "ok"},
		"deadline":      {context.DeadlineExceeded, "timeout"},
		"gRPC deadline": {status.Error(codes.DeadlineExceeded, ""), "timeout"},
		"canceled":      {context.Canceled, "canceled"},
		"gRPC canceled": {status.Error(codes.Canceled, ""), "canceled"},
		"other":         {errors.New("x"), "error"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := resultOf(tt.err); got != tt.want {
				t.Errorf("result = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestOldestRecordOfEachTopic(t *testing.T) {
	tel := newTelemetry(t, "")
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := testkit.NewClock(start)
	tel.metrics.kafkaOldest.now = clock.Now
	record := func(topic string, offset int64, at time.Time) *kgo.Record {
		return &kgo.Record{Topic: topic, Offset: offset, Timestamp: at}
	}
	_, finishOld := tel.StartConsume(t.Context(), record("chat.copies", 1, start))
	clock.Advance(30 * time.Second)
	_, finishNew := tel.StartConsume(t.Context(), record("chat.copies", 2, clock.Now()))
	_, finishFuture := tel.StartConsume(t.Context(), record("user.events", 1, clock.Now().Add(time.Hour)))
	clock.Advance(10 * time.Second)

	check := func(want string) {
		t.Helper()
		want = "# HELP kafka_consumer_oldest_seconds Age of the oldest fetched record that is not finished.\n" +
			"# TYPE kafka_consumer_oldest_seconds gauge\n" + want
		if err := testutil.CollectAndCompare(tel.metrics.kafkaOldest, strings.NewReader(want)); err != nil {
			t.Error(err)
		}
	}
	check(`kafka_consumer_oldest_seconds{topic="chat.copies"} 40
kafka_consumer_oldest_seconds{topic="user.events"} 0
`)
	finishOld(nil)
	check(`kafka_consumer_oldest_seconds{topic="chat.copies"} 10
kafka_consumer_oldest_seconds{topic="user.events"} 0
`)
	finishNew(errors.New("x"))
	finishFuture(nil)
	check(`kafka_consumer_oldest_seconds{topic="chat.copies"} 0
kafka_consumer_oldest_seconds{topic="user.events"} 0
`)
}

func TestOutboxAge(t *testing.T) {
	tel := newTelemetry(t, "")
	clock := testkit.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	tel.metrics.outbox.now = clock.Now
	if got := metric(t, tel, "outbox_oldest_seconds"); got != "" {
		t.Errorf("a service without outbox shows %q", got)
	}
	tel.SetOutboxOldest(clock.Now())
	clock.Advance(5 * time.Second)
	if got := metric(t, tel, "outbox_oldest_seconds"); got != "outbox_oldest_seconds 5" {
		t.Errorf("got %q, want 5", got)
	}
	tel.SetOutboxOldest(time.Time{})
	if got := metric(t, tel, "outbox_oldest_seconds"); got != "outbox_oldest_seconds 0" {
		t.Errorf("got %q, want 0", got)
	}
}

func TestBreakerAndFailedRecords(t *testing.T) {
	tel := newTelemetry(t, "")
	tel.SetBreaker("chat", true)
	tel.SetBreaker("redis", true)
	tel.SetBreaker("redis", false)
	want := "breaker_open{dependency=\"chat\"} 1\nbreaker_open{dependency=\"redis\"} 0"
	if got := metric(t, tel, "breaker_open"); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	tel.RecordGivenUp("user.events")
	if got := metric(t, tel, "kafka_consumer_failed_total"); got != `kafka_consumer_failed_total{topic="user.events"} 1` {
		t.Errorf("got %q", got)
	}
}

func TestKafkaHeadersCarryOneTrace(t *testing.T) {
	tel := newTelemetry(t, "")
	r := &kgo.Record{Topic: "chat.copies", Headers: []kgo.RecordHeader{{Key: "other", Value: []byte("kept")}}}
	_, done := tel.StartProduce(t.Context(), r)
	done(errors.New("no broker"))
	second, done := tel.StartProduce(t.Context(), r) // sent again
	done(nil)
	if len(r.Headers) != 2 {
		t.Errorf("headers are %v, want other and one traceparent", r.Headers)
	}
	ctx, finish := tel.StartConsume(t.Context(), r)
	defer finish(nil)
	if traceID(ctx) != traceID(second) {
		t.Errorf("consumer has trace %s, want %s", traceID(ctx), traceID(second))
	}
}

func TestStoredTraceGoesOn(t *testing.T) {
	tel := newTelemetry(t, "")
	ctx, span := tel.Tracer().Start(t.Context(), "save")
	stored := tel.TraceHeaders(ctx)
	span.End()
	if got := traceID(tel.ContextWithTraceHeaders(t.Context(), stored)); got != traceID(ctx) {
		t.Errorf("trace is %s, want %s", got, traceID(ctx))
	}
	if got := tel.TraceHeaders(t.Context()); len(got) != 0 {
		t.Errorf("without a trace there are headers: %v", got)
	}
}

func TestHealthAndReadiness(t *testing.T) {
	var broken error
	admin := newTelemetry(t, "").NewAdmin(func(context.Context) error { return broken })
	admin.Handle("GET /dev/otp", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	check := func(when, path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		admin.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != want {
			t.Errorf("%s: %s = %d, want %d", when, path, w.Code, want)
		}
	}
	check("working", "/healthz", 200)
	check("working", "/readyz", 200)
	check("working", "/dev/otp", 200)
	broken = errors.New("no database")
	check("database down", "/healthz", 200)
	check("database down", "/readyz", 503)
	broken = nil
	admin.Drain()
	check("stopping", "/healthz", 200)
	check("stopping", "/readyz", 503)
}

func TestProfilesAreOnlyThereIfAskedFor(t *testing.T) {
	for _, on := range []bool{false, true} {
		tel, err := New(t.Context(), Options{Service: "user", Instance: "user-1", Profiles: on}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		admin := tel.NewAdmin(nil)
		for _, page := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/profile?seconds=1"} {
			w := httptest.NewRecorder()
			admin.ServeHTTP(w, httptest.NewRequest("GET", page, nil))
			if got := w.Code == http.StatusOK; got != on {
				t.Errorf("asked for: %v, %s answers with %d", on, page, w.Code)
			}
		}
	}
}

func TestAdminStopsWithItsContext(t *testing.T) {
	admin := newTelemetry(t, "").NewAdmin(nil)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- admin.serve(ctx, listener) }()
	resp, err := http.Get("http://" + listener.Addr().String() + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("serve = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the admin server did not stop")
	}
	if err := admin.Run(t.Context(), "not an address"); err == nil {
		t.Error("no error for a bad address")
	}
}

func TestExportErrorsAreLoggedOnceAMinute(t *testing.T) {
	var buf bytes.Buffer
	clock := testkit.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	q := &quietErrors{log: slog.New(slog.NewTextHandler(&buf, nil)), every: time.Minute, now: clock.Now}
	for range 7 { // at 0, 10, ... 60 seconds
		q.Handle(errors.New("no collector"))
		clock.Advance(10 * time.Second)
	}
	if got := strings.Count(buf.String(), "\n"); got != 2 {
		t.Errorf("%d lines, want 2:\n%s", got, &buf)
	}
	if !strings.Contains(buf.String(), "skipped_since_last=5") {
		t.Errorf("the skipped errors are not counted:\n%s", &buf)
	}
}

// fakeCollector keeps what it receives, as text.
type fakeCollector struct {
	mu           sync.Mutex
	traces, logs string
}

type logsServer struct {
	collectorlogs.UnimplementedLogsServiceServer
	c *fakeCollector
}

type traceServer struct {
	collectortrace.UnimplementedTraceServiceServer
	c *fakeCollector
}

func (s traceServer) Export(_ context.Context, r *collectortrace.ExportTraceServiceRequest) (*collectortrace.ExportTraceServiceResponse, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	s.c.traces += r.String()
	return &collectortrace.ExportTraceServiceResponse{}, nil
}

func (s logsServer) Export(_ context.Context, r *collectorlogs.ExportLogsServiceRequest) (*collectorlogs.ExportLogsServiceResponse, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	s.c.logs += r.String()
	return &collectorlogs.ExportLogsServiceResponse{}, nil
}

func TestCollectorGetsTracesAndLogsWithoutSecrets(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	collector := &fakeCollector{}
	server := grpc.NewServer()
	collectortrace.RegisterTraceServiceServer(server, traceServer{c: collector})
	collectorlogs.RegisterLogsServiceServer(server, logsServer{c: collector})
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()

	tel := newTelemetry(t, "http://"+listener.Addr().String())
	log := logging.New(io.Discard, logging.Options{Service: "user", Instance: "user-1"}, tel.LogHandler())
	const raw = "483920-very-secret"
	secret := logging.NewSecret(raw)
	ctx, span := tel.Tracer().Start(logging.With(t.Context(), slog.String(logging.KeyUserID, "u-77")), "login")
	log.InfoContext(ctx, "code checked", "code", secret, "request", struct{ Code logging.OTP }{secret},
		"phone", logging.NewPhone("+919876543210"))
	span.End()
	if err := tel.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}

	collector.mu.Lock()
	defer collector.mu.Unlock()
	if !strings.Contains(collector.traces, "login") || !strings.Contains(collector.traces, "service.name") {
		t.Errorf("the span did not arrive: %s", collector.traces)
	}
	for _, want := range []string{"code checked", "u-77", traceID(ctx), "[hidden]"} {
		if !strings.Contains(collector.logs, want) {
			t.Errorf("%q is not in the logs: %s", want, collector.logs)
		}
	}
	for _, never := range []string{raw, "9876543210"} {
		if strings.Contains(collector.logs, never) {
			t.Errorf("%q reached the collector", never)
		}
	}
}

func TestNewRefusesAWrongEndpoint(t *testing.T) {
	for _, endpoint := range []string{"otel-collector:4317", "http://", "://x", "ftp://otel-collector:4317"} {
		if _, err := New(t.Context(), Options{Endpoint: endpoint}, slog.New(slog.DiscardHandler)); err == nil {
			t.Errorf("%q was accepted", endpoint)
		}
	}
}
