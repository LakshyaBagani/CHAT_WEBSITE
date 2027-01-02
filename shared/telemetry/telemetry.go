// Package telemetry gives every service the same traces, metrics, health checks
// and hooks for gRPC, HTTP and Kafka.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"

// Options describe the server.
type Options struct {
	Service  string
	Instance string
	// Endpoint of the OpenTelemetry collector, for example
	// http://otel-collector:4317. Empty turns the export off; trace ids still
	// exist, so logs can be connected.
	Endpoint string
	// Profiles opens Go's profiles at /debug/pprof/ on the admin port. They show
	// where the processor time goes and name functions, and a dump of all
	// goroutines can take long. So this is only for tests.
	Profiles bool
}

// Telemetry holds the tracer and the metrics of one server.
type Telemetry struct {
	// Registry is where a service registers its own metrics.
	Registry *prometheus.Registry

	service    string
	profiles   bool
	traces     *sdktrace.TracerProvider
	logs       *sdklog.LoggerProvider // nil when the export is off
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
	metrics    *metrics
	problems   *problems
}

// New connects the exporters. It does not wait for the collector: a server also
// starts without one. Problems while sending go to log, at most once a minute,
// so log must not itself write to the collector.
//
// New sets the error handler of the OpenTelemetry library, which exists only
// once in a process. Call New once, in main.
func New(ctx context.Context, o Options, log *slog.Logger) (*Telemetry, error) {
	t := &Telemetry{
		Registry:   prometheus.NewRegistry(),
		service:    o.Service,
		profiles:   o.Profiles,
		propagator: propagation.TraceContext{},
		problems:   newProblems(slog.New(slog.DiscardHandler), 0),
	}
	t.metrics = newMetrics(t.Registry)
	t.Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	res := resource.NewSchemaless(
		attribute.String("service.name", o.Service),
		attribute.String("service.instance.id", o.Instance),
	)
	// Every trace is recorded. The collector decides which ones to keep,
	// because only it sees whether a trace had an error or was slow.
	traceOptions := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	}
	if o.Endpoint != "" {
		// The exporters would replace a wrong address with their own default.
		if u, err := url.Parse(o.Endpoint); err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, fmt.Errorf("telemetry: collector endpoint %q is not like http://host:4317", o.Endpoint)
		}
		spans, err := otlptracegrpc.New(ctx, otlptracegrpc.WithEndpointURL(o.Endpoint))
		if err != nil {
			return nil, fmt.Errorf("telemetry: trace exporter: %w", err)
		}
		records, err := otlploggrpc.New(ctx, otlploggrpc.WithEndpointURL(o.Endpoint))
		if err != nil {
			return nil, errors.Join(fmt.Errorf("telemetry: log exporter: %w", err), spans.Shutdown(ctx))
		}
		traceOptions = append(traceOptions, sdktrace.WithBatcher(spans))
		t.logs = sdklog.NewLoggerProvider(
			sdklog.WithResource(res),
			sdklog.WithProcessor(sdklog.NewBatchProcessor(records)),
		)
	}
	t.traces = sdktrace.NewTracerProvider(traceOptions...)
	t.tracer = t.traces.Tracer(scope)
	otel.SetErrorHandler(&quietErrors{log: log, every: time.Minute, now: time.Now})
	return t, nil
}

// LogHandler sends logs to the collector. Pass it to logging.New. Without an
// endpoint it drops them.
func (t *Telemetry) LogHandler() slog.Handler {
	if t.logs == nil {
		return slog.DiscardHandler
	}
	return otelslog.NewHandler(t.service, otelslog.WithLoggerProvider(t.logs))
}

// Tracer starts the service's own spans.
func (t *Telemetry) Tracer() trace.Tracer { return t.tracer }

// Shutdown sends what is waiting. Call it last, with a deadline.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	err := t.traces.Shutdown(ctx)
	if t.logs != nil {
		err = errors.Join(err, t.logs.Shutdown(ctx))
	}
	if err != nil {
		return fmt.Errorf("telemetry: shutdown: %w", err)
	}
	return nil
}

// TraceHeaders returns the current trace as text, to be stored with work that
// is done later, such as an outbox row. It is empty without a trace.
func (t *Telemetry) TraceHeaders(ctx context.Context) map[string]string {
	headers := propagation.MapCarrier{}
	t.propagator.Inject(ctx, headers)
	return headers
}

// ContextWithTraceHeaders continues the trace saved by TraceHeaders.
func (t *Telemetry) ContextWithTraceHeaders(ctx context.Context, headers map[string]string) context.Context {
	return t.propagator.Extract(ctx, propagation.MapCarrier(headers))
}

// quietErrors logs exporter errors. Without a collector there is one every few
// seconds, so most of them are skipped.
type quietErrors struct {
	log   *slog.Logger
	every time.Duration
	now   func() time.Time

	mu      sync.Mutex
	last    time.Time
	skipped int
}

func (q *quietErrors) Handle(err error) {
	q.mu.Lock()
	now := q.now()
	if !q.last.IsZero() && now.Sub(q.last) < q.every {
		q.skipped++
		q.mu.Unlock()
		return
	}
	skipped := q.skipped
	q.last, q.skipped = now, 0
	q.mu.Unlock()
	q.log.Warn("telemetry export failed", "err", strings.TrimSpace(err.Error()), "skipped_since_last", skipped)
}
