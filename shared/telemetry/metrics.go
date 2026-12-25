package telemetry

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// buckets go from a memory lookup to the longest time limit of a request.
var buckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}

// metrics are the ones that every service has.
type metrics struct {
	rpcServer   *prometheus.HistogramVec
	httpServer  *prometheus.HistogramVec
	dependency  *prometheus.HistogramVec
	breakerOpen *prometheus.GaugeVec
	kafkaFailed *prometheus.CounterVec
	kafkaOldest *oldestRecords
	outbox      *outboxAge
}

func newMetrics(reg prometheus.Registerer) *metrics {
	histogram := func(name, help string, labels ...string) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets}, labels)
	}
	m := &metrics{
		rpcServer:  histogram("rpc_server_duration_seconds", "Time to answer a gRPC call.", "method", "code"),
		httpServer: histogram("http_server_duration_seconds", "Time to answer an HTTP request.", "route", "status"),
		dependency: histogram("dependency_duration_seconds", "Time of one call to another system.", "dependency", "operation", "result"),
		breakerOpen: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "breaker_open", Help: "1 while calls to a dependency are stopped.",
		}, []string{"dependency"}),
		kafkaFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kafka_consumer_failed_total", Help: "Records given up and sent to the failed topic.",
		}, []string{"topic"}),
		kafkaOldest: &oldestRecords{now: time.Now, unfinished: map[string]map[recordID]time.Time{}},
		outbox:      &outboxAge{now: time.Now},
	}
	reg.MustRegister(m.rpcServer, m.httpServer, m.dependency, m.breakerOpen, m.kafkaFailed, m.kafkaOldest, m.outbox)
	return m
}

// Dependency measures one call to another system, for example
//
//	done := t.Dependency(ctx, "redis", "hmget")
//	err := client.HMGet(ctx, ...).Err()
//	done(err)
//
// Turn "not found" answers into nil first: they are not failures. Both names
// become labels, so they must come from a fixed list and never contain an id.
// The text of err goes into the logs (see LogProblems), so it must not contain
// anything private.
func (t *Telemetry) Dependency(ctx context.Context, dependency, operation string) (done func(error)) {
	start := time.Now()
	return func(err error) { t.called(ctx, dependency, operation, start, err) }
}

func (t *Telemetry) called(ctx context.Context, dependency, operation string, start time.Time, err error) {
	result, took := resultOf(err), time.Since(start)
	t.metrics.dependency.WithLabelValues(dependency, operation, result).Observe(took.Seconds())
	t.problems.dependency(ctx, dependency, operation, result, err, took)
}

const resultCanceled = "canceled" // the caller has left

func resultOf(err error) string {
	switch code := status.Code(err); {
	case err == nil:
		return "ok"
	case errors.Is(err, context.DeadlineExceeded), code == codes.DeadlineExceeded:
		return "timeout"
	case errors.Is(err, context.Canceled), code == codes.Canceled:
		return resultCanceled
	default:
		return "error"
	}
}

// SetBreaker records whether calls to a dependency are stopped.
func (t *Telemetry) SetBreaker(dependency string, open bool) {
	value := 0.0
	if open {
		value = 1
	}
	t.metrics.breakerOpen.WithLabelValues(dependency).Set(value)
}

// SetOutboxOldest tells when the oldest waiting outbox row was created. The
// zero time means that nothing waits. The age keeps growing between calls, so
// it also shows a relay that hangs.
func (t *Telemetry) SetOutboxOldest(createdAt time.Time) { t.metrics.outbox.set(createdAt) }

// outboxAge appears only in services that have an outbox.
type outboxAge struct {
	now func() time.Time

	mu     sync.Mutex
	used   bool
	oldest time.Time
}

var outboxDesc = prometheus.NewDesc("outbox_oldest_seconds", "Age of the oldest event that waits for Kafka.", nil, nil)

func (o *outboxAge) set(createdAt time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.used, o.oldest = true, createdAt
}

func (o *outboxAge) Describe(ch chan<- *prometheus.Desc) { ch <- outboxDesc }

func (o *outboxAge) Collect(ch chan<- prometheus.Metric) {
	o.mu.Lock()
	used, oldest := o.used, o.oldest
	o.mu.Unlock()
	if used {
		ch <- prometheus.MustNewConstMetric(outboxDesc, prometheus.GaugeValue, age(o.now(), oldest))
	}
}

// age is 0 for the zero time and for times in the future (another clock).
func age(now, since time.Time) float64 {
	if since.IsZero() {
		return 0
	}
	return max(0, now.Sub(since).Seconds())
}
