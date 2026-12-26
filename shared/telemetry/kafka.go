package telemetry

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// StartProduce starts the span of one send, puts the trace into the record's
// headers and measures the time until Kafka confirms. Call done with the result.
func (t *Telemetry) StartProduce(ctx context.Context, r *kgo.Record) (_ context.Context, done func(error)) {
	ctx, span := t.tracer.Start(ctx, "send "+r.Topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.destination.name", r.Topic)))
	t.propagator.Inject(ctx, headerCarrier{r})
	measured := t.Dependency(ctx, "kafka", "produce")
	return ctx, func(err error) {
		measured(err)
		endSpan(span, err)
	}
}

// StartConsume continues the trace of a record that was just fetched. Call it
// before the record waits in any queue, and call finish exactly when the record
// is finished: handled, or written to the failed topic. Until then the record
// counts for kafka_consumer_oldest_seconds.
//
// If the partition moves to another consumer first, call finish with the
// context's error: this server is no longer responsible for the record.
func (t *Telemetry) StartConsume(ctx context.Context, r *kgo.Record) (_ context.Context, finish func(error)) {
	ctx = t.propagator.Extract(ctx, headerCarrier{r})
	ctx, span := t.tracer.Start(ctx, "handle "+r.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.destination.name", r.Topic)))
	id := recordID{r.Partition, r.Offset}
	t.metrics.kafkaOldest.start(r.Topic, id, r.Timestamp)
	return ctx, func(err error) {
		t.metrics.kafkaOldest.finish(r.Topic, id)
		endSpan(span, err)
	}
}

// RecordGivenUp counts a record that went to the failed topic.
func (t *Telemetry) RecordGivenUp(topic string) {
	t.metrics.kafkaFailed.WithLabelValues(topic).Inc()
}

func endSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "")
	}
	span.End()
}

// headerCarrier reads and writes trace headers of a Kafka record.
type headerCarrier struct{ r *kgo.Record }

func (c headerCarrier) Get(key string) string {
	for _, h := range c.r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c headerCarrier) Set(key, value string) {
	// A record that is sent again must not carry two traces.
	c.r.Headers = slices.DeleteFunc(c.r.Headers, func(h kgo.RecordHeader) bool { return h.Key == key })
	c.r.Headers = append(c.r.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(c.r.Headers))
	for _, h := range c.r.Headers {
		keys = append(keys, h.Key)
	}
	return keys
}

type recordID struct {
	partition int32
	offset    int64
}

// oldestRecords computes the age of the oldest unfinished record of each topic
// when Prometheus asks. So the value also grows while a consumer is stuck.
// Consumers limit their unfinished records, which limits this map.
type oldestRecords struct {
	now func() time.Time

	mu         sync.Mutex
	unfinished map[string]map[recordID]time.Time // by topic; topics stay, so that they show 0
}

var oldestDesc = prometheus.NewDesc("kafka_consumer_oldest_seconds",
	"Age of the oldest fetched record that is not finished.", []string{"topic"}, nil)

func (o *oldestRecords) start(topic string, id recordID, at time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	records := o.unfinished[topic]
	if records == nil {
		records = map[recordID]time.Time{}
		o.unfinished[topic] = records
	}
	records[id] = at
}

func (o *oldestRecords) finish(topic string, id recordID) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.unfinished[topic], id)
}

func (o *oldestRecords) Describe(ch chan<- *prometheus.Desc) { ch <- oldestDesc }

func (o *oldestRecords) Collect(ch chan<- prometheus.Metric) {
	now := o.now()
	ages := map[string]float64{}
	o.mu.Lock()
	for topic, records := range o.unfinished {
		ages[topic] = 0
		for _, at := range records {
			ages[topic] = max(ages[topic], age(now, at))
		}
	}
	o.mu.Unlock()
	for topic, seconds := range ages {
		ch <- prometheus.MustNewConstMetric(oldestDesc, prometheus.GaugeValue, seconds, topic)
	}
}
