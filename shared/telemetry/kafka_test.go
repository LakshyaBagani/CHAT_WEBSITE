//go:build integration

package telemetry

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func TestTraceAndMetricsThroughRealKafka(t *testing.T) {
	broker := testkit.Kafka(t)
	tel := newTelemetry(t, "")
	const topic, group = "chat.copies", "chat-copies"

	client := func(opts ...kgo.Opt) *kgo.Client {
		t.Helper()
		c, err := kgo.NewClient(append(opts, kgo.SeedBrokers(broker))...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	producer := client()

	// Automatic creation is off, so a missing topic is an error.
	ctx := t.Context()
	r := &kgo.Record{Topic: topic, Key: []byte("u1"), Value: []byte("one")}
	early, done := tel.StartProduce(ctx, r)
	err := producer.ProduceSync(early, r).FirstErr()
	done(err)
	if err == nil {
		t.Fatal("a send to a missing topic succeeded")
	}
	if _, err := kadm.NewClient(producer).CreateTopic(ctx, 1, 1, nil, topic); err != nil {
		t.Fatal(err)
	}

	var sent []string
	for _, value := range []string{"one", "two"} {
		r := &kgo.Record{Topic: topic, Key: []byte("u1"), Value: []byte(value), Timestamp: time.Now().Add(-time.Minute)}
		pctx, done := tel.StartProduce(ctx, r)
		err := producer.ProduceSync(pctx, r).FirstErr()
		done(err)
		if err != nil {
			t.Fatal(err)
		}
		sent = append(sent, traceID(pctx))
	}

	consumer := client(kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())
	var records []*kgo.Record
	for len(records) < len(sent) {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		records = append(records, fetches.Records()...)
	}
	for i, r := range records {
		cctx, finish := tel.StartConsume(ctx, r)
		if traceID(cctx) != sent[i] {
			t.Errorf("record %d has trace %s, want %s", i, traceID(cctx), sent[i])
		}
		if i == 0 {
			line := metric(t, tel, "kafka_consumer_oldest_seconds")
			var seconds float64
			if _, err := fmt.Sscanf(line, `kafka_consumer_oldest_seconds{topic="chat.copies"} %g`, &seconds); err != nil || seconds < 60 {
				t.Errorf("a record from a minute ago shows %q (%v)", line, err)
			}
			finish(nil)
			continue
		}
		tel.RecordGivenUp(r.Topic)
		finish(errors.New("cannot be decoded"))
	}
	if got := metric(t, tel, "kafka_consumer_oldest_seconds"); got != `kafka_consumer_oldest_seconds{topic="chat.copies"} 0` {
		t.Errorf("nothing waits, but it shows %q", got)
	}
	want := `dependency_duration_seconds_count{dependency="kafka",operation="produce",result="error"} 1
dependency_duration_seconds_count{dependency="kafka",operation="produce",result="ok"} 2`
	if got := metric(t, tel, "dependency_duration_seconds_count"); got != want {
		t.Errorf("metrics are\n%s\nwant\n%s", got, want)
	}
}
