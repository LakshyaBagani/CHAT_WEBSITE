package events

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// A broker that has nothing new keeps the question open for seconds. The others
// must be asked meanwhile.
func TestReadsFromAllBrokersAtOnce(t *testing.T) {
	t.Parallel()
	const brokers, topicName = 3, "test"
	kafka, err := kfake.NewCluster(kfake.NumBrokers(brokers), kfake.SeedTopics(brokers, topicName))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	log := slog.New(slog.DiscardHandler)
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "notification"}, log)
	if err != nil {
		t.Fatal(err)
	}
	handled := make(chan string, 10)
	c, err := NewConsumer(kafka.ListenAddrs(), "test", Topic[string]{
		Name: topicName, Group: "test", Session: 10 * time.Second,
		Decode: func(value []byte) (string, error) { return string(value), nil },
		Handle: func(_ context.Context, event string) error {
			handled <- event
			return nil
		},
	}, tel, log)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { c.Run(ctx) })
	defer wg.Wait()
	defer stop()

	to, err := kgo.NewClient(kgo.SeedBrokers(kafka.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer to.Close()
	within := 30 * time.Second // the first one also waits until the consumer is in its group
	for i := range 3 * brokers {
		text := string(rune('a' + i))
		// Twice to each broker: right after an answer its question is the newest.
		r := &kgo.Record{Topic: topicName, Partition: int32(i / 2 % brokers), Key: []byte("k"), Value: []byte(text)}
		if err := to.ProduceSync(t.Context(), r).FirstErr(); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-handled:
			if got != text {
				t.Fatalf("got %q, want %q", got, text)
			}
		case <-time.After(within):
			t.Fatalf("record %d was not handled within %s", i, within)
		}
		within = 2 * time.Second
	}
}
