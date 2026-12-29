package events

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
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
	handled := make(chan string, 10)
	c, err := NewConsumer(kafka.ListenAddrs(), "test", 64, Topic[string]{
		Name: topicName, Group: "test",
		Decode: func(value []byte) (string, error) { return string(value), nil },
		Handle: func(_ context.Context, events []string) error {
			for _, e := range events {
				handled <- e
			}
			return nil
		},
	}, tel(), quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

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

func TestAKilledServerIsMissedSoon(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		more []kgo.Opt
		want time.Duration
	}{{nil, 45 * time.Second}, {MissedSoon(), 10 * time.Second}} {
		c, err := NewConsumer([]string{"127.0.0.1:1"}, "test", 1, Topic[string]{Name: "test", Group: "test"}, tel(), quiet, tt.more...)
		if err != nil {
			t.Fatal(err)
		}
		if got := c.client.OptValue(kgo.SessionTimeout); got != tt.want {
			t.Errorf("after %v, want %v", got, tt.want)
		}
		c.Close()
	}
}

// A topic with Together gets the records of many users at once, but never those of
// two partitions: one of them can move to another server alone.
func TestManyKeysTogether(t *testing.T) {
	t.Parallel()
	const partitions, records, topicName = 2, 40, "test"
	kafka, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(partitions, topicName))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	to, err := kgo.NewClient(kgo.SeedBrokers(kafka.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer to.Close()
	for i := range records {
		r := &kgo.Record{Topic: topicName, Partition: int32(i % partitions), Key: fmt.Append(nil, "user ", i%10), Value: fmt.Append(nil, i)}
		if err := to.ProduceSync(t.Context(), r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	calls := make(chan []int, records)
	c, err := NewConsumer(kafka.ListenAddrs(), "test", 1, Topic[int]{
		Name: topicName, Group: "test", Collect: 200 * time.Millisecond, Together: true,
		Decode: func(value []byte) (int, error) { return strconv.Atoi(string(value)) },
		Handle: func(_ context.Context, events []int) error { calls <- events; return nil },
	}, tel(), quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	last := [partitions]int{-1, -1}
	n := 0
	for left := records; left > 0; n++ {
		select {
		case events := <-calls:
			left -= len(events)
			for _, e := range events {
				p := e % partitions
				if p != events[0]%partitions || e <= last[p] {
					t.Errorf("record %d is in the call %v after %d", e, events, last[p])
				}
				last[p] = e
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("%d records were not handled", left)
		}
	}
	if n > records/4 {
		t.Errorf("%d calls for %d records", n, records)
	}
	stop()
	if err := <-done; err != nil {
		t.Error(err)
	}
}

// A partition leaves and comes back while its records wait in a lane. The new ones
// are handled and finished, and the old ones stop nothing.
func TestAPartitionComesBack(t *testing.T) {
	t.Parallel()
	for _, together := range []bool{false, true} {
		handled := make(chan []int, 2)
		c, err := NewConsumer([]string{"127.0.0.1:1"}, "test", 1, Topic[int]{
			Name: "test", Group: "test", Collect: time.Millisecond, Together: together,
			Decode: func(value []byte) (int, error) { return strconv.Atoi(string(value)) },
			Handle: func(_ context.Context, events []int) error { handled <- events; return nil },
		}, tel(), quiet)
		if err != nil {
			t.Fatal(err)
		}
		queue := make(chan *delivery[int], 2)
		for i := range 2 {
			c.drop([]int32{0})
			c.partitions[0] = newPartition(t.Context())
			r := &kgo.Record{Topic: "test", Key: []byte("user"), Value: fmt.Append(nil, i), Offset: 7}
			c.unfinished <- struct{}{}
			p := c.begin(r)
			queue <- &delivery[int]{ctx: p.ctx, partition: p, record: r, finish: func(error) {}}
		}
		close(queue)
		c.lane(queue)
		if len(handled) != 1 || !slices.Equal(<-handled, []int{1}) {
			t.Errorf("together %v: only the record of the new partition should be handled", together)
		}
		if n := len(c.partitions[0].waiting); n != 0 {
			t.Errorf("together %v: %d records are never finished", together, n)
		}
		c.Close()
	}
}
