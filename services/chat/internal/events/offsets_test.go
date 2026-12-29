package events

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
)

func TestOffsets(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex // guards the next three
		var now Progress
		var fail error
		asked := 0
		o := OffsetsFrom(func(_ context.Context, topic, _ string) (map[int32]Progress, error) {
			mu.Lock()
			defer mu.Unlock()
			if asked++; topic == topicReceipts {
				return nil, errors.New("the topic is not there")
			}
			return map[int32]Progress{1: now}, fail
		}, quiet)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _ = o.Run(ctx) }()
		time.Sleep(time.Minute)
		questions := func() int { mu.Lock(); defer mu.Unlock(); return asked }
		if n := questions(); n != 0 {
			t.Errorf("asked %d times for nobody", n)
		}
		place := actor.Place{Topic: topicCopies, Partition: 1, Offset: 10}
		check := func(what string, p actor.Place, passed, known bool) {
			t.Helper()
			if a, b := o.passed(p); a != passed || b != known {
				t.Errorf("%s: passed %v, known %v", what, a, b)
			}
		}
		next := func(p Progress, err error) {
			mu.Lock()
			now, fail = p, err
			mu.Unlock()
			time.Sleep(askOffsets)
			synctest.Wait()
		}

		check("not asked yet", place, false, false)
		next(Progress{Next: 10, End: 10}, nil) // the question was earlier than the record
		o.sent(place)
		check("an answer from before the record", place, false, true)
		next(Progress{Next: 9, End: 11}, nil)
		check("not read", place, false, true)
		next(Progress{Next: 11, End: 11}, nil)
		check("read", place, true, true)
		check("the next record", actor.Place{Topic: topicCopies, Partition: 1, Offset: 11}, false, true)
		check("another partition", actor.Place{Topic: topicCopies, Partition: 2}, false, false)
		check("a topic without an answer", actor.Place{Topic: topicReceipts, Partition: 1}, false, false)

		next(Progress{Next: 7, End: 8}, nil)
		check("the log ends earlier, but not all is read", place, false, true)
		next(Progress{Next: 8, End: 8}, nil)
		check("lost", place, true, true)

		next(Progress{}, errors.New("away"))
		check("the last answer still counts", place, true, true)
		time.Sleep(offsetsLive)
		check("Kafka is away", place, false, false)

		time.Sleep(askUntil + askOffsets)
		before := questions()
		time.Sleep(time.Hour)
		if n := questions(); n != before {
			t.Errorf("asked %d more times for nobody", n-before)
		}
	})
}

// The same with the real clients and a small Kafka in this process.
func TestOffsetsOfKafka(t *testing.T) {
	t.Parallel()
	kafka, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, topicCopies, topicReceipts))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	client, err := NewProducer(kafka.ListenAddrs(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	sent, err := client.ProduceSync(t.Context(), &kgo.Record{Topic: topicCopies, Key: []byte("k")}, &kgo.Record{Topic: topicCopies, Key: []byte("k")}).First()
	if err != nil {
		t.Fatal(err)
	}
	place := actor.Place{Topic: sent.Topic, Partition: sent.Partition, Offset: sent.Offset}
	o := NewOffsets(client, quiet)
	o.sent(place)
	o.look(t.Context())
	if passed, known := o.passed(place); passed || !known {
		t.Errorf("before a worker has it: passed %v, known %v", passed, known)
	}
	worker, err := kgo.NewClient(kgo.SeedBrokers(kafka.ListenAddrs()...), kgo.ConsumerGroup(groupCopies), kgo.ConsumeTopics(topicCopies),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	first := worker.PollRecords(t.Context(), 1).Records()
	if len(first) != 1 {
		t.Fatalf("%d records", len(first))
	}
	if err := worker.CommitRecords(t.Context(), first...); err != nil {
		t.Fatal(err)
	}
	o.look(t.Context())
	if passed, known := o.passed(place); !passed || !known {
		t.Errorf("after the worker: passed %v, known %v", passed, known)
	}
	place.Offset++
	if passed, known := o.passed(place); passed || !known {
		t.Errorf("the record after it: passed %v, known %v", passed, known)
	}
}
