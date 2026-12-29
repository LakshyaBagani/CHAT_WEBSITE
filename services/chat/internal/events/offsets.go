package events

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
)

const (
	groupCopies   = "chat-copies"
	groupReceipts = "chat-receipts"

	askOffsets  = 5 * time.Second
	askLimit    = 3 * time.Second
	offsetsLive = 15 * time.Second // an older answer says nothing
	askUntil    = time.Minute      // after the last record or question; then nobody needs it
)

// Offsets knows how far the workers have read copies and ticks. It asks Kafka
// once for the whole server, and only while there are such records.
type Offsets struct {
	ask func(ctx context.Context, topic, group string) (map[int32]Progress, error)
	log *slog.Logger

	mu     sync.Mutex
	needed time.Time
	last   map[spot]int64 // the last record of this server
	seen   map[string]answer
}

type spot struct {
	topic     string
	partition int32
}

// Progress is that of the workers in one partition.
type Progress struct {
	Next int64 // the first record that is not done
	End  int64 // the offset that the next record will get
}

type answer struct {
	at         time.Time
	partitions map[int32]Progress
	last       map[spot]int64 // Offsets.last when the question began
}

// NewOffsets makes a watcher. Run must be called.
func NewOffsets(client *kgo.Client, log *slog.Logger) *Offsets {
	admin := kadm.NewClient(client)
	return OffsetsFrom(func(ctx context.Context, topic, group string) (map[int32]Progress, error) {
		next, err := admin.FetchOffsetsForTopics(ctx, group, topic)
		if err != nil {
			return nil, fmt.Errorf("offsets of %s: %w", group, err)
		}
		ends, err := admin.ListEndOffsets(ctx, topic)
		if err != nil {
			return nil, fmt.Errorf("ends of %s: %w", topic, err)
		}
		all := map[int32]Progress{}
		for id, end := range ends[topic] {
			if n, ok := next.Lookup(topic, id); ok && n.Err == nil && end.Err == nil {
				all[id] = Progress{Next: max(n.At, 0), End: end.Offset} // -1: nothing is done yet
			}
		}
		return all, nil
	}, log)
}

// OffsetsFrom makes a watcher that asks this function instead of Kafka.
func OffsetsFrom(ask func(context.Context, string, string) (map[int32]Progress, error), log *slog.Logger) *Offsets {
	return &Offsets{ask: ask, log: log, last: map[spot]int64{}, seen: map[string]answer{}}
}

// Run asks until ctx ends.
func (o *Offsets) Run(ctx context.Context) error {
	tick := time.NewTicker(askOffsets)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		o.look(ctx)
	}
}

func (o *Offsets) look(ctx context.Context) {
	for topic, group := range map[string]string{topicCopies: groupCopies, topicReceipts: groupReceipts} {
		now := answer{at: time.Now(), last: map[spot]int64{}}
		o.mu.Lock()
		needed := now.at.Sub(o.needed) < askUntil
		for s, offset := range o.last {
			if s.topic == topic {
				now.last[s] = offset
			}
		}
		o.mu.Unlock()
		if !needed {
			return
		}
		limited, cancel := context.WithTimeout(ctx, askLimit)
		partitions, err := o.ask(limited, topic, group)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				o.log.WarnContext(ctx, "Kafka does not say what the workers have done", "topic", topic, "err", err)
			}
			continue
		}
		now.partitions = partitions
		o.mu.Lock()
		o.seen[topic] = now
		o.mu.Unlock()
	}
}

// sent notes a record that Kafka has confirmed.
func (o *Offsets) sent(p actor.Place) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.needed = time.Now()
	s := spot{p.Topic, p.Partition}
	if offset, ok := o.last[s]; !ok || p.Offset > offset {
		o.last[s] = p.Offset
	}
}

// passed implements actor.TaskSender.Passed.
func (o *Offsets) passed(p actor.Place) (passed, known bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.needed = time.Now()
	seen := o.seen[p.Topic]
	at, ok := seen.partitions[p.Partition]
	if !ok || time.Since(seen.at) > offsetsLive {
		return false, false
	}
	if at.Next > p.Offset {
		return true, true
	}
	// Kafka had the record before it was asked, and now its log ends earlier: the
	// record is lost. It is enough that the workers have read what is there.
	last, ok := seen.last[spot{p.Topic, p.Partition}]
	lost := ok && last >= p.Offset && at.End <= p.Offset && at.Next >= at.End
	return lost, true
}
