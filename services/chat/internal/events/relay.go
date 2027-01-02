package events

import (
	"context"
	"sync"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	relayTopic = "relay" // in the place of a task that did not go to Kafka

	// Ticks of all logs of this server leave together after this time.
	collectTicks = 50 * time.Millisecond
	// This many tasks can be under way. The others go through Kafka.
	maxRelayed = 16 << 10
)

// Relay is the first try for copies and ticks that this server makes itself. They
// are saved as tasks in the log of their user until everybody has got them, so this
// try may get lost. The logs hear from it what became of each task, as they do from a
// worker of Kafka.
type Relay struct {
	copies *copies
	ticks  *fanout
	to     Settler

	mu      sync.Mutex
	closed  bool
	under   int                                   // tasks that are not finished
	waiting map[userlog.UserID][]*chatv1.CopyTask // one goroutine for each user in it
	batch   []*chatv1.ReceiptBatch                // one timer, if there are any
	running sync.WaitGroup
}

// NewRelay makes a relay. Close must be called before the Settler is closed.
func NewRelay(d FanoutDeps, tel *telemetry.Telemetry) *Relay {
	return &Relay{
		copies: &copies{fanout: newFanout(d, topicCopies), settler: d.Settler, members: d.Members, tel: tel},
		ticks:  newFanout(d, topicReceipts), to: d.Settler, waiting: map[userlog.UserID][]*chatv1.CopyTask{},
	}
}

// take starts the try for a task and does not wait for it. false: Kafka must take it.
func (r *Relay) take(u userlog.UserID, t userlog.Task) (actor.Place, bool) {
	place := actor.Place{Topic: relayTopic}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.under >= maxRelayed {
		return place, false
	}
	switch work := t.Work.(type) {
	case *chatv1.TaskRow_Copy:
		// One after the other for each user: a log takes a message only after the one
		// that was before it.
		list, busy := r.waiting[u]
		r.waiting[u] = append(list, copyOf(t, work.Copy))
		if !busy {
			r.running.Go(func() { r.copy(u) })
		}
	case *chatv1.TaskRow_Receipts:
		if r.batch = append(r.batch, work.Receipts); len(r.batch) == 1 {
			r.running.Add(1)
			time.AfterFunc(collectTicks, func() { defer r.running.Done(); r.tick() })
		}
	default:
		return place, false
	}
	r.under++
	return place, true
}

// copy makes the tries for the copies of one user until none is left. When the relay
// closes, those that wait stay tasks of their log, and the next master tries them.
func (r *Relay) copy(u userlog.UserID) {
	for done := 0; ; done = 1 {
		r.mu.Lock()
		r.under -= done
		list := r.waiting[u]
		if len(list) == 0 || r.closed {
			r.under -= len(list)
			delete(r.waiting, u)
			r.mu.Unlock()
			return
		}
		next := list[0]
		r.waiting[u] = list[1:]
		r.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), giveLimit)
		_ = r.copies.report(ctx, next) // without a report the log tries itself
		cancel()
	}
}

// tick passes on all ticks that wait.
func (r *Relay) tick() {
	r.mu.Lock()
	batch := r.batch
	r.batch = nil
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), giveLimit)
	defer cancel()
	_ = reportTicks(ctx, r.ticks, r.to, batch)
	r.mu.Lock()
	r.under -= len(batch)
	r.mu.Unlock()
}

// Close takes no more tasks and waits for the tries that have begun.
func (r *Relay) Close() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	r.running.Wait()
}

// MergeTicks makes one entry of several with ticks for one user.
func MergeTicks(entries []*chatv1.LogEntry) *chatv1.LogEntry {
	batches := make([]*chatv1.ReceiptBatch, len(entries))
	for i, e := range entries {
		batches[i] = &chatv1.ReceiptBatch{Meta: &commonv1.EventMeta{EventId: e.EntryId}, Receipts: e.GetReceipts().GetReceipts()}
	}
	return ticksEntry(batches)
}
