package bkstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// BookKeeper does not answer, and the queue is full. Whoever comes then waits no longer
// than his deadline, gets no success, and leaves nothing behind.
func TestAFullQueueTakesNothingMore(t *testing.T) {
	f := newFake(1)
	r := newRange(t, f, Options{InFlight: 1, EntryChanges: 1, QueueChanges: 2, AppendTimeout: time.Hour})
	if _, err := r.Claim(t.Context(), userlog.UserID(uuid.New()), 1, actor.ClaimOptions{}); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.delay = 1 << 62
	f.mu.Unlock()
	waiting := func() int {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.term.queue)
	}
	flying := func() int {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.term.flying)
	}
	hint := func(ctx context.Context) error { return r.PutHint(ctx, userlog.UserID(uuid.New()), 1) }

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error)
	for n := range 3 { // one is on its way, two wait
		go func() { done <- hint(ctx) }()
		// If all came at once, one could find the queue full before the first has left. It
		// would hear of the room only when something is saved, which never happens here.
		for begin := time.Now(); flying() < 1 || waiting() < n; time.Sleep(time.Millisecond) {
			if time.Since(begin) > 10*time.Second {
				t.Fatalf("%d changes are on their way and %d wait, want 1 and %d", flying(), waiting(), n)
			}
		}
	}
	if err := within(50*time.Millisecond, hint); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("one more change: %v, want that its time is over", err)
	}
	if n := waiting(); n != 2 {
		t.Errorf("%d changes wait now, want 2", n)
	}
	cancel()
	for range 3 {
		if err := <-done; err == nil {
			t.Error("a change that BookKeeper never confirmed was a success")
		}
	}
}
