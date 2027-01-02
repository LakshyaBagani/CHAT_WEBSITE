package bkstore

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// slowReads are ledgers of which each entry takes some time to be read. The one with the
// number stands, and all after it, never come.
type slowReads struct {
	Ledgers
	each   time.Duration
	stands atomic.Int64
	tries  atomic.Int64
}

func (s *slowReads) Read(ctx context.Context, l LedgerID, last int64, f func(int64, []byte) error) error {
	s.tries.Add(1)
	return s.Ledgers.Read(ctx, l, last, func(entry int64, data []byte) error {
		wait := s.each
		if entry >= s.stands.Load() {
			wait = 1 << 62
		}
		select {
		case <-time.After(wait):
			return f(entry, data)
		case <-ctx.Done():
			return ctx.Err()
		}
	})
}

// slowHistory is a range with a checkpoint and a log after it, and 5 messages for one user.
// The names of two of them make the size of the checkpoint.
func slowHistory(t *testing.T, each time.Duration, name int) (*slowReads, userlog.UserID) {
	t.Helper()
	f, id := newFake(1), userlog.UserID(uuid.New())
	o := newOwner(t, f, 1, Options{InFlight: 1, EntryChanges: 1, CheckpointBytes: 1 << 40, RotateEvery: 1000 * time.Hour, CheckpointEvery: 1000 * time.Hour})
	for range 2 {
		o.save(id, uuid.NewString()+strings.Repeat("-", name), "before the checkpoint", time.Now())
	}
	if err := o.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		o.save(id, uuid.NewString(), "after it", time.Now())
	}
	o.Close()
	slow := &slowReads{Ledgers: f, each: each}
	slow.stands.Store(maxSeq)
	return slow, id
}

// A range whose ledgers take longer than OpenTimeout opens all the same, as long as entries
// come: at least two of the checkpoint and three of the log, 50 seconds each.
func TestAnOpenMayTakeLongIfItGoesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow, id := slowHistory(t, 50*time.Second, 2*frameBytes)
		began := time.Now()
		if got := newOwner(t, slow, 2, Options{}).texts(id); len(got) != 5 {
			t.Errorf("%d messages are there, not 5", len(got))
		}
		if took := time.Since(began); took < 4*time.Minute {
			t.Errorf("it took only %s, so this shows nothing", took)
		}
		if n := slow.tries.Load(); n != 2 {
			t.Errorf("%d ledgers were read, not 2: it has begun again", n)
		}
	})
}

// An open that stands still ends after OpenTimeout, and the next call tries it again.
func TestAnOpenThatStandsStillIsTriedAgain(t *testing.T) {
	for name, tt := range map[string]struct {
		stands int64
		want   time.Duration
	}{
		"from the beginning": {0, time.Minute},
		// The entry of the checkpoint and the first one of the log, 10 seconds each.
		"in the log": {1, 20*time.Second + time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				slow, id := slowHistory(t, 10*time.Second, 0)
				slow.stands.Store(tt.stands)
				o := newOwner(t, slow, 2, Options{})
				began := time.Now()
				_, err := o.Claim(t.Context(), id, 2, actor.ClaimOptions{})
				if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					t.Errorf("it ended with %v", err)
				}
				if took := time.Since(began); took < tt.want || took > tt.want+time.Second {
					t.Errorf("it ended after %s, not %s", took, tt.want)
				}
				slow.stands.Store(maxSeq)
				if got := o.texts(id); len(got) != 5 {
					t.Errorf("%d messages are there then, not 5", len(got))
				}
			})
		})
	}
}

// Close does not wait for the limit.
func TestCloseEndsAnOpenAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow, id := slowHistory(t, 10*time.Second, 0)
		slow.stands.Store(1)
		o := newOwner(t, slow, 2, Options{})
		ended := make(chan error, 1)
		go func() {
			_, err := o.Claim(t.Context(), id, 2, actor.ClaimOptions{})
			ended <- err
		}()
		time.Sleep(30 * time.Second)
		if len(ended) != 0 {
			t.Fatalf("the open has ended already: %v", <-ended)
		}
		began := time.Now()
		o.Close()
		if err := <-ended; err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the open ended with %v", err)
		}
		if took := time.Since(began); took > time.Second {
			t.Errorf("Close took %s", took)
		}
	})
}
