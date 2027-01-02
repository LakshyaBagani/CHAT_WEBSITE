package bkstore

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// An empty write with an owner saves nothing. It only proves that its writer is still
// the master, also for somebody of whom the store knows nothing yet.
func TestAnEmptyWriteProvesTheMaster(t *testing.T) {
	r := newRange(t, newFake(1), Options{Tick: time.Millisecond})
	proof := func(id userlog.UserID, owner int64) error {
		return r.WritePlain(t.Context(), id, userlog.PlainWrite{Owner: owner})
	}
	stranger := userlog.UserID(uuid.New())
	for range 2 {
		if err := proof(stranger, 7); err != nil {
			t.Fatalf("somebody without a record: %v", err)
		}
	}
	user := userlog.UserID(uuid.New())
	for _, epoch := range []int64{1, 2} { // two masters on one server
		if _, err := r.Claim(t.Context(), user, epoch, actor.ClaimOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := proof(user, epoch); err != nil {
			t.Errorf("master %d: %v", epoch, err)
		}
	}
	if err := proof(user, 1); !errors.Is(err, actor.ErrNewerMaster) {
		t.Errorf("the old master on the same server: %v", err)
	}
}

// The old master is on another server and does not know that it was replaced. From the
// moment when the new one has its claim, no proof of the old one may succeed.
func TestAnOldMasterElsewhereProvesNothing(t *testing.T) {
	for seed := range *crashSeeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			f := newFake(uint64(seed))
			f.delay = time.Millisecond
			ctx, user := t.Context(), userlog.UserID(uuid.New())
			old, next := newRange(t, f, Options{Tick: time.Millisecond, RotateBytes: 3000}), newRange(t, f, Options{Tick: time.Millisecond})
			if _, err := old.Claim(ctx, user, 1, actor.ClaimOptions{}); err != nil {
				t.Fatal(err)
			}
			var taken atomic.Bool
			proofs, after := 0, 0
			first, done := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(done)
				for after < 20 {
					late := taken.Load() // before the proof begins
					err := old.WritePlain(ctx, user, userlog.PlainWrite{Owner: 1})
					if err == nil {
						if proofs++; proofs == 1 {
							close(first)
						}
					}
					if late {
						after++
						if err == nil {
							t.Error("the old master has a proof after the new one has its claim")
							return
						}
					}
				}
			}()
			select {
			case <-first:
			case <-time.After(10 * time.Second):
				t.Fatal("the old master never had a proof, so this shows nothing")
			}
			time.Sleep(time.Duration(5+seed%40) * time.Millisecond)
			if _, err := next.Claim(ctx, user, 2, actor.ClaimOptions{}); err != nil {
				t.Fatal(err)
			}
			taken.Store(true)
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("a proof of the old master hangs")
			}
			if err := next.WritePlain(ctx, user, userlog.PlainWrite{Owner: 2}); err != nil {
				t.Errorf("the new master: %v", err)
			}
		})
	}
}
