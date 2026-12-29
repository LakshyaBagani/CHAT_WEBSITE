package storetest

import (
	"cmp"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

func (u *user) claim(epoch int64, o actor.ClaimOptions) userlog.Claimed {
	u.t.Helper()
	c, err := u.store.Claim(u.t.Context(), u.id, epoch, o)
	if err != nil {
		u.t.Fatal(err)
	}
	if c.OwnerEpoch != epoch {
		u.t.Errorf("the owner is %d, want %d", c.OwnerEpoch, epoch)
	}
	return c
}

// runClaim checks what a claim changes beside the owner.
func runClaim(t *testing.T, store Store, fresh func(*testing.T) *user) {
	wantNumbers := func(t *testing.T, c userlog.Claimed, last, logSeq int64) {
		t.Helper()
		if c.LastSeq != last || c.LogSeq != logSeq {
			t.Errorf("numbers from %d to %d, want from %d to %d", c.LastSeq, c.LogSeq, last, logSeq)
		}
	}

	t.Run("claim: numbers for a new user", func(t *testing.T) {
		t.Parallel()
		u := &user{t: t, store: store, id: userlog.UserID(uuid.New())}
		c := u.claim(5, actor.ClaimOptions{Reserve: 1000})
		wantNumbers(t, c, 0, 1000)
		if c.Rev != 0 {
			t.Errorf("revision %d", c.Rev)
		}
		wantNumbers(t, u.claim(5, actor.ClaimOptions{}), 1000, 1000)
	})

	t.Run("claim: numbers are set aside once", func(t *testing.T) {
		u := fresh(t) // claimed, never written
		wantNumbers(t, u.claim(5, actor.ClaimOptions{Reserve: 1000}), 0, 1000)
		wantNumbers(t, u.claim(5, actor.ClaimOptions{Reserve: 1000}), 1000, 2000) // the same master
		wantNumbers(t, u.claim(6, actor.ClaimOptions{Reserve: 10}), 2000, 2010)
		wantNumbers(t, u.claim(6, actor.ClaimOptions{}), 2010, 2010)
		wantNumbers(t, u.claim(7, actor.ClaimOptions{}), 2010, 2010)
		if c, err := store.Claim(t.Context(), u.id, 6, actor.ClaimOptions{Reserve: 1000}); !errors.Is(err, actor.ErrNewerMaster) {
			t.Errorf("an old master has claimed: %+v, %v", c, err)
		}
		c := u.claim(7, actor.ClaimOptions{})
		wantNumbers(t, c, 2010, 2010)
		if c.Rev != 0 {
			t.Errorf("an old master has changed the user: %+v", c)
		}
	})

	t.Run("claim: numbers after a batch", func(t *testing.T) {
		u := fresh(t)
		u.save(u.batch(uuid.NewString()))
		saved := u.state.Static
		c := u.claim(5, actor.ClaimOptions{Reserve: 1000})
		wantNumbers(t, c, saved.LogSeq, saved.LogSeq+1000)
		saved.LogSeq += 1000
		if c.Static != saved {
			t.Errorf("static %+v, want %+v", c.Static, saved)
		}
		u.load() // a batch goes on after the claim
		u.save(u.batch(uuid.NewString()))
		if u.load(); u.state.Rev != 2 || u.state.LogSeq != saved.LogSeq+1 {
			t.Errorf("static %+v", u.state.Static)
		}
	})

	t.Run("claim: numbers for a user without any", func(t *testing.T) {
		t.Parallel()
		u := &user{t: t, store: store, id: userlog.UserID(uuid.New())}
		wantNumbers(t, u.claim(5, actor.ClaimOptions{}), 0, 0)
		wantNumbers(t, u.claim(6, actor.ClaimOptions{}), 0, 0)
		wantNumbers(t, u.claim(6, actor.ClaimOptions{Reserve: 10}), 0, 10)
		wantNumbers(t, u.claim(7, actor.ClaimOptions{}), 10, 10)
	})

	t.Run("claim: nobody gets the same numbers", func(t *testing.T) {
		u := fresh(t)
		const each, claims = 100, 6
		var mu sync.Mutex
		var got []userlog.Claimed
		var wg sync.WaitGroup
		for range claims {
			wg.Go(func() {
				c, err := store.Claim(t.Context(), u.id, 5, actor.ClaimOptions{Reserve: each})
				if err != nil { // it may have been saved
					return
				}
				mu.Lock()
				defer mu.Unlock()
				got = append(got, c)
			})
		}
		wg.Wait()
		slices.SortFunc(got, func(a, b userlog.Claimed) int { return cmp.Compare(a.LastSeq, b.LastSeq) })
		last := int64(0)
		for _, c := range got {
			if c.LastSeq < last || c.LogSeq != c.LastSeq+each {
				t.Errorf("numbers from %d to %d, after %d", c.LastSeq, c.LogSeq, last)
			}
			last = c.LogSeq
		}
		if c := u.claim(5, actor.ClaimOptions{}); c.LogSeq < last {
			t.Errorf("the log says %d, but %d was given out", c.LogSeq, last)
		}
	})

	t.Run("claim: a batch from before it comes late", func(t *testing.T) {
		u := fresh(t)
		u.claim(5, actor.ClaimOptions{Reserve: 10})
		u.load()
		late := u.batch(uuid.NewString()) // of an actor that got no answer and has stopped
		late.FromLogSeq = u.state.LogSeq  // as with the journal
		c := u.claim(5, actor.ClaimOptions{Reserve: 1000})
		u.plain(userlog.PlainWrite{Entries: ticks("a", c.LastSeq+1)})
		if err := u.write(late); !errors.Is(err, actor.ErrConflict) {
			t.Errorf("a batch from before the claim: %v", err)
		}
		if u.load(); u.state.LogSeq != c.LogSeq || u.state.Rev != 0 || u.state.TaskCount() != 0 {
			t.Errorf("static %+v", u.state.Static)
		}
		u.save(u.batch(uuid.NewString()))
	})
}
