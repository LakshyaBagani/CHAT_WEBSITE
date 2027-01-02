package bkstore

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

var crashSeeds = flag.Int("bk.seeds", 60, "random histories of the crash test")

// history is what one user has written, as a witness who does not trust the store.
type history struct {
	id       userlog.UserID
	epoch    int64 // the last claim that was saved
	rev      int64
	tried    map[string]int64  // message id: seq, for all tries
	text     map[string]string // what was written
	saved    map[string]bool   // the store has said so
	refused  map[string]bool   // the store has said that it is not there
	seen     map[string]bool   // a read has returned it
	deleteTo int64
}

func message(id, text string, seq int64, at time.Time) *chatv1.LogEntry {
	return &chatv1.LogEntry{Seq: seq, EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: id, SenderId: id, SavedAtMs: at.UnixMilli(),
		Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: text}}}}}}
}

func batchOf(static userlog.Static, e *chatv1.LogEntry) *userlog.Batch {
	from := static.Rev
	static.Rev++
	static.LogSeq = e.Seq
	return &userlog.Batch{FromRev: from, ToRev: static.Rev, Static: static, At: time.Now(), Puts: []userlog.Row{
		{RowKey: userlog.RowKey{Kind: userlog.KindMessage, Sort: userlog.SeqKey(e.Seq)}, Body: e, TTL: time.Hour},
		{RowKey: userlog.RowKey{Kind: userlog.KindID, Sort: e.EntryId}, Body: &chatv1.IdRow{Seq: e.Seq}, TTL: time.Hour, OnlyIfNew: true},
	}}
}

// check compares what the store has with what the witness knows.
func (h *history) check(t *testing.T, when string, list []*chatv1.LogEntry) {
	t.Helper()
	there := map[string]bool{}
	last := int64(0)
	for _, e := range list {
		if e.Seq <= last {
			t.Errorf("%s: seq %d comes after %d", when, e.Seq, last)
		}
		last = e.Seq
		if there[e.EntryId] {
			t.Errorf("%s: %s is there twice", when, e.EntryId)
		}
		there[e.EntryId] = true
		if want, tried := h.tried[e.EntryId]; !tried || want != e.Seq {
			t.Errorf("%s: %s has seq %d, but was written with %d", when, e.EntryId, e.Seq, want)
		}
		if h.refused[e.EntryId] {
			t.Errorf("%s: %s is there, but was refused", when, e.EntryId)
		}
		if got := e.GetMessage().GetContent().GetText().GetText(); got != h.text[e.EntryId] {
			t.Errorf("%s: %s has the text %.20q, want %.20q", when, e.EntryId, got, h.text[e.EntryId])
		}
		h.seen[e.EntryId] = true
	}
	for id := range h.saved {
		if !there[id] && h.tried[id] > h.deleteTo {
			t.Errorf("%s: %s with seq %d was saved and is lost", when, id, h.tried[id])
		}
	}
	for id := range h.seen { // what somebody has read must stay too
		if !there[id] && h.tried[id] > h.deleteTo {
			t.Errorf("%s: %s with seq %d was read and is lost", when, id, h.tried[id])
		}
	}
}

func within(d time.Duration, f func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return f(ctx)
}

// life is one owner that writes for some users until ctx ends.
func (h *history) live(ctx context.Context, t *testing.T, r *Range, epoch int64, rnd *rand.Rand, shared string) {
	for ctx.Err() == nil {
		var c userlog.Claimed
		err := within(time.Second, func(ctx context.Context) (err error) {
			c, err = r.Claim(ctx, h.id, epoch, actor.ClaimOptions{})
			return err
		})
		if errors.Is(err, actor.ErrNewerMaster) {
			return
		}
		if err != nil {
			continue
		}
		var list []*chatv1.LogEntry
		if err := within(time.Second, func(ctx context.Context) (err error) {
			list, err = r.Messages(ctx, h.id, 0, maxSeq, 1<<20)
			return err
		}); err != nil {
			continue
		}
		h.check(t, fmt.Sprintf("claim by %d", epoch), list)
		static, seq := c.Static, c.LogSeq
		for _, at := range h.tried {
			seq = max(seq, at) // a number is never used again
		}
		for ctx.Err() == nil {
			seq++
			id := uuid.NewString()
			text := strings.Repeat(id, 1+rnd.IntN(20))
			if rnd.IntN(4) == 0 { // the same content as other users have
				text = shared
			}
			e := message(id, text, seq, time.Now())
			if text == shared {
				e.GetMessage().MessageId = "shared"
			}
			h.tried[id], h.text[id] = seq, text
			b := batchOf(static, e)
			upTo := int64(0)
			if rnd.IntN(5) == 0 && seq > 10 {
				upTo = seq - 1 - rnd.Int64N(10)
				b.DeleteMessagesUpTo = upTo
			}
			before := h.deleteTo
			h.deleteTo = max(before, upTo) // it can be deleted from now on
			err := within(time.Duration(1+rnd.IntN(20))*time.Millisecond, func(ctx context.Context) error { return r.Write(ctx, h.id, epoch, b) })
			if errors.Is(err, actor.ErrConflict) {
				h.refused[id] = true
				h.deleteTo = before
				break
			}
			if err != nil {
				if !errors.Is(err, actor.ErrUnknown) {
					t.Errorf("a write failed with %v", err)
				}
				break
			}
			h.saved[id] = true
			static = b.Static
		}
	}
}

// TestNothingThatWasSavedIsLost runs owners one after the other, and at the same
// time, on ledgers whose calls fail at random places.
func TestNothingThatWasSavedIsLost(t *testing.T) {
	for seed := range *crashSeeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rnd := rand.New(rand.NewPCG(uint64(seed), 1))
			f := newFake(uint64(seed))
			f.delay = time.Duration(1+rnd.IntN(2000)) * time.Microsecond
			rate := rnd.Float64() * .03
			f.fates = func(rnd *rand.Rand, operation string) fate {
				p := rate
				if operation != "append" && operation != "fetch" {
					p *= 3
				}
				if rnd.Float64() > p {
					return works
				}
				return failsFirst + fate(rnd.IntN(2))
			}
			o := Options{Namespace: "test", Name: "s0", Tick: time.Millisecond, RotateBytes: int64(rnd.IntN(20000)), CheckpointBytes: int64(1 + rnd.IntN(40000)),
				CacheBytes: int64(1 + rnd.IntN(3000)), InFlight: 1 + rnd.IntN(8), EntryChanges: 1 + rnd.IntN(8), SingleChanges: rnd.IntN(3) == 0,
				MoveBelow: rnd.Float64(), AppendTimeout: 50 * time.Millisecond, QueueChanges: 1 + rnd.IntN(50),
				CheckpointRatio: rnd.Float64() * 2, CopyRate: int64(rnd.IntN(3) * 1_000_000),
				CopyFollow: float64(seed%3) * 1.25}
			o = indexed(t, o)
			users := make([]*history, 4)
			for i := range users {
				users[i] = &history{id: userlog.UserID(uuid.New()), tried: map[string]int64{}, text: map[string]string{}, saved: map[string]bool{},
					refused: map[string]bool{}, seen: map[string]bool{}}
			}
			shared := strings.Repeat("shared ", 100)
			for epoch := int64(1); epoch <= 5; epoch++ {
				o.Owner = fmt.Sprint(epoch)
				r := New(f, o)
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration(20+rnd.IntN(150))*time.Millisecond)
				var all sync.WaitGroup
				for i, h := range users {
					all.Go(func() {
						h.live(ctx, t, r, epoch, rand.New(rand.NewPCG(uint64(seed), uint64(epoch*10)+uint64(i))), shared)
					})
				}
				if epoch > 1 && rnd.IntN(2) == 0 {
					// Half of the owners stay up while the next one takes over: see below.
					all.Wait()
					cancel()
					go func() { time.Sleep(50 * time.Millisecond); r.Close() }()
					continue
				}
				all.Wait()
				cancel()
				r.Close()
			}
			f.mu.Lock()
			f.fates = nil
			f.mu.Unlock()
			o.AppendTimeout = 10 * time.Second // nothing fails from here on, so an entry that is late only says that this computer is busy
			r := newRange(t, f, o)
			for _, h := range users {
				if _, err := r.Claim(t.Context(), h.id, 9, actor.ClaimOptions{}); err != nil {
					t.Fatal(err)
				}
				list, err := r.Messages(t.Context(), h.id, 0, maxSeq, 1<<20)
				if err != nil {
					t.Fatal(err)
				}
				h.check(t, "in the end", list)
			}
			if seed == 0 {
				n := 0
				for _, h := range users {
					n += len(h.saved)
				}
				f.mu.Lock() // the upkeep still deletes
				deleted := len(f.deleted)
				f.mu.Unlock()
				t.Logf("%d saved, %d ledgers deleted", n, deleted)
			}
			if err := r.Checkpoint(t.Context()); err != nil {
				t.Fatal(err)
			}
			known := []LedgerID{}
			r.mu.Lock()
			for l := range r.term.st.live {
				known = append(known, l)
			}
			r.mu.Unlock()
			if o.Index != nil {
				known = placesInIndex(t, r)
			}
			if extra := len(f.ledgers) - len(known); extra > 3 { // the checkpoint, the log, and perhaps an empty one
				t.Errorf("%d ledgers stay, contents are in %d", len(f.ledgers), len(known))
			}
		})
	}
}

// placesInIndex returns the ledgers that the rows on the disk need.
func placesInIndex(t *testing.T, r *Range) []LedgerID {
	t.Helper()
	v, err := r.term.st.disk.view()
	if err != nil {
		t.Fatal(err)
	}
	defer v.close()
	seen := map[LedgerID]bool{}
	all := v.t.prefix[:]
	if err := v.walk(all, after(all), false, func(_ userlog.UserID, _ userlog.Kind, _ string, row *row) (bool, error) {
		if row.content != nil {
			seen[row.content.at.ledger] = true
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	return slices.Collect(maps.Keys(seen))
}

// TestAnOldOwnerCannotSaveAnything runs an old and a new owner at the same time.
func TestAnOldOwnerCannotSaveAnything(t *testing.T) {
	for seed := range *crashSeeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			f := newFake(uint64(seed))
			f.delay = time.Millisecond
			ctx := t.Context()
			user := userlog.UserID(uuid.New())
			old, next := newRange(t, f, Options{Tick: time.Millisecond, RotateBytes: 3000}), newRange(t, f, Options{Tick: time.Millisecond})
			c, err := old.Claim(ctx, user, 1, actor.ClaimOptions{})
			if err != nil {
				t.Fatal(err)
			}
			saved := []string{}
			done := make(chan struct{})
			go func() {
				defer close(done)
				for seq, static := int64(1), c.Static; ; seq++ {
					e := message(uuid.NewString(), strings.Repeat("x", 100), seq, time.Now())
					b := batchOf(static, e)
					if err := old.Write(ctx, user, 1, b); err != nil {
						return
					}
					saved = append(saved, e.EntryId)
					static = b.Static
				}
			}()
			time.Sleep(time.Duration(5+seed%40) * time.Millisecond)
			if _, err := next.Claim(ctx, user, 2, actor.ClaimOptions{}); err != nil {
				t.Fatal(err)
			}
			list, err := next.Messages(ctx, user, 0, maxSeq, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the old owner still writes")
			}
			ids := []string{}
			for _, e := range list {
				ids = append(ids, e.EntryId)
			}
			for _, id := range saved {
				if !slices.Contains(ids, id) {
					t.Errorf("%s was saved by the old owner and is lost", id)
				}
			}
			if len(ids) > len(saved)+1 {
				t.Errorf("%d are there, but only %d were saved", len(ids), len(saved))
			}
			if _, err := old.Claim(ctx, user, 1, actor.ClaimOptions{}); !errors.Is(err, actor.ErrNewerMaster) {
				t.Errorf("the old owner claims again: %v", err)
			}
		})
	}
}

type (
	ctx   = context.Context
	entry = chatv1.LogEntry
)
