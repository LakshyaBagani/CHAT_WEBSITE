package actor_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// withJournal starts a master with the journal, for a user with a connected phone.
// The first load is over for two minutes, and nothing is left to do.
func withJournal(t *testing.T, test func(t *testing.T, w *world, c *calls)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, modes["journal"])
		w.config.Limits.Fixes = userlog.Fixes{TickIDs: true, LinkedWebsite: true, CopyOrder: true, ConfirmSkips: true}
		c := &calls{n: map[string]int{}, once: map[string]func(func() error) error{}, fail: map[string]bool{}, slow: map[string]time.Duration{}}
		w.store.Around = c.around
		w.actors = w.master(1)
		defer func() { w.actors.Close() }()
		w.must(actor.RegisterDevice{Device: w.phone, Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})
		synctest.Wait()
		w.connect("c1")
		w.attach("c1")
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		c.reset()
		test(t, w, c)
	})
}

// copied is the copy of a message that somebody sent to a group.
func copied(id, sender, group, after string) actor.Append {
	return actor.Append{After: after, Entry: &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: id, SenderId: sender, SenderDeviceId: sender, Chat: userlog.Group(group), SavedAtMs: time.Now().UnixMilli(),
		Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: secret}}},
	}}}}
}

func aCopy(id string) actor.Append { return copied(id, uuid.NewString(), uuid.NewString(), "") }

func (w *world) try(op actor.Op) error {
	_, err := w.actors.Do(context.Background(), w.owner, op)
	return err
}

// start gives an operation to the actor and does not wait for its answer.
func (w *world) start(op actor.Op) <-chan error {
	w.t.Helper()
	wait, err := w.actors.Start(context.Background(), w.owner, op)
	if err != nil {
		w.t.Fatal(err)
	}
	answer := make(chan error, 1)
	go func() { _, err := wait(); answer <- err }()
	return answer
}

func answered(answer <-chan error) bool {
	synctest.Wait()
	return len(answer) > 0
}

// link adds a website that never connects.
func (w *world) link() {
	w.t.Helper()
	w.must(actor.RegisterDevice{Device: userlog.DeviceID(uuid.New()), Kind: commonv1.DeviceKind_DEVICE_KIND_WEB})
}

// nothingIsLeft checks the database after everybody has got everything and the actor
// has stopped.
func (w *world) nothingIsLeft(conn string) {
	w.t.Helper()
	synctest.Wait()
	w.ackAll(conn)
	time.Sleep(10 * time.Minute)
	synctest.Wait()
	if w.actors.Has(w.owner) || w.saved() != 0 || w.store.Unfinished(w.owner) != 0 || w.store.Hints(w.owner) != 0 {
		w.t.Errorf("an actor: %v, %d entries, %d tasks, %d hints", w.actors.Has(w.owner), w.saved(), w.store.Unfinished(w.owner), w.store.Hints(w.owner))
	}
}

// The numbers here are the reason for the journal.
func TestWhatTheJournalCosts(t *testing.T) {
	read := func(w *world) actor.MarkRead {
		who := uuid.NewString()
		return actor.MarkRead{Read: userlog.Read{Device: w.phone.String(), Chat: userlog.Direct(who), UpTo: []*chatv1.ReadUpTo{
			{SenderId: who, UpTo: &commonv1.Position{SavedAtMs: time.Now().UnixMilli(), MessageId: uuid.NewString()}}}}}
	}
	for _, tt := range []struct {
		name string
		do   func(w *world)
		want map[string]int // until nothing is left; all others must be 0
	}{
		{"a direct message", func(w *world) { w.send(newSender()) },
			map[string]int{"row": 1, "put_hint": 1, "write": 1, "write_plain": 3, "confirm": 1}},
		{"a copy of a group message", func(w *world) { w.must(aCopy(uuid.NewString())) },
			map[string]int{"put_hint": 1, "write_plain": 4, "confirm": 2}},
		{"a tick", func(w *world) { w.must(tick(uuid.NewString())) },
			map[string]int{"put_hint": 1, "write_plain": 4, "confirm": 2}},
		{"a read", func(w *world) { w.must(read(w)) },
			map[string]int{"put_hint": 1, "write_plain": 2, "confirm": 1}},
		{"an own copy that nobody needs", func(w *world) { w.must(w.ownMessage(uuid.NewString())) },
			map[string]int{"confirm": 1}},
		{"100 messages, one a second", func(w *world) {
			s := newSender()
			for range 100 {
				w.send(s)
				synctest.Wait()
				w.ackAll("c1")
				time.Sleep(time.Second)
			}
		}, map[string]int{"row": 1, "put_hint": 1, "write": 100, "write_plain": 102, "confirm": 2}},
		{"100 copies, one a second", func(w *world) {
			for range 100 {
				w.must(aCopy(uuid.NewString()))
				synctest.Wait()
				w.ackAll("c1")
				time.Sleep(time.Second)
			}
		}, map[string]int{"put_hint": 1, "write_plain": 202, "confirm": 101}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			withJournal(t, func(t *testing.T, w *world, c *calls) {
				tt.do(w)
				synctest.Wait()
				w.ackAll("c1")
				time.Sleep(3 * time.Minute)
				synctest.Wait()
				got := maps.Clone(c.n)
				if !maps.Equal(got, tt.want) {
					t.Errorf("got %v, want %v", got, tt.want)
				}
				w.nothingIsLeft("c1")
			})
		})
	}
}

// The claim of a new master sets seqs aside, so its first copy needs no batch.
func TestTheFirstCopyOfAMaster(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		w.actors.Close()
		w.actors = w.master(2)
		w.must(aCopy(uuid.NewString()))
		if c.count("claim") != 1 || c.count("write") != 0 || c.count("write_plain") == 0 {
			t.Errorf("claims, batches, plain writes: %d, %d, %d", c.count("claim"), c.count("write"), c.count("write_plain"))
		}
	})
}

// While a plain write is on its way, the others wait, and then go together. Their
// ids are read with one call.
func TestOneWriteForAllThatWait(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		c.takes("write_plain", 20*time.Millisecond)
		start := time.Now()
		var answers []<-chan error
		var ids []string
		for range 80 {
			id := uuid.NewString()
			op := aCopy(id)
			op.Entry.GetMessage().PrevId = uuid.NewString() // must be looked for
			answers, ids = append(answers, w.start(op)), append(ids, id)
		}
		for _, answer := range answers {
			if err := <-answer; err != nil {
				t.Error(err)
			}
		}
		if took := time.Since(start); took > 40*time.Millisecond || c.count("write_plain") > 2 || c.count("ids") > 2 || c.count("write") > 0 {
			t.Errorf("after %v: %v", took, c.n)
		}
		synctest.Wait()
		if got := w.received("c1"); !slices.Equal(got, ids) {
			t.Errorf("got %d entries, or in another order", len(got))
		}
		c.takes("write_plain", 0)
		w.nothingIsLeft("c1")
	})
}

// A message comes while the plain write with a copy is on its way. Both are answered
// with the batch. What the plain write has saved is only a leftover.
func TestABatchTakesOpenJobsAlong(t *testing.T) {
	for _, end := range []string{"saved", "failed", "not confirmed", "saved late"} {
		t.Run(end, func(t *testing.T) {
			withJournal(t, func(t *testing.T, w *world, c *calls) {
				var late func() error
				c.next("write_plain", func(do func() error) error {
					time.Sleep(time.Second)
					switch end {
					case "failed":
						return actor.ErrUnknown
					case "saved late":
						late = do
						return actor.ErrUnknown
					}
					return do()
				})
				if end == "not confirmed" {
					c.next("confirm", func(func() error) error { return context.DeadlineExceeded })
				}
				id := uuid.NewString()
				answer := w.start(aCopy(id))
				time.Sleep(100 * time.Millisecond)
				if answered(answer) {
					t.Fatal("answered before the write")
				}
				message := w.send(newSender())
				if !answered(answer) || <-answer != nil {
					t.Error("the copy was not saved with the batch")
				}
				w.wantOnce("c1", id)
				w.wantOnce("c1", message)
				w.must(aCopy(id)) // a repeat
				time.Sleep(2 * time.Second)
				if late != nil {
					_ = late()
				}

				first := w.actors
				w.actors = w.master(2)
				w.connect("c2")
				w.attach("c2")
				synctest.Wait()
				w.wantOnce("c2", id)
				w.wantOnce("c2", message)
				if n := c.count("write"); n != 1 {
					t.Errorf("%d batches", n)
				}
				w.nothingIsLeft("c2")
				first.Close()
			})
		})
	}
}

// A batch takes an open copy along, but has no place for its notification. It is
// saved, and nobody gets an answer. Its entry does not name that of the copy, which is
// then only a leftover, however well its own write went.
func TestABatchWithoutAnswerLeavesACopyOut(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		w.actors.Close()
		w.config.Limits.MaxTasks = 1
		w.set(func() { w.down = true }) // Kafka: notifications wait
		w.actors = w.master(2)
		w.connect("c2")
		w.attach("c2")
		time.Sleep(time.Second)
		c.next("write_plain", func(do func() error) error { time.Sleep(time.Second); return do() })
		c.next("write", func(do func() error) error {
			if err := do(); err != nil {
				t.Error(err)
			}
			return actor.ErrUnknown
		})
		op := aCopy(uuid.NewString())
		copied := w.start(op)
		time.Sleep(100 * time.Millisecond)
		if err := w.try(newSender().message(uuid.NewString())); !errors.Is(err, actor.ErrUnavailable) {
			t.Fatalf("the batch has an answer: %v", err)
		}
		time.Sleep(time.Minute)
		w.set(func() { w.down = false })
		if <-copied != nil { // the worker brings it again
			w.ackAll("c2")
			time.Sleep(time.Minute)
			w.must(op)
		}
		synctest.Wait()
		w.wantOnce("c2", op.Entry.EntryId)
		w.nothingIsLeft("c2")
	})
}

// Nobody says that this server is still the master. The caller must try again. The
// log is loaded again only if there may be another master.
func TestACopyThatIsNotConfirmed(t *testing.T) {
	for _, tt := range []struct {
		name  string
		look  func(ctx context.Context) error
		loads int
	}{
		{"replaced", func(context.Context) error { return fmt.Errorf("epoch: %w", shardroute.ErrReplaced) }, 1},
		{"an error", func(context.Context) error { return errors.New("connection lost") }, 0},
		{"no answer", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			withJournal(t, func(t *testing.T, w *world, c *calls) {
				w.confirm = func(ctx context.Context, _ int64) error { return tt.look(ctx) }
				id, start := uuid.NewString(), time.Now()
				if err := w.try(aCopy(id)); !errors.Is(err, actor.ErrUnavailable) || time.Since(start) > time.Second {
					t.Errorf("after %v: %v", time.Since(start), err)
				}
				w.confirm = nil
				time.Sleep(time.Second)
				w.must(aCopy(id))
				synctest.Wait()
				w.wantOnce("c1", id)
				if n := c.count("load"); n != tt.loads {
					t.Errorf("loaded %d times, want %d", n, tt.loads)
				}
				w.nothingIsLeft("c1")
			})
		})
	}
}

// A batch gets no answer, and it is saved only after the user was loaded again and a
// copy got a number. The claim must have kept it out.
func TestABatchThatComesLate(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		var late func() error
		c.next("write", func(do func() error) error { late = do; return actor.ErrUnknown })
		s, message := newSender(), uuid.NewString()
		if err := w.try(s.message(message)); !errors.Is(err, actor.ErrUnavailable) {
			t.Fatalf("answered with %v", err)
		}
		time.Sleep(time.Second) // loaded again
		id := uuid.NewString()
		w.must(aCopy(id))
		if err := late(); !errors.Is(err, actor.ErrConflict) {
			t.Errorf("the late batch: %v", err)
		}
		w.must(s.message(message))
		synctest.Wait()
		if got := w.received("c1"); !slices.Equal(got, []string{id, message}) {
			t.Errorf("got %v", got)
		}
		w.nothingIsLeft("c1")
	})
}

// More copies than numbers were set aside: a batch takes some and sets new ones aside.
func TestNumbersRunOut(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		group, sender, last := uuid.NewString(), uuid.NewString(), ""
		var ids []string
		for i := range 2600 {
			id := uuid.NewString()
			w.must(copied(id, sender, group, last))
			ids, last = append(ids, id), id
			if i%200 == 0 {
				w.ackAll("c1")
			}
		}
		for range 5 {
			synctest.Wait()
			w.ackAll("c1")
			time.Sleep(time.Second)
		}
		if got := w.received("c1"); !slices.Equal(got, ids) {
			t.Errorf("got %d entries, want %d in order", len(got), len(ids))
		}
		if n := c.count("write"); n < 2 || n > 3 {
			t.Errorf("%d batches for 2,600 copies", n)
		}
		w.nothingIsLeft("c1")
	})
}

func TestTheQueueIsFull(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		c.takes("write_plain", 5*time.Second)
		busy, saved := 0, 0
		for range 10 {
			var wg sync.WaitGroup
			var mu sync.Mutex
			for range 50 {
				wg.Go(func() {
					ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
					defer cancel()
					_, err := w.actors.Do(ctx, w.owner, tick(uuid.NewString()))
					mu.Lock()
					defer mu.Unlock()
					if errors.Is(err, actor.ErrBusy) {
						busy++
					}
				})
			}
			wg.Wait()
			// Nobody waits for these any more, so they do not fill the queue for ever.
		}
		var answers []<-chan error
		for range 200 {
			answers = append(answers, w.start(tick(uuid.NewString())))
			synctest.Wait()
		}
		for _, answer := range answers {
			if <-answer == nil {
				saved++
			}
		}
		if saved < 100 {
			t.Errorf("%d busy, %d saved", busy, saved)
		}
		c.takes("write_plain", 0)
		w.nothingIsLeft("c1")
	})
}

// A copy whose caller has gone is not saved: he asks again.
func TestTheCallerIsGone(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		c.takes("write_plain", time.Second)
		first, id := w.start(aCopy(uuid.NewString())), uuid.NewString()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		if _, err := w.actors.Do(ctx, w.owner, aCopy(id)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		w.wantTimes("c1", id, 0)
		w.must(aCopy(id))
		synctest.Wait()
		w.wantOnce("c1", id)
	})
}

// A stop saves what stays true whoever writes it, without asking anybody. It deletes
// nothing.
func TestTheLastWrite(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		w.must(tick(uuid.NewString()))
		w.send(newSender())
		time.Sleep(time.Second) // the copy is finished, but that is not saved
		seq := w.ackAll("c1")
		c.reset()
		w.confirm = func(context.Context, int64) error { t.Error("ZooKeeper was asked"); return nil }
		entries := w.saved()
		w.actors.Close()
		if c.count("write") != 0 || c.count("write_plain") != 1 || w.saved() != entries {
			t.Errorf("%v, %d entries of %d are left", c.n, w.saved(), entries)
		}
		rows, err := w.store.LoadPlain(t.Context(), w.owner)
		if err != nil || rows.Confirmed[w.phone.String()] != seq || rows.Finished[userlog.WorkCopy] == 0 {
			t.Errorf("saved: %v %v, want %d; %v", rows.Confirmed, rows.Finished, seq, err)
		}
		if w.store.Hints(w.owner) == 0 {
			t.Error("nobody will look at the ticks that are not told")
		}
		w.confirm = nil
		ticks := w.sent("Receipts")
		w.actors = w.master(2)
		w.must(actor.Wake{}) // the sweep
		time.Sleep(time.Second)
		if n := w.sent("Receipts") - ticks; n != 1 {
			t.Errorf("%d double ticks after the takeover", n)
		}
		w.connect("c2")
		w.attach("c2")
		w.nothingIsLeft("c2")
	})
}

// The ring has changed: this server has a new number, and perhaps the user belongs to
// another shard. Nothing may be saved under the old number.
func TestTheNumberOfTheMasterChanges(t *testing.T) {
	for _, moved := range []bool{false, true} {
		t.Run(fmt.Sprintf("the user has moved: %v", moved), func(t *testing.T) {
			withJournal(t, func(t *testing.T, w *world, c *calls) {
				w.actors.Close()
				number := int64(2)
				term := w.mastership(2)
				term.Current = func() (int64, bool) { return number, true }
				term.Owns = func(_ userlog.UserID, epoch int64) bool { return !moved || epoch == 2 }
				w.actors = w.serve(term)
				w.attach("c1")
				synctest.Wait()

				number = 3
				w.set(func() { w.newest = 3 })
				c.reset()
				id := uuid.NewString()
				err := w.try(aCopy(id))
				synctest.Wait()
				if moved {
					if err == nil || c.count("write_plain") > 0 || c.count("claim") > 0 || w.actors.Has(w.owner) {
						t.Errorf("answered with %v: %v", err, c.n)
					}
					return
				}
				if err != nil || c.count("claim") != 1 {
					t.Errorf("answered with %v: %v", err, c.n)
				}
				w.wantOnce("c1", id)
			})
		})
	}
}

// A device that was away for long gets everything from both tables, once and in order,
// and nothing that a failed write has left. The ticks for it are made from there too.
func TestADeviceThatIsFarBehind(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		w.set(func() { w.alive["c1"] = false; w.routes = map[userlog.DeviceID]actor.Route{} })
		people := []*sender{newSender(), newSender(), newSender()}
		var ids []string
		for i := range 1500 {
			switch {
			case i%3 == 0:
				ids = append(ids, w.send(people[i/3%3]))
				continue
			case i%50 == 1:
				c.next("confirm", func(func() error) error { return context.DeadlineExceeded })
				_ = w.try(aCopy(uuid.NewString())) // is saved, but nobody was told so
			}
			id := uuid.NewString()
			w.must(aCopy(id))
			ids = append(ids, id)
		}
		w.connect("c2")
		w.attach("c2")
		for range 12 {
			synctest.Wait()
			w.ackAll("c2")
			time.Sleep(time.Second)
		}
		if got := w.received("c2"); !slices.Equal(got, ids) {
			t.Errorf("got %d entries, want %d in order", len(got), len(ids))
		}
		told := map[string]string{}
		w.set(func() {
			for _, task := range w.kafka {
				if r := task.GetReceipts(); r != nil {
					told[r.ToUserId] = r.Receipts[len(r.Receipts)-1].UpTo.MessageId
				}
			}
		})
		for _, p := range people {
			if told[p.user] != p.last {
				t.Error("a sender has no tick for his last message")
			}
		}
		if len(told) != 3+1000 {
			t.Errorf("%d senders got ticks, want 1003", len(told))
		}
		w.nothingIsLeft("c2")
	})
}

// The rest of a failed write is still in the table when a device needs what is not in
// memory any more. Nobody may ever see it, and its sender gets no tick for it.
func TestLeftoversAreNotRead(t *testing.T) {
	for _, taken := range []bool{false, true} {
		t.Run(fmt.Sprintf("a batch took it along: %v", taken), func(t *testing.T) {
			withJournal(t, func(t *testing.T, w *world, c *calls) {
				w.set(func() { w.alive["c1"] = false; w.routes = map[userlog.DeviceID]actor.Route{} })
				s, op := newSender(), aCopy(uuid.NewString())
				var ids []string
				if taken {
					c.takes("write_plain", time.Second)
					answer := w.start(op)
					time.Sleep(time.Millisecond)
					ids = append(ids, w.send(s), op.Entry.EntryId)
					if err := <-answer; err != nil {
						t.Error(err)
					}
				} else {
					c.next("confirm", func(func() error) error { return context.DeadlineExceeded })
					if w.try(op) == nil {
						t.Fatal("not confirmed, but answered with yes")
					}
					ids = append(ids, w.send(s))
				}
				big := strings.Repeat("a", 60<<10)
				for range 40 { // more than the memory of one user
					m := s.message(uuid.NewString())
					m.Content.GetText().Text = big
					w.must(m)
					s.last = m.MessageId
					ids = append(ids, m.MessageId)
				}
				w.connect("c2")
				w.attach("c2")
				for range 10 {
					synctest.Wait()
					w.ackAll("c2")
					time.Sleep(300 * time.Millisecond)
				}
				if got := w.received("c2"); !slices.Equal(got, ids) {
					t.Errorf("got %d entries, want %d, each once", len(got), len(ids))
				}
				ticks := 0
				w.set(func() {
					for _, task := range w.kafka {
						if task.GetReceipts().GetToUserId() == op.Entry.GetMessage().SenderId {
							ticks++
						}
					}
				})
				if taken != (ticks > 0) {
					t.Errorf("%d ticks for the sender of the copy", ticks)
				}
				w.nothingIsLeft("c2")
			})
		})
	}
}

// No numbers are left for a plain write, and only ticks wait. The batch that sets new
// ones aside must save them, or the log never takes a tick again.
func TestTicksInABatch(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		copied := uuid.NewString()
		w.must(aCopy(copied))
		want := []string{copied}
		for range 1200 { // more than were set aside
			id := uuid.NewString()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			_, err := w.actors.Do(ctx, w.owner, tick(id))
			cancel()
			if err != nil {
				t.Fatalf("after %d entries: %v", len(want), err)
			}
			want = append(want, id)
			w.ackAll("c1")
		}
		synctest.Wait()
		if got := w.received("c1"); !slices.Equal(got, want) {
			t.Errorf("got %d entries, want %d in order", len(got), len(want))
		}
		w.nothingIsLeft("c1")
	})
}

// Jobs that need no write do not wait until something else happens.
func TestJobsWithoutAWrite(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		c.takes("write_plain", time.Second)
		answers := []<-chan error{w.start(aCopy(uuid.NewString()))}
		synctest.Wait()
		for range 220 { // more than two rounds
			answers = append(answers, w.start(actor.MarkRead{}))
			synctest.Wait()
		}
		time.Sleep(time.Second)
		synctest.Wait()
		for i, answer := range answers {
			if !answered(answer) {
				t.Fatalf("job %d still waits", i)
			}
		}
	})
}

// An actor that must go, and cannot save which tasks are finished, leaves its hint:
// somebody has to look at the user again.
func TestTheHintStays(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		w.actors.Close()
		w.memory = 1 // whoever grows sends the others away
		w.actors = w.master(2)
		c.failing("write_plain", true)
		w.send(newSender())
		time.Sleep(time.Second) // its copy is finished, but that is not saved
		if _, err := w.actors.Do(t.Context(), userlog.UserID(uuid.New()), actor.Wake{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if w.actors.Has(w.owner) {
			t.Fatal("another user needs the memory, but the actor is still there")
		}
		if w.store.Unfinished(w.owner) == 0 || w.store.Hints(w.owner) == 0 {
			t.Errorf("%d tasks, %d hints", w.store.Unfinished(w.owner), w.store.Hints(w.owner))
		}
		c.failing("write_plain", false)
		w.must(actor.Wake{}) // the sweep
		w.connect("c2")
		w.attach("c2")
		w.nothingIsLeft("c2")
	})
}

// Other users need the memory a few seconds after this one was used. What would have
// waited for another write is saved and deleted at once. Otherwise the hint stays, and
// each sweep loads the user again, for ever if the memory is always short. If the write
// fails, he goes without it, and the hint stays.
func TestWhoMustGoLeavesNothing(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("fails %v", fails), func(t *testing.T) {
			withJournal(t, func(t *testing.T, w *world, c *calls) {
				w.actors.Close()
				w.memory = 1 // whoever grows sends the others away
				w.actors = w.master(2)
				w.connect("c2")
				w.attach("c2")
				w.send(newSender())
				w.must(aCopy(uuid.NewString()))
				synctest.Wait()
				w.ackAll("c2")
				time.Sleep(2 * time.Second)
				if !w.actors.Has(w.owner) {
					t.Fatal("nobody else needs the memory yet")
				}
				c.reset()
				c.failing("write_plain", fails)
				if _, err := w.actors.Do(t.Context(), userlog.UserID(uuid.New()), actor.Wake{}); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if w.actors.Has(w.owner) {
					t.Error("another user needs the memory, but the actor is still there")
				}
				if rest := w.store.Hints(w.owner) + w.saved(); fails != (rest > 0) || c.count("write_plain") > 2 {
					t.Errorf("%d hints and entries are left after %d plain writes", rest, c.count("write_plain"))
				}
			})
		})
	}
}

// A master stops after the phone has confirmed all, but before the rest of a failed
// write is deleted. The next one reads the entries again to make their ticks.
func TestNoTickForLeftovers(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		c.next("confirm", func(func() error) error { return context.DeadlineExceeded })
		op := aCopy(uuid.NewString())
		if w.try(op) == nil {
			t.Fatal("not confirmed, but answered with yes")
		}
		c.failing("write_plain", true) // nothing is deleted
		s := newSender()
		big := strings.Repeat("a", 60<<10)
		for range 40 { // more than one load reads
			m := s.message(uuid.NewString())
			m.Content.GetText().Text = big
			w.must(m)
			s.last = m.MessageId
			synctest.Wait()
		}
		last := w.ackAll("c1")
		c.failing("write_plain", false)
		w.actors.Close()
		rows, err := w.store.LoadPlain(t.Context(), w.owner)
		if err != nil || rows.Confirmed[w.phone.String()] != last || len(rows.Entries) == 0 {
			t.Fatalf("confirmed %v of %d, %d entries: %v", rows.Confirmed, last, len(rows.Entries), err)
		}
		w.set(func() { w.kafka = nil })
		w.actors = w.master(2)
		w.must(actor.Wake{})
		time.Sleep(time.Second)
		told := map[string]string{}
		w.set(func() {
			for _, task := range w.kafka {
				for _, r := range task.GetReceipts().GetReceipts() {
					told[task.GetReceipts().ToUserId] = r.GetUpTo().GetMessageId()
				}
			}
		})
		if len(told) != 1 || told[s.user] != s.last {
			t.Errorf("ticks for %v, want one for %s", told, s.user)
		}
		w.connect("c2")
		w.attach("c2")
		w.nothingIsLeft("c2")
	})
}

// A server dies, or is replaced and lives on, at every single step of a day of a user.
// Whoever got no answer asks the next master. In the end the phone has everything once
// (or twice under one id), in the right order, and every sender has his tick.
func TestEveryStepCanBeTheLast(t *testing.T) {
	for _, way := range []string{"dies before", "dies after", "dies, and its write comes late", "lives on"} {
		t.Run(way, func(t *testing.T) {
			t.Parallel()
			for step := 1; ; step++ {
				reached := false
				synctest.Test(t, func(t *testing.T) {
					defer func() {
						if t.Failed() {
							t.Logf("at step %d", step)
						}
					}()
					reached = aDay(t, way, step)
				})
				if !reached {
					if step < 20 {
						t.Errorf("only %d steps", step)
					}
					return
				}
			}
		})
	}
}

// aDay reports whether there were so many steps.
func aDay(t *testing.T, way string, step int) (reached bool) {
	w := newWorld(t, modes["journal"])
	w.config.Limits.Fixes = userlog.Fixes{TickIDs: true, LinkedWebsite: true, CopyOrder: true, ConfirmSkips: true}
	var mu sync.Mutex
	steps, dead := 0, false
	replaced := make(chan struct{})
	var late []func() error
	first := &node{Memory: w.store}
	first.around = func(operation string, do func() error) error {
		mu.Lock()
		steps++
		now, gone := steps == step, dead
		if now && way != "lives on" {
			dead = true
		}
		mu.Unlock()
		switch {
		case gone:
			return actor.ErrUnknown
		case !now:
			time.Sleep(time.Millisecond)
			return do()
		}
		reached = true
		if way == "dies after" {
			_ = do()
		}
		close(replaced)
		if way == "dies, and its write comes late" {
			mu.Lock()
			late = append(late, do)
			mu.Unlock()
		}
		if way == "lives on" {
			time.Sleep(5 * time.Second) // the new one is there now
			return do()
		}
		return actor.ErrUnknown
	}
	old := w.serveFrom(first, 1)
	defer old.Close()
	current, conn := old, "c1"
	w.connect("c1")
	takeOver := func() {
		select {
		case <-replaced:
		default:
			return
		}
		if current != old {
			return
		}
		if way != "lives on" {
			w.set(func() { w.alive["c1"] = false })
		}
		current, conn = w.serveFrom(&node{Memory: w.store}, 2), "c2"
		w.connect("c2")
		_, _ = current.Do(t.Context(), w.owner, actor.Attach{Device: w.phone, Route: actor.Route{Server: "s", Conn: "c2"}})
	}
	defer func() {
		if current != old {
			current.Close()
		}
	}()
	// Everybody asks until he gets an answer.
	ask := func(op actor.Op) any {
		for range 100 {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			answer, err := current.Do(ctx, w.owner, op)
			cancel()
			if err == nil {
				return answer
			}
			takeOver()
			time.Sleep(50 * time.Millisecond)
		}
		t.Error("no answer")
		return nil
	}
	ack := func() {
		synctest.Wait()
		seq := int64(0)
		w.set(func() {
			for _, e := range w.got[conn] {
				seq = max(seq, e.Seq)
			}
		})
		ask(actor.Ack{Device: w.phone, Seq: seq})
	}

	ask(actor.RegisterDevice{Device: w.phone, Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})
	ask(actor.Attach{Device: w.phone, Route: actor.Route{Server: "s", Conn: conn}})
	s, group, member := newSender(), uuid.NewString(), uuid.NewString()
	var ids []string
	last := ""
	for round := range 3 {
		id := uuid.NewString()
		ask(s.message(id))
		s.last = id
		ids = append(ids, id)
		id = uuid.NewString()
		op := copied(id, member, group, last)
		ask(op)
		last = id
		ids = append(ids, id)
		takeOver()
		ack()
		if round > 0 {
			time.Sleep(40 * time.Second)
			takeOver()
		}
	}
	ask(actor.MarkRead{Read: userlog.Read{Device: w.phone.String(), Chat: userlog.Direct(s.user), UpTo: []*chatv1.ReadUpTo{
		{SenderId: s.user, UpTo: &commonv1.Position{SavedAtMs: time.Now().UnixMilli(), MessageId: s.last}}}}})
	time.Sleep(time.Minute)
	for range 2 { // the server can still die while it does the rest
		takeOver()
		mu.Lock()
		for _, do := range late {
			_ = do()
		}
		late = nil
		mu.Unlock()
		if w.store.Hints(w.owner) > 0 {
			ask(actor.Wake{}) // the sweep
		}
		for range 3 {
			time.Sleep(time.Minute)
			ack()
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
	}

	// The phone puts both connections together, and skips what it has.
	var got []string
	told := map[string]bool{}
	w.set(func() {
		for _, c := range []string{"c1", "c2"} {
			for _, e := range w.got[c] {
				if r := e.GetReceipts(); r != nil && len(r.Receipts) == 0 {
					continue // see State.Unsure
				}
				if !slices.Contains(got, e.EntryId) {
					got = append(got, e.EntryId)
				}
				if e.PrevSeq != nil {
					t.Error("a device sees prev_seq")
				}
			}
		}
		for _, task := range w.kafka {
			for _, r := range task.GetReceipts().GetReceipts() {
				told[fmt.Sprint(task.GetReceipts().ToUserId, r.Kind, r.UpTo.MessageId)] = true
			}
		}
	})
	if !slices.Equal(got, ids) {
		t.Errorf("the phone has %v, want %v", got, ids)
	}
	for _, want := range []string{
		fmt.Sprint(s.user, chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED, s.last),
		fmt.Sprint(s.user, chatv1.ReceiptKind_RECEIPT_KIND_READ, s.last),
		fmt.Sprint(member, chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED, last),
	} {
		if !told[want] {
			t.Error("a tick is missing")
		}
	}
	if w.saved() != 0 || w.store.Unfinished(w.owner) != 0 || w.store.Hints(w.owner) != 0 || current.Has(w.owner) {
		t.Errorf("%d entries, %d tasks, %d hints are left, an actor: %v", w.saved(), w.store.Unfinished(w.owner), w.store.Hints(w.owner), current.Has(w.owner))
	}
	return reached
}

// node is the way of one server to the store, to Kafka and to the devices. A test can
// interfere with each step.
type node struct {
	*storetest.Memory
	w      *world
	around func(operation string, do func() error) error // nil: nothing in between
}

func (n *node) do(operation string, do func() error) error {
	if n.around == nil {
		return do()
	}
	return n.around(operation, do)
}

func (n *node) Claim(ctx context.Context, u userlog.UserID, epoch int64, o actor.ClaimOptions) (c userlog.Claimed, err error) {
	err = n.do("claim", func() (err error) { c, err = n.Memory.Claim(ctx, u, epoch, o); return err })
	return c, err
}

func (n *node) Load(ctx context.Context, u userlog.UserID) (l userlog.Loaded, err error) {
	err = n.do("load", func() (err error) { l, err = n.Memory.Load(ctx, u); return err })
	return l, err
}

func (n *node) Write(ctx context.Context, u userlog.UserID, epoch int64, b *userlog.Batch) error {
	return n.do("write", func() error { return n.Memory.Write(ctx, u, epoch, b) })
}

func (n *node) LoadPlain(ctx context.Context, u userlog.UserID) (rows userlog.PlainRows, err error) {
	err = n.do("load_plain", func() (err error) { rows, err = n.Memory.LoadPlain(ctx, u); return err })
	return rows, err
}

func (n *node) IDs(ctx context.Context, u userlog.UserID, ids []string) (found map[string]*chatv1.IdRow, err error) {
	err = n.do("ids", func() (err error) { found, err = n.Memory.IDs(ctx, u, ids); return err })
	return found, err
}

func (n *node) WritePlain(ctx context.Context, u userlog.UserID, w userlog.PlainWrite) error {
	return n.do("write_plain", func() error { return n.Memory.WritePlain(ctx, u, w) })
}

func (n *node) PutHint(ctx context.Context, u userlog.UserID, epoch int64) error {
	return n.do("put_hint", func() error { return n.Memory.PutHint(ctx, u, epoch) })
}

func (n *node) DeleteHints(ctx context.Context, u userlog.UserID, epoch int64) error {
	return n.do("delete_hints", func() error { return n.Memory.DeleteHints(ctx, u, epoch) })
}

func (n *node) Push(ctx context.Context, to actor.Route, d userlog.DeviceID, entries []*chatv1.LogEntry) (outcome actor.PushOutcome, err error) {
	err = n.do("push", func() (err error) { outcome, err = n.w.Push(ctx, to, d, entries); return err })
	return outcome, err
}

func (n *node) Close(ctx context.Context, to actor.Route, d userlog.DeviceID, loggedOut bool) error {
	return n.w.Close(ctx, to, d, loggedOut)
}

func (n *node) Send(ctx context.Context, u userlog.UserID, tasks []userlog.Task) (taken map[string]actor.Place, err error) {
	err = n.do("send", func() (err error) { taken, err = n.w.Send(ctx, u, tasks); return err })
	return taken, err
}

func (n *node) Give(ctx context.Context, u userlog.UserID, t userlog.Task) (left []string, err error) {
	err = n.do("give", func() (err error) { left, err = n.w.Give(ctx, u, t); return err })
	return left, err
}

func (n *node) Passed(p actor.Place) (passed, known bool) { return n.w.Passed(p) }

// serveFrom makes the actors of a server that has just taken this number.
func (w *world) serveFrom(n *node, epoch int64) *actor.Registry {
	n.w = w
	term, m := w.mastership(epoch), metrics.New(prometheus.NewRegistry())
	term.Confirm = func(ctx context.Context, epoch int64) error {
		return n.do("confirm", func() error { return w.askZooKeeper(ctx, epoch) })
	}
	r := actor.NewRegistry(w.config, actor.Deps{
		Log: n, Plain: n, Hints: n, Devices: n, Routes: w, Tasks: n, Users: w, Slaves: w, Metrics: m,
		Logger: slog.New(slog.NewJSONHandler(&w.logs, nil)),
	}, term, actor.NewBudget(64<<20, m))
	w.set(func() { w.masters = append(w.masters, r) })
	return r
}
