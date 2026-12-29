package actor_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// calls counts what the actors do with the store, and lets a test interfere.
type calls struct {
	mu   sync.Mutex
	n    map[string]int
	once map[string]func(do func() error) error // instead of the next call
	fail map[string]bool                        // every call
	slow map[string]time.Duration               // what every call takes
}

func (c *calls) around(operation string, do func() error) error {
	c.mu.Lock()
	c.n[operation]++
	instead, fail, takes := c.once[operation], c.fail[operation], c.slow[operation]
	delete(c.once, operation)
	c.mu.Unlock()
	time.Sleep(takes)
	switch {
	case instead != nil:
		return instead(do)
	case fail:
		return actor.ErrUnknown
	}
	return do()
}

func (c *calls) reset() { c.mu.Lock(); c.n = map[string]int{}; c.mu.Unlock() }

func (c *calls) count(operation string) int { c.mu.Lock(); defer c.mu.Unlock(); return c.n[operation] }

func (c *calls) next(operation string, instead func(do func() error) error) {
	c.mu.Lock()
	c.once[operation] = instead
	c.mu.Unlock()
}

func (c *calls) failing(operation string, yes bool) {
	c.mu.Lock()
	c.fail[operation] = yes
	c.mu.Unlock()
}

func (c *calls) takes(operation string, d time.Duration) {
	c.mu.Lock()
	c.slow[operation] = d
	c.mu.Unlock()
}

// runPlain starts a master with all plain writes switched on, and a connected
// phone that has confirmed one message. So there are numbers for ticks.
func runPlain(t *testing.T, test func(t *testing.T, w *world, c *calls)) {
	t.Helper()
	runPlainMode(t, "all", test)
}

func runPlainMode(t *testing.T, mode string, test func(t *testing.T, w *world, c *calls)) {
	t.Helper()
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, modes[mode])
		c := &calls{n: map[string]int{}, once: map[string]func(func() error) error{}, fail: map[string]bool{}, slow: map[string]time.Duration{}}
		w.store.Around = c.around
		w.actors = w.master(1)
		defer func() { w.actors.Close() }()
		w.must(actor.RegisterDevice{Device: w.phone, Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})
		synctest.Wait() // the first look into Redis is over
		w.connect("c1")
		w.attach("c1")
		w.send(newSender())
		synctest.Wait()
		w.ackAll("c1")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		c.reset()
		test(t, w, c)
	})
}

func tick(id string) actor.Append {
	return actor.Append{Entry: &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{
		Receipts: []*chatv1.Receipt{{FromUserId: id, UpTo: &commonv1.Position{MessageId: id}}},
	}}}}
}

// ackAll confirms everything that a connection got.
func (w *world) ackAll(conn string) (seq int64) {
	w.t.Helper()
	w.mu.Lock()
	for _, e := range w.got[conn] {
		seq = max(seq, e.Seq)
	}
	w.mu.Unlock()
	w.must(actor.Ack{Device: w.phone, Seq: seq})
	return seq
}

func (w *world) wantOnce(conn, id string) { w.t.Helper(); w.wantTimes(conn, id, 1) }

func (w *world) wantTimes(conn, id string, want int) {
	w.t.Helper()
	n := 0
	for _, got := range w.received(conn) {
		if got == id {
			n++
		}
	}
	if n != want {
		w.t.Errorf("the phone got the tick %d times on connection %s, want %d", n, conn, want)
	}
}

func TestTicksNeedNoBatch(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		for range 3 {
			id := uuid.NewString()
			w.must(tick(id))
			synctest.Wait()
			w.wantOnce("c1", id)
			w.ackAll("c1")
			time.Sleep(time.Second)
		}
		if c.count("write") != 0 || c.count("write_plain") != 3 || c.count("confirm") != 3 {
			t.Errorf("3 ticks and their acks: %v", c.n)
		}
		time.Sleep(6 * time.Minute) // the actor stops
		if w.actors.Has(w.owner) {
			t.Fatal("the actor still runs")
		}
		if c.count("write") != 1 || c.count("write_plain") != 4 { // the rows of finished tasks, and the ticks
			t.Errorf("at the stop: %v, want one batch and one more plain write", c.n)
		}
		if n := len(w.store.Ticking(w.owner)); n != 0 {
			t.Errorf("%d confirmed ticks are left", n)
		}
		// The next actor of the same master goes on with the numbers.
		c.reset()
		id := uuid.NewString()
		w.must(tick(id))
		synctest.Wait()
		w.wantOnce("c1", id)
		if n := len(w.received("c1")); n != 5 || c.count("write") != 0 {
			t.Errorf("%d entries, want 5, each once; %v", n, c.n)
		}
	})
}

// A new master takes over while the old one saves a tick. The steps come in every
// order: N the new one takes its number, L it claims the user and loads the log,
// W the tick is saved, C ZooKeeper is asked. Either the old one refuses the tick,
// or the new one knows it.
func TestTickAtAnOldMaster(t *testing.T) {
	for _, tt := range []struct {
		order string
		got   int // how often the phone gets the tick; it knows the id
	}{
		{"NLWC", 1}, // the new one does not know it: refusing it is the only way
		{"NWLC", 2},
		{"NWCL", 2},
		{"WNLC", 2},
		{"WNCL", 2},
		{"WCNL", 1}, // the only one that is accepted
	} {
		t.Run(tt.order, func(t *testing.T) {
			runPlain(t, func(t *testing.T, w *world, c *calls) {
				var second *actor.Registry
				defer func() { second.Close() }()
				takeOver := func(steps string) {
					for _, step := range steps {
						if step == 'N' {
							second = w.master(2)
						} else if _, err := second.Do(t.Context(), w.owner, actor.Wake{}); err != nil {
							t.Error(err)
						}
					}
				}
				before, rest, _ := strings.Cut(tt.order, "W")
				between, after, _ := strings.Cut(rest, "C")
				c.next("write_plain", func(do func() error) error { takeOver(before); return do() })
				c.next("confirm", func(do func() error) error {
					takeOver(between)
					err := do()
					takeOver(after)
					return err
				})
				id, accepted := uuid.NewString(), tt.order == "WCNL"
				_, err := w.actors.Do(t.Context(), w.owner, tick(id))
				if accepted && err != nil || !accepted && !errors.Is(err, actor.ErrUnavailable) {
					t.Fatalf("the old master answers %v", err)
				}
				if !accepted { // whoever asked tries again
					if _, err := second.Do(t.Context(), w.owner, tick(id)); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(time.Second)
				synctest.Wait()
				if w.actors.Has(w.owner) != accepted {
					t.Errorf("the old actor goes on: %v", !accepted)
				}
				w.connect("c2")
				if _, err := second.Do(t.Context(), w.owner, actor.Attach{Device: w.phone, Route: actor.Route{Server: "s", Conn: "c2"}}); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				w.wantTimes("c2", id, tt.got)
				w.oneMeaning()
			})
		})
	}
}

// The new master has claimed the user, and the old one saves a tick just before
// the new one reads the ticks. The old one refuses it, and nothing is lost.
func TestTickWhileTheNewMasterLoads(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		id := uuid.NewString()
		c.next("load_plain", func(do func() error) error {
			if _, err := w.actors.Do(t.Context(), w.owner, tick(id)); !errors.Is(err, actor.ErrUnavailable) {
				t.Errorf("the old master: %v", err)
			}
			return do()
		})
		second := w.master(2)
		defer second.Close()
		w.connect("c2")
		if _, err := second.Do(t.Context(), w.owner, actor.Attach{Device: w.phone, Route: actor.Route{Server: "s", Conn: "c2"}}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		w.wantOnce("c2", id) // also if nobody repeats it
		if _, err := w.actors.Do(t.Context(), w.owner, tick(uuid.NewString())); !errors.Is(err, actor.ErrUnavailable) {
			t.Errorf("the old master answers %v afterwards", err)
		}
		w.oneMeaning()
	})
}

// A load first claims the user. Then it reads the log and the tables of plain writes
// at the same time. The copy that this server has from its time as a slave replaces
// the log, but not these tables: a master sends no plain writes to its slaves.
func TestLoad(t *testing.T) {
	const claim, log, plain = 3 * ms, 20 * ms, 7 * ms
	for _, tt := range []struct {
		mode, copied string
		over         map[string]time.Duration // when each call was over
	}{
		{"off", "", map[string]time.Duration{"claim": claim, "load": claim + log}},
		{"off", "now", map[string]time.Duration{"claim": claim}},
		{"all", "", map[string]time.Duration{"claim": claim, "load": claim + log, "load_plain": claim + plain}},
		{"all", "now", map[string]time.Duration{"claim": claim, "load_plain": claim + plain}},
		{"all", "too early", map[string]time.Duration{"claim": claim, "load": claim + log, "load_plain": claim + plain}},
	} {
		t.Run(fmt.Sprintf("%s, copied %q", tt.mode, tt.copied), func(t *testing.T) {
			runPlainMode(t, tt.mode, func(t *testing.T, w *world, c *calls) {
				w.set(func() { w.alive["c1"] = false; w.routes = map[userlog.DeviceID]actor.Route{} })
				var warm *userlog.State
				note := func() {
					st, err := w.store.Claim(t.Context(), w.owner, 1, actor.ClaimOptions{})
					if err != nil {
						t.Fatal(err)
					}
					log, err := w.store.Load(t.Context(), w.owner)
					if err != nil {
						t.Fatal(err)
					}
					warm = userlog.NewState(w.owner, w.config.Limits, st.Static, log, time.Now())
				}
				if tt.copied == "too early" {
					note()
				}
				message, id := w.send(newSender()), uuid.NewString()
				w.must(tick(id))
				time.Sleep(time.Second)
				w.actors.Close()
				if tt.copied == "now" {
					note()
				}

				term := w.mastership(2)
				term.Warm = func(userlog.UserID) *userlog.State { return warm }
				w.actors = w.serve(term)
				c.takes("claim", claim)
				c.takes("load", log)
				c.takes("load_plain", plain)
				var mu sync.Mutex
				start, over := time.Now(), map[string]time.Duration{}
				w.store.Around = func(operation string, do func() error) error {
					err := c.around(operation, do)
					mu.Lock()
					over[operation] = time.Since(start)
					mu.Unlock()
					return err
				}
				w.must(actor.Wake{})
				last := time.Duration(0)
				for _, d := range tt.over {
					last = max(last, d)
				}
				if took := time.Since(start); took != last || !maps.Equal(over, tt.over) {
					t.Errorf("%v after %v, want %v after %v", over, took, tt.over, last)
				}
				synctest.Wait() // it has looked for connections and found none
				w.connect("c2")
				w.attach("c2")
				synctest.Wait()
				w.wantOnce("c2", message)
				w.wantOnce("c2", id)
			})
		})
	}
}

// One part of a load fails. What the others have found must not be used.
func TestAPartOfALoadFails(t *testing.T) {
	for _, part := range []string{"claim", "load", "load_plain"} {
		t.Run(part, func(t *testing.T) {
			runPlain(t, func(t *testing.T, w *world, c *calls) {
				w.set(func() { w.alive["c1"] = false; w.routes = map[userlog.DeviceID]actor.Route{} })
				message, id := w.send(newSender()), uuid.NewString()
				w.must(tick(id))
				time.Sleep(time.Second)
				w.actors.Close()
				w.actors = w.master(2)
				w.connect("c2")
				c.failing(part, true)
				if _, err := w.actors.Do(t.Context(), w.owner, actor.Wake{}); !errors.Is(err, actor.ErrUnavailable) {
					t.Errorf("answered with %v", err)
				}
				time.Sleep(10 * time.Second)
				if got := w.received("c2"); len(got) != 0 {
					t.Errorf("the phone got %v", got)
				}
				c.failing(part, false)
				time.Sleep(20 * time.Second) // the actor tries again without being asked
				w.wantOnce("c2", message)
				w.wantOnce("c2", id)
			})
		})
	}
}

// oneMeaning checks that no seq was sent to the phone for two entries.
func (w *world) oneMeaning() {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	entries := map[int64]string{}
	for _, list := range w.got {
		for _, e := range list {
			if other, known := entries[e.Seq]; known && other != e.EntryId {
				w.t.Errorf("seq %d means %s and %s", e.Seq, other, e.EntryId)
			}
			entries[e.Seq] = e.EntryId
		}
	}
}

// The old master stands still with a tick in its hands. The new one saves a
// message meanwhile. The number of the late tick must not confirm the message.
func TestLateTickOfAPausedMaster(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		w.set(func() { w.alive["c1"] = false; w.routes = map[userlog.DeviceID]actor.Route{} })
		var late func() error
		c.next("write_plain", func(do func() error) error { late = do; return actor.ErrUnknown })
		id := uuid.NewString()
		if _, err := w.actors.Do(t.Context(), w.owner, tick(id)); err == nil {
			t.Fatal("an unknown result was answered with yes")
		}
		first := w.actors
		w.actors = w.master(2)
		message := w.send(newSender())
		if err := late(); err != nil {
			t.Fatal(err)
		}
		w.must(tick(id)) // Kafka gives it to the new master

		w.connect("c2")
		w.attach("c2")
		synctest.Wait()
		if got := w.received("c2"); !slices.Equal(got, []string{message, id}) {
			t.Fatalf("got %v", got)
		}
		w.ackAll("c2")
		time.Sleep(6 * time.Minute) // both stop
		w.oneMeaning()
		if left := w.store.Ticking(w.owner); len(left) != 0 {
			t.Errorf("%d ticks are left, also the late one", len(left))
		}
		if left := w.store.InLog(w.owner); len(left) != 0 {
			t.Errorf("%d messages are left", len(left))
		}
		first.Close()
	})
}

// The result of a plain write is not known. The caller repeats the tick.
func TestPlainWriteWithAnUnknownResult(t *testing.T) {
	for _, was := range []string{"lost", "saved", "late", notConfirmed} {
		t.Run(was, func(t *testing.T) {
			runPlain(t, func(t *testing.T, w *world, c *calls) {
				var late func() error
				times := 1
				switch was {
				case "lost":
					c.next("write_plain", func(func() error) error { return actor.ErrUnknown })
				case "saved":
					c.next("write_plain", func(do func() error) error { _ = do(); return actor.ErrUnknown })
				case "late":
					c.next("write_plain", func(do func() error) error { late = do; return actor.ErrUnknown })
				default:
					c.next("confirm", func(func() error) error { return actor.ErrUnknown })
					times = 2 // the log is loaded again, and has it already
				}
				id := uuid.NewString()
				if _, err := w.actors.Do(t.Context(), w.owner, tick(id)); !errors.Is(err, actor.ErrUnavailable) {
					t.Fatalf("answered with %v", err)
				}
				w.must(tick(id))
				synctest.Wait()
				w.wantTimes("c1", id, times)
				w.ackAll("c1")
				if was == notConfirmed {
					w.tickRowsGo()
				}
				if late != nil {
					_ = late()
				}
				time.Sleep(6 * time.Minute)
				w.attach("c1") // starts it again
				synctest.Wait()
				w.wantTimes("c1", id, times)
				if n := len(w.store.Ticking(w.owner)); n != 0 {
					t.Errorf("%d ticks are left", n)
				}
				w.oneMeaning()
			})
		})
	}
}

// notConfirmed is a write that ZooKeeper did not confirm afterwards. The phone can
// get its ticks twice then, with one id, and shows them once.
const notConfirmed = "saved, but not confirmed"

// tickRowsGo sends a message. After a load there are no numbers for ticks, so the
// next ones are saved by a batch. Their rows go with a later one.
func (w *world) tickRowsGo() {
	w.t.Helper()
	w.send(newSender())
	synctest.Wait()
	w.ackAll("c1")
}

// eventIDs returns the ids under which Kafka got the copies of messages.
func (w *world) eventIDs() (ids []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, t := range w.kafka {
		if c := t.GetCopy(); c != nil {
			ids = append(ids, c.Meta.EventId)
		}
	}
	return ids
}

// Kafka has a task, and the server dies before that is saved.
func TestCrashBeforeAFinishedTaskIsSaved(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		before := len(w.eventIDs())
		c.failing("write_plain", true) // from here on the first master saves no mark
		w.send(newSender())
		time.Sleep(time.Second)
		if ids := w.eventIDs()[before:]; len(ids) != 1 || w.tasksLeft() == 0 {
			t.Fatalf("%d copies, %d tasks: the test needs one of each", len(ids), w.tasksLeft())
		}
		w.actors.Close()
		c.failing("write_plain", false)

		w.actors = w.master(2)
		w.must(actor.Wake{}) // the sweep
		time.Sleep(10 * time.Second)
		ids := w.eventIDs()[before:]
		if len(ids) != 2 || ids[0] != ids[1] {
			t.Errorf("the copy was sent as %v, want twice with one id", ids)
		}
		if n := w.tasksLeft(); n != 0 {
			t.Errorf("%d unfinished tasks", n)
		}
		w.actors.Close()

		w.actors = w.master(3)
		w.must(actor.Wake{})
		time.Sleep(10 * time.Second)
		if n := len(w.eventIDs()[before:]); n != 2 {
			t.Errorf("a finished task was sent again: %d times", n)
		}
	})
}

// A task that an earlier one is waiting for must not be marked with it.
func TestOnlyFinishedTasksAreMarked(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		s := newSender()
		before := len(w.eventIDs())
		w.set(func() { w.down = true })
		w.send(s)
		w.send(s)
		time.Sleep(time.Minute)
		if n := w.tasksLeft(); n < 2 {
			t.Fatalf("%d unfinished tasks", n)
		}
		// Another server of the same user, as after a crash.
		w.set(func() { w.down = false })
		w.actors.Close()
		w.actors = w.master(2)
		w.must(actor.Wake{})
		time.Sleep(time.Minute)
		if n := len(w.eventIDs()[before:]); n < 2 {
			t.Errorf("%d of 2 copies were sent", n)
		}
		if n := w.tasksLeft(); n != 0 {
			t.Errorf("%d unfinished tasks", n)
		}
	})
}

// While the tables of plain writes do not answer, nothing is lost and the actor
// does not try all the time.
func TestPlainWritesFailForLong(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		c.failing("write_plain", true)
		w.send(newSender())
		synctest.Wait()
		time.Sleep(10 * time.Minute)
		if n := c.count("write_plain"); n < 10 || n > 60 {
			t.Errorf("%d attempts in 10 minutes", n)
		}
		if n := len(w.eventIDs()); n != 2 {
			t.Errorf("%d copies: a task that Kafka has is sent again and again", n)
		}
		id := uuid.NewString()
		if _, err := w.actors.Do(t.Context(), w.owner, tick(id)); err == nil {
			t.Error("a tick that is not saved was answered with yes")
		}
		c.failing("write_plain", false)
		w.must(tick(id))
		synctest.Wait()
		w.wantOnce("c1", id)
		time.Sleep(time.Minute)
		if n := w.tasksLeft(); n != 0 {
			t.Errorf("%d tasks are not marked", n)
		}
	})
}

// A message goes with the next batch even if plain writes fail.
func TestMessagesDoNotWaitForPlainWrites(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		c.failing("write_plain", true)
		c.failing("confirm", true)
		s := newSender()
		for range 5 {
			w.send(s)
			time.Sleep(time.Second)
		}
		synctest.Wait()
		if got := w.received("c1"); len(got) != 6 {
			t.Errorf("%d of 6 messages", len(got))
		}
		w.ackAll("c1")
		time.Sleep(time.Second)
		if n := len(w.store.InLog(w.owner)); n != 0 {
			t.Errorf("%d confirmed messages are left", n)
		}
	})
}

func TestStopSavesWhatDevicesConfirmed(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, _ *calls) {
		id := uuid.NewString()
		w.must(tick(id))
		synctest.Wait()
		w.ackAll("c1")
		w.actors.Close() // SIGTERM
		if n := len(w.store.Ticking(w.owner)); n != 0 {
			t.Errorf("%d confirmed ticks are left", n)
		}
		w.actors = w.master(2)
		w.connect("c2")
		w.attach("c2") // the phone does not say what it has
		synctest.Wait()
		if got := w.received("c2"); len(got) != 0 {
			t.Errorf("the phone gets %d entries again", len(got))
		}
	})
}

// A crash forgets which ticks were confirmed. The phone gets them again.
func TestCrashForgetsConfirmedTicks(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, _ *calls) {
		id := uuid.NewString()
		w.must(tick(id))
		synctest.Wait()
		w.ackAll("c1")
		second := w.master(2) // the first one is never asked again
		w.connect("c2")
		if _, err := second.Do(t.Context(), w.owner, actor.Attach{Device: w.phone, Route: actor.Route{Server: "s", Conn: "c2"}}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		w.wantOnce("c2", id)
		w.oneMeaning()
		second.Close()
	})
}

func TestTicksForMoreThanTheReserve(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		const many = 2500
		for range many {
			w.must(tick(uuid.NewString()))
		}
		synctest.Wait()
		for range many / 256 {
			w.ackAll("c1")
			synctest.Wait()
		}
		if got := w.received("c1"); len(got) != many+1 {
			t.Errorf("%d of %d entries", len(got), many+1)
		}
		if n := c.count("write"); n == 0 || n > 4 {
			t.Errorf("%d batches, want one for about 1,000 numbers", n)
		}
		w.oneMeaning()
	})
}

func TestDeletedAccountHasNoPlainRows(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		var late func() error
		c.next("write_plain", func(do func() error) error { late = do; return do() })
		w.must(tick(uuid.NewString()))
		w.must(tick(uuid.NewString()))
		synctest.Wait()
		deleted := &userv1.UserEvent{Meta: &commonv1.EventMeta{EventId: uuid.NewString()}, UserId: w.owner.String(),
			Change: &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}}
		for {
			_, err := w.actors.Do(t.Context(), w.owner, actor.UserEvent{Event: deleted})
			if err == nil {
				break
			}
			if !errors.Is(err, actor.ErrBusy) {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
		}
		if err := late(); err != nil {
			t.Fatal(err)
		}
		w.must(tick(uuid.NewString())) // is thrown away
		if n := len(w.store.Ticking(w.owner)); n != 0 {
			t.Errorf("%d ticks of a deleted account", n)
		}
		rows, err := w.store.LoadPlain(context.Background(), w.owner)
		if err != nil || len(rows.Finished)+len(rows.Confirmed)+len(rows.Entries) != 0 {
			t.Errorf("rows %+v, %v", rows, err)
		}
	})
}

// The ack of a website is noted and not saved, and then the website is removed.
func TestNotedAckOfARemovedDevice(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		website := userlog.DeviceID(uuid.New())
		w.must(actor.RegisterDevice{Device: website, Kind: commonv1.DeviceKind_DEVICE_KIND_WEB})
		w.set(func() { w.alive["web"] = true; w.routes[website] = actor.Route{Server: "s", Conn: "web"} })
		w.must(actor.Attach{Device: website, Route: actor.Route{Server: "s", Conn: "web"}})
		id := uuid.NewString()
		w.must(tick(id))
		synctest.Wait()
		seq := w.ackAll("c1")
		w.must(actor.Ack{Device: website, Seq: seq})
		w.must(actor.UserEvent{Event: &userv1.UserEvent{Meta: &commonv1.EventMeta{EventId: uuid.NewString()}, UserId: w.owner.String(),
			Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: website.String()}}}})
		w.must(actor.Ack{Device: website, Seq: seq + 1}) // too late
		synctest.Wait()
		w.ackAll("c1")
		c.reset()
		time.Sleep(6 * time.Minute)
		if w.actors.Has(w.owner) {
			t.Error("the actor never stops")
		}
		if n := c.count("write") + c.count("write_plain"); n > 2 {
			t.Errorf("%v", c.n)
		}
		if n := len(w.store.Ticking(w.owner)); n != 0 {
			t.Errorf("%d ticks wait for a device that is gone", n)
		}
	})
}

// A phone that names a number which nobody gave out confirms nothing that comes
// later.
func TestAckAboveTheLastNumber(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, _ *calls) {
		w.must(actor.Ack{Device: w.phone, Seq: 1 << 40})
		w.set(func() { w.alive["c1"] = false; w.routes = map[userlog.DeviceID]actor.Route{} })
		w.must(actor.Detach{Device: w.phone, Conn: "c1"})
		message := w.send(newSender())
		id := uuid.NewString()
		w.must(tick(id))
		time.Sleep(6 * time.Minute)
		w.connect("c2")
		w.attach("c2")
		synctest.Wait()
		if got := w.received("c2"); !slices.Equal(got, []string{message, id}) {
			t.Errorf("got %v", got)
		}
	})
}

// A batch times out, the log is loaded again without it, and then it lands. Its
// message has a number from below those that are set aside.
func TestLateBatchBelowTheReserve(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		landed := false
		c.next("write", func(late func() error) error {
			c.next("write", func(do func() error) error { // the one that would keep it out
				if err := late(); err != nil {
					t.Error(err)
				}
				landed = true
				return do()
			})
			return actor.ErrUnknown
		})
		s := newSender()
		op := s.message(uuid.NewString())
		if _, err := w.actors.Do(t.Context(), w.owner, op); err == nil {
			t.Fatal("an unknown result was answered with yes")
		}
		w.must(actor.Wake{}) // loads the log, and the phone has everything in it
		time.Sleep(time.Second)
		synctest.Wait()
		if !landed {
			t.Fatal("the late batch did not land")
		}
		w.must(op) // the app repeats it
		w.send(newSender())
		synctest.Wait()
		w.wantOnce("c1", op.MessageId)
	})
}

const ms = time.Millisecond

// The answer to a batch is lost, the state is loaded again, and only then does
// the batch arrive. Either it is refused, or its message and its tasks are on
// their way soon, although nobody writes again.
func TestLateBatchIsNoticed(t *testing.T) {
	for _, late := range []time.Duration{0, 20 * ms, 100 * ms, 300 * ms, 500 * ms, time.Second, 5 * time.Second} {
		t.Run(late.String(), func(t *testing.T) { runPlain(t, func(t *testing.T, w *world, c *calls) { lateBatch(t, w, c, late) }) })
	}
}

func lateBatch(t *testing.T, w *world, c *calls, late time.Duration) {
	s, id := newSender(), uuid.NewString()
	w.set(func() { w.kafka = nil })
	landed := make(chan error, 1)
	c.next("write", func(do func() error) error {
		c.next("write", func(again func() error) error { // the next one takes a moment
			time.Sleep(50 * ms)
			return again()
		})
		go func() { time.Sleep(late); landed <- do() }()
		return actor.ErrUnknown
	})
	// The phone gives up at once and never sends it again.
	if _, err := w.actors.Do(t.Context(), w.owner, s.message(id)); !errors.Is(err, actor.ErrUnavailable) {
		t.Fatalf("error %v", err)
	}
	time.Sleep(20 * time.Second)
	synctest.Wait()
	want := 1
	switch err := <-landed; {
	case errors.Is(err, actor.ErrConflict):
		want = 0
	case err != nil:
		t.Fatal(err)
	}
	t.Logf("%v later: landed %d", late, want)
	got := 0
	for _, e := range w.received("c1") {
		if e == id {
			got++
		}
	}
	if n := w.sent("Copy"); n != want || got != want {
		t.Errorf("the copy was sent %d times, and the phone got it %d times; want %d", n, got, want)
	}
}
