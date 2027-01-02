package actor_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// Work that nobody could do for long is not forgotten, in no mode.
func TestAnUnfinishedTaskHasNoEnd(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.set(func() { w.down = true })
		w.send(newSender())
		time.Sleep(time.Second)
		w.actors.Close()
		time.Sleep(100 * 24 * time.Hour)
		w.set(func() { w.down = false })
		w.actors = w.master(2)
		w.must(actor.Wake{})
		time.Sleep(time.Minute)
		if n := w.sent("Copy"); n != 1 {
			t.Errorf("the copy was made %d times", n)
		}
	})
}

// Rows of finished tasks have the text of messages. They go away after 5 minutes,
// also if there is nothing else to save.
func TestRowsOfFinishedTasksGoAway(t *testing.T) {
	for name, test := range map[string]struct {
		then  func(w *world, c *calls)
		heavy int // batches until then; 0: any number
	}{
		"silence": {func(*world, *calls) { time.Sleep(6 * time.Minute) }, 1},
		"only ticks": {func(w *world, _ *calls) { // so the actor does not stop
			for range 12 {
				time.Sleep(time.Minute / 2)
				w.must(tick(uuid.NewString()))
			}
		}, 1},
		"a killed server": {func(w *world, _ *calls) {
			w.actors.Close()
			w.actors = w.master(2)
			w.must(actor.Wake{})
			time.Sleep(6 * time.Minute)
		}, 1},
		"a killed server, and a phone that connects all the time": {func(w *world, _ *calls) {
			w.actors.Close()
			w.actors = w.master(2)
			w.must(actor.Wake{})
			for range 12 {
				w.attach("c1")
				time.Sleep(time.Minute / 2)
			}
		}, 1},
		"the switches are off again": {func(w *world, _ *calls) { // only then Read may go off, too
			w.actors.Close()
			w.config.Limits.Split = userlog.Split{Read: true}
			w.actors = w.master(2)
			w.must(actor.Wake{})
			time.Sleep(6 * time.Minute)
		}, 1},
		"a write that fails": {func(_ *world, c *calls) {
			c.next("write", func(func() error) error { return actor.ErrUnknown })
			time.Sleep(6 * time.Minute)
		}, 0},
		"a write without an answer": {func(_ *world, c *calls) {
			c.next("write", func(do func() error) error { _ = do(); return actor.ErrUnknown })
			time.Sleep(6 * time.Minute)
		}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			runPlain(t, func(t *testing.T, w *world, c *calls) {
				w.send(newSender()) // the phone does not confirm it
				time.Sleep(10 * time.Second)
				synctest.Wait()
				if left, rows := w.tasksLeft(), w.store.Rows(w.owner, userlog.KindTask); left != 0 || rows == 0 {
					t.Fatalf("%d unfinished tasks, %d rows", left, rows)
				}
				c.reset()
				test.then(w, c)
				synctest.Wait()
				if n := w.store.Rows(w.owner, userlog.KindTask); n != 0 {
					t.Errorf("%d rows are left", n)
				}
				if n := c.count("write"); test.heavy > 0 && n != test.heavy {
					t.Errorf("%d batches, want %d", n, test.heavy)
				}
				c.reset()
				time.Sleep(30 * time.Minute)
				if n := c.count("write"); n != 0 {
					t.Errorf("%d more batches", n)
				}
				if n := w.store.Hints(w.owner); n != 0 {
					t.Errorf("%d hints are left", n)
				}
			})
		})
	}
}

// An idle actor wants to delete the rows, but a newer master has the user. It ends at
// once, and the rows are the other one's.
func TestANewerMasterCleansUp(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		w.send(newSender())
		time.Sleep(4 * time.Minute)
		second := w.master(2)
		defer second.Close()
		if _, err := second.Do(t.Context(), w.owner, actor.Wake{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute + 10*ms)
		if w.actors.Has(w.owner) {
			t.Error("the old actor goes on")
		}
		if n := w.store.Rows(w.owner, userlog.KindTask); n == 0 {
			t.Error("the old master has deleted the rows: the test shows nothing")
		}
		time.Sleep(5 * time.Minute)
		if n := w.store.Rows(w.owner, userlog.KindTask); n != 0 {
			t.Errorf("%d rows are left", n)
		}
	})
}

// A batch of the user's own takes the rows along, and the 5 minutes begin again.
func TestCleanUpWaitsForOtherBatches(t *testing.T) {
	runPlain(t, func(t *testing.T, w *world, c *calls) {
		s := newSender()
		w.send(s)
		time.Sleep(4 * time.Minute)
		c.reset()
		w.send(s)
		time.Sleep(2 * time.Minute)
		if n := c.count("write"); n != 1 {
			t.Errorf("%d batches for the second message, want 1", n)
		}
	})
}

// The clean-up is over once a batch was saved. A flush that finds nothing later is
// not a reason for another one.
func TestCleanUpComesOnce(t *testing.T) {
	runPlainMode(t, "tasks", func(t *testing.T, w *world, c *calls) {
		w.send(newSender()) // the phone does not confirm it
		for range 12 {
			time.Sleep(time.Minute / 2)
			w.attach("c1") // so the actor does not stop
		}
		if n, rows := c.count("write"), w.store.Rows(w.owner, userlog.KindTask); n != 2 || rows != 0 {
			t.Fatalf("%d batches, want the message and the clean-up; %d rows are left", n, rows)
		}
		c.reset()
		w.must(actor.Ack{Device: w.phone, Seq: 1}) // again
		time.Sleep(time.Second)
		if n := c.count("write"); n != 0 {
			t.Errorf("%d batches for an ack that says nothing new", n)
		}
	})
}

// A request loads a user for whom an earlier master has left a hint, and nothing to do. The
// actor does not know of the hint, so it stays when the actor stops. The next sweep starts
// another one, which deletes it.
func TestAHintWithoutWorkGoesAfterTheNextSweep(t *testing.T) {
	withJournal(t, func(t *testing.T, w *world, _ *calls) {
		w.actors.Close()
		if err := w.store.PutHint(t.Context(), w.owner, 1); err != nil {
			t.Fatal(err)
		}
		w.actors = w.master(2)
		w.link() // a request
		began, sweep := time.Now(), 5*time.Second
		for w.store.Hints(w.owner) > 0 && time.Since(began) < time.Hour {
			time.Sleep(sweep)
			if !w.actors.Has(w.owner) {
				t.Logf("after %s the actor is gone, and %d hints are there", time.Since(began), w.store.Hints(w.owner))
				w.actors.Tell(w.owner, actor.Wake{})
			}
		}
		if took, idle := time.Since(began), w.config.Idle; took < 2*idle || took > 2*idle+4*sweep {
			t.Errorf("the hint went after %s, not after twice %s", took, idle)
		}
	})
}
