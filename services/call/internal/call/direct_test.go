package call_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/calltest"
)

func TestDirectCall(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	bWeb, aWeb := w.web(b, "b web"), w.web(a, "a web")
	id := w.start(a, direct(b))
	w.want("b: incoming", "b web: incoming")
	w.ok(w.ReportRinging(t.Context(), b, id))
	w.want("a: ringing")
	if _, err := w.Signal(t.Context(), a, id, []byte(offerText)); err != nil {
		t.Fatal(err)
	}
	w.want() // too early: nobody has answered

	joined := w.accept(b, id, call.OK)
	if *joined.Peer != a || joined.Access.ICE == nil || joined.Access.ICE.Expires.Sub(w.clock.Now()) > time.Hour {
		t.Errorf("joined %+v", joined)
	}
	w.want("a: accepted", "b web: stopped answered_elsewhere", "push b: stop")
	w.accept(bWeb, id, call.AnsweredElsewhere)
	w.want()

	for _, tt := range []struct {
		from call.Device
		want call.Result
	}{{a, call.OK}, {b, call.OK}, {aWeb, call.NotAllowed}, {bWeb, call.NotAllowed}, {w.user("c"), call.NotAllowed}} {
		if got, err := w.Signal(t.Context(), tt.from, id, []byte(offerText)); got != tt.want || err != nil {
			t.Errorf("signal: %v, %v, want %v", got, err, tt.want)
		}
	}
	w.want("a: signal", "b: signal")
	if got, err := w.Signal(t.Context(), a, id, make([]byte, 32<<10+1)); got != call.NotAllowed || err != nil {
		t.Errorf("large signal: %v, %v", got, err)
	}
	w.set(func() { w.offline[b.ID] = true })
	if _, err := w.Signal(t.Context(), a, id, []byte(offerText)); !errors.Is(err, call.ErrNotReached) {
		t.Errorf("signal to a device that is reconnecting: %v", err)
	}
	w.set(func() { w.offline[b.ID] = false })

	for _, d := range []call.Device{a, b} {
		if access, err := w.Renew(t.Context(), d, id); err != nil || access.ICE == nil {
			t.Errorf("renew: %v", err)
		}
	}
	for _, d := range []call.Device{aWeb, bWeb, w.user("d")} {
		if _, err := w.Renew(t.Context(), d, id); !errors.Is(err, call.ErrNotFound) {
			t.Errorf("renew by somebody else: %v", err)
		}
		if err := w.Hangup(t.Context(), d, id); !errors.Is(err, call.ErrNotAllowed) {
			t.Errorf("hang up by somebody else: %v", err)
		}
	}

	w.after(time.Hour) // no timer is left that could stop it
	w.want()
	w.ok(w.Hangup(t.Context(), b, id))
	w.want("a: stopped ended")
	w.ok(w.Hangup(t.Context(), b, id)) // the first answer was lost
	w.want("a: stopped ended")
	if got, err := w.Signal(t.Context(), a, id, nil); got != call.Ended || err != nil {
		t.Errorf("signal after the end: %v, %v", got, err)
	}
	if _, err := w.Renew(t.Context(), a, id); !errors.Is(err, call.ErrNotFound) {
		t.Errorf("renew after the end: %v", err)
	}
	w.wantMissed(id)
	if n := testutil.CollectAndCount(w.metrics, "call_active"); n != 1 {
		t.Errorf("%d series of call_active", n)
	}
}

func TestDirectCallWithoutAnswer(t *testing.T) {
	t.Parallel()
	stop := func(f func(w *world, a, b call.Device, id call.ID)) func(*world, call.Device, call.Device, call.ID) {
		return f
	}
	for name, tt := range map[string]struct {
		stop   func(w *world, a, b call.Device, id call.ID)
		want   []string
		missed bool
	}{
		"no answer": {stop(func(w *world, _, _ call.Device, _ call.ID) { w.after(ringFor) }),
			[]string{"a: stopped no_answer", "b: stopped no_answer", "b web: stopped no_answer", "push b: stop"}, true},
		"cancelled": {stop(func(w *world, a, _ call.Device, id call.ID) { w.ok(w.Hangup(w.Context(), a, id)) }),
			[]string{"b: stopped cancelled", "b web: stopped cancelled", "push b: stop"}, true},
		"declined": {stop(func(w *world, _, b call.Device, id call.ID) { w.ok(w.Decline(w.Context(), b, id, false)) }),
			[]string{"a: stopped declined", "b: stopped declined", "b web: stopped declined", "push b: stop"}, false},
		"busy": {stop(func(w *world, _, b call.Device, id call.ID) { w.ok(w.Decline(w.Context(), b, id, true)) }),
			[]string{"a: stopped busy", "b: stopped busy", "b web: stopped busy", "push b: stop"}, true},
		"hung up before the answer got through": {stop(func(w *world, _, b call.Device, id call.ID) { w.ok(w.Hangup(w.Context(), b, id)) }),
			[]string{"a: stopped declined", "b: stopped declined", "b web: stopped declined", "push b: stop"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t)
			a, b := w.user("a"), w.user("b")
			w.web(b, "b web")
			id := w.start(a, direct(b))
			w.want("b: incoming", "b web: incoming")
			tt.stop(w, a, b, id)
			w.want(tt.want...)
			if s := w.state(id); s != call.Over {
				t.Errorf("state %s", s)
			}
			if tt.missed {
				w.wantMissed(id, b)
			} else {
				w.wantMissed(id)
			}
			// Everything that comes later changes nothing.
			w.accept(b, id, call.Ended)
			w.ok(w.Decline(t.Context(), b, id, false))
			w.ok(w.Hangup(t.Context(), a, id))
			if got := w.startAs(a, id, direct(b)); got.Result != call.Ended {
				t.Errorf("start again: %+v", got)
			}
			w.after(time.Hour)
			w.want()
		})
	}
}

func TestWhoMayCall(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b, deleted := w.user("a"), w.user("b"), w.user("deleted")
	w.set(func() { w.gone[deleted.User] = true })
	for name, tt := range map[string]struct{ from, to call.Device }{
		"oneself":              {a, a},
		"nobody":               {a, calltest.NewDevice(calltest.NewUser())},
		"a deleted account":    {a, deleted},
		"from a deleted one":   {deleted, a},
		"somebody you blocked": {b, a},
	} {
		w.set(func() { w.blocks[[2]call.UserID{b.User, a.User}] = true })
		if got := w.startAs(tt.from, calltest.NewCall(), direct(tt.to)); got.Result != call.NotAllowed || got.Access != nil {
			t.Errorf("%s: %+v", name, got)
		}
	}
	w.want()
}

func TestBlockedCallerNoticesNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	w.set(func() { w.blocks[[2]call.UserID{b.User, a.User}] = true })
	id := w.start(a, direct(b))
	if _, err := w.Accept(t.Context(), b, id); !errors.Is(err, call.ErrNotFound) {
		t.Errorf("accept: %v", err)
	}
	w.after(ringFor)
	w.want("a: stopped no_answer")
	w.wantMissed(id)
	if s := w.state(id); s != call.Over {
		t.Errorf("state %s", s)
	}
	id = w.start(a, direct(b))
	w.ok(w.Hangup(t.Context(), a, id))
	w.want()
	w.wantMissed(id)
}

func TestStartTwice(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	id := calltest.NewCall()
	first := w.startAs(a, id, direct(b))
	w.want("b: incoming")
	w.clock.Advance(time.Second)
	if again := w.startAs(a, id, direct(b)); again.Result != call.OK || !again.RingUntil.Equal(first.RingUntil) {
		t.Errorf("again: %+v, first %+v", again, first)
	}
	w.want("b: incoming")
	for _, other := range []struct {
		who  call.Device
		chat call.Chat
	}{{b, direct(a)}, {w.web(a, "a web"), direct(b)}, {a, direct(w.user("c"))}} {
		if got := w.startAs(other.who, id, other.chat); got.Result != call.NotAllowed {
			t.Errorf("an id of somebody else: %+v", got)
		}
	}
	// The caller lost the connection, and with it the answer.
	w.set(func() { w.offline[a.ID] = true })
	w.accept(b, id, call.OK)
	w.want("push b: stop")
	w.set(func() { w.offline[a.ID] = false })
	w.startAs(a, id, direct(b))
	w.want("a: accepted")
	w.accept(b, id, call.OK) // the same for the other side
	w.want("a: accepted", "push b: stop")
}

func TestSleepingPhoneGetsAPush(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	w.web(b, "b web")
	w.set(func() { w.offline[b.ID] = true })
	w.start(a, direct(b))
	w.want("b web: incoming", "push b: ring")
}

// Many devices answer, the caller cancels and the time ends, all at once.
func TestOnlyOneThingHappens(t *testing.T) {
	t.Parallel()
	for range 50 {
		w := newWorld(t)
		a, b := w.user("a"), w.user("b")
		id := w.start(a, direct(b))
		w.Wait()
		w.clock.Advance(ringFor)
		var wg sync.WaitGroup
		var answers atomic.Int32
		for range 5 {
			d := w.web(b, "b web")
			wg.Go(func() {
				got, err := w.Accept(t.Context(), d, id)
				if err != nil {
					t.Error(err)
				}
				if got.Result == call.OK {
					answers.Add(1)
				}
			})
		}
		wg.Go(func() { w.ok(w.Tick(t.Context())) })
		wg.Go(func() { w.ok(w.Tick(t.Context())) })
		wg.Wait()
		s := w.state(id)
		if answers.Load() == 1 && s == call.Running {
			w.wantMissed(id)
		} else if answers.Load() == 0 && s == call.Over {
			w.wantMissed(id, b)
		} else {
			t.Fatalf("%d answers, state %s", answers.Load(), s)
		}
	}
}

func TestCancelCrossesAnAnswer(t *testing.T) {
	t.Parallel()
	for range 50 {
		w := newWorld(t)
		a, b := w.user("a"), w.user("b")
		id := w.start(a, direct(b))
		var result call.Result
		var wg sync.WaitGroup
		wg.Go(func() {
			got, err := w.Accept(t.Context(), b, id)
			result = got.Result
			w.ok(err)
		})
		wg.Go(func() { w.ok(w.Hangup(t.Context(), a, id)) })
		wg.Wait()
		if s := w.state(id); s != call.Over {
			t.Fatalf("state %s", s)
		}
		if result == call.OK {
			w.wantMissed(id)
		} else {
			w.wantMissed(id, b)
		}
	}
}

// The call is cancelled before the other side is rung: "stopped" is said again.
func TestCancelOvertakesTheRinging(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	w.set(func() { w.offline[b.ID] = true })
	id := calltest.NewCall()
	var once sync.Once
	w.set(func() {
		w.beforeSay = func(what string) {
			if what == "incoming" {
				once.Do(func() { w.ok(w.Hangup(t.Context(), a, id)) })
			}
		}
	})
	w.startAs(a, id, direct(b))
	w.want("push b: ring", "push b: stop", "push b: stop again")
}

func TestTwoPeopleCallEachOther(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	fromA, fromB := w.start(a, direct(b)), w.start(b, direct(a))
	w.want("a: incoming", "b: incoming")
	w.accept(a, fromB, call.OK)
	w.want("b: accepted", "push a: stop")
	w.ok(w.Hangup(t.Context(), a, fromA))
	w.want("b: stopped cancelled", "push b: stop")
	if w.state(fromB) != call.Running || w.state(fromA) != call.Over {
		t.Error("the two calls are not independent")
	}
}

// The server stops after each step. Another one repeats the rest, and there is
// one missed call.
func TestTimerIsTakenOver(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	id := w.start(a, direct(b))
	w.want("b: incoming")
	w.set(func() { w.chatDown = true })
	stopped := []string{"a: stopped no_answer", "b: stopped no_answer", "push b: stop"}
	w.after(ringFor + time.Hour) // no server ran in between
	w.want(stopped...)
	if s := w.state(id); s != call.Ending {
		t.Fatalf("state %s", s)
	}
	w.after(9 * time.Second)
	w.want() // the first server still has its time
	w.after(time.Second)
	w.want(stopped...)

	w.set(func() { w.chatDown = false })
	w.set(func() { // it stops after the missed call was written
		w.beforeSay = nil
		w.missed[id.String()+" "+b.User.String()]++
	})
	w.after(10 * time.Second)
	w.want(stopped...)
	w.wantMissed(id, b)
	w.after(time.Hour)
	w.want()
	if s := w.state(id); s != call.Over {
		t.Errorf("state %s", s)
	}
}

func TestTimerOfALostCall(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	id := w.start(w.user("a"), direct(w.user("b")))
	w.Wait()
	w.store.Lose(id)
	w.after(time.Hour)
	if ids, err := w.store.Due(t.Context(), w.clock.Now(), 9); len(ids) != 0 || err != nil {
		t.Errorf("timers left: %v, %v", ids, err)
	}
	if _, err := w.Accept(t.Context(), w.user("c"), id); !errors.Is(err, call.ErrNotFound) {
		t.Errorf("accept: %v", err)
	}
}

func TestStoreDown(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	w.store.Fail(errDown)
	if _, err := w.Start(t.Context(), a, calltest.NewCall(), direct(b), false); !errors.Is(err, errDown) {
		t.Errorf("start: %v", err)
	}
	if err := w.Tick(t.Context()); !errors.Is(err, errDown) {
		t.Errorf("tick: %v", err)
	}
	w.want()
}
