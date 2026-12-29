package ackbatch

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metricstest"
)

// production has the limits that were asked for.
var production = Config{Acks: 512, Delay: 200 * time.Millisecond, Bytes: 64 << 20, Writes: 64}

// oneAck is the memory for a user with one ack.
const oneAck = userBytes + deviceBytes

type bench struct {
	*Scheduler
	t   testing.TB
	reg *prometheus.Registry
}

func newBench(t testing.TB, c Config) *bench {
	reg := prometheus.NewRegistry()
	s := New(c, time.Now, metrics.NewAcks(reg))
	metrics.WatchAcks(reg, s.Load)
	return &bench{Scheduler: s, t: t, reg: reg}
}

// timed runs a test with fake time, and with the timer of the scheduler.
func timed(t *testing.T, c Config, test func(t *testing.T, b *bench)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		b := newBench(t, c)
		ctx, stop := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Go(func() {
			if err := b.Run(ctx); err != nil {
				t.Error(err)
			}
		})
		test(t, b)
		b.verify()
		stop()
		wg.Wait()
	})
}

func (b *bench) add(t *Ticket, newDevice bool) *Ticket {
	b.t.Helper()
	t, err := b.Add(t, newDevice)
	if err != nil {
		b.t.Fatal(err)
	}
	return t
}

func (b *bench) read() metricstest.Values { return metricstest.Read(b.t, b.reg) }

// calledNow reports whether the actor of a ticket may save, and takes the call.
func calledNow(t *Ticket) bool {
	select {
	case <-t.Called():
		return true
	default:
		return false
	}
}

// saved plays an actor whose write takes no time.
func (t *Ticket) saved() {
	t.Begin()
	t.Done()
}

// tryNow lets a ticket ask for a place without waiting for its time.
func (t *Ticket) tryNow() {
	if t == nil {
		return
	}
	s := t.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.state != pending && t.state != retrying {
		return
	}
	s.leaveQueue(t)
	s.take(t)
	s.enqueue(t, s.now())
	s.dispatch()
}

// saveAll plays the actors: whoever is called saves, until nobody is.
func saveAll(tickets []*Ticket) (saved int) {
	for again := true; again; {
		again = false
		for i, t := range tickets {
			if t != nil && calledNow(t) {
				t.saved()
				tickets[i], again = nil, true
				saved++
			}
		}
	}
	return saved
}

// verify checks everything that must always hold.
func (b *bench) verify() {
	b.t.Helper()
	if err := b.check(); err != nil {
		b.t.Fatal(err)
	}
}

func (s *Scheduler) check() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var acks, busy, queued, failed, open int
	var bytes int64
	var last time.Time
	for e := s.open.Front(); e != nil; e = e.Next() {
		t := e.Value.(*Ticket)
		if t.first.Before(last) {
			return errors.New("the open batch is not in order")
		}
		last = t.first
	}
	for e := s.tickets.Front(); e != nil; e = e.Next() {
		t := e.Value.(*Ticket)
		acks += t.waiting
		bytes += t.bytes
		if (t.inOpen != nil) != (t.waiting > 0) || t.waiting < 0 || t.taken < 0 {
			return fmt.Errorf("a ticket has %d waiting and %d taken acks", t.waiting, t.taken)
		}
		if t.inOpen != nil {
			open++
		}
		switch t.state {
		case pending:
			if t.waiting == 0 || t.taken > 0 {
				return errors.New("a pending ticket is in no batch")
			}
		case due:
			queued++
		case saving:
			busy++
		case riding:
			if !t.flight.on {
				return errors.New("a ticket rides without a write")
			}
		case retrying:
			failed++
		case ended:
			return errors.New("a ticket that has ended is still there")
		}
		if len(t.calls) > 0 && (t.state != saving || t.flight.on) {
			return errors.New("an actor is called without a place, or while it writes")
		}
		if t.bytes < t.flight.bytes+userBytes || t.flight.on && t.state != saving && t.state != riding {
			return fmt.Errorf("a ticket in state %v has %d bytes, and in its write %+v", t.state, t.bytes, t.flight)
		}
	}
	switch {
	case acks != s.acks || open != s.open.Len():
		return fmt.Errorf("%d acks of %d users wait, but %d of %d were counted", acks, open, s.acks, s.open.Len())
	case busy != s.saving || busy > s.config.Writes || queued != s.due.Len() || failed != s.retrying.Len():
		return fmt.Errorf("saving %d (%d), due %d (%d), retrying %d (%d)", busy, s.saving, queued, s.due.Len(), failed, s.retrying.Len())
	case queued > 0 && busy < s.config.Writes:
		return errors.New("somebody waits although a place is free")
	case bytes != s.used || bytes > s.config.Bytes || s.peak < s.used:
		return fmt.Errorf("%d bytes are reserved, %d were counted, limit %d", bytes, s.used, s.config.Bytes)
	case s.acks >= s.config.Acks:
		return fmt.Errorf("the open batch has %d acks", s.acks)
	case s.marks.next(s.level, s.used) != s.level:
		return fmt.Errorf("level %v does not fit %d bytes", s.level, s.used)
	case s.level > calm && s.acks > 0 && s.saving < s.config.Writes:
		return errors.New("under pressure a batch waits although a place is free")
	}
	return nil
}

// A01: one ack and nothing else.
func TestA01OneAckIsDueAfterTheDelay(t *testing.T) {
	timed(t, production, func(t *testing.T, b *bench) {
		time.Sleep(3 * time.Second) // Run has been waiting for some time
		ticket := b.add(nil, true)
		time.Sleep(199 * time.Millisecond)
		synctest.Wait()
		if calledNow(ticket) {
			t.Fatal("due after 199 ms")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if !calledNow(ticket) {
			t.Fatal("not due after 200 ms")
		}
		ticket.saved()
		v := b.read()
		if v["chat_ack_batches_total time"] != 1 || v.Sum("chat_ack_batches_total") != 1 || v["chat_ack_timer_late_seconds sum"] != 0 {
			t.Errorf("metrics %v", v)
		}
	})
}

// A02 and A03: the limit of 512, for acks of many users that come at once.
func TestA02A03FullBatches(t *testing.T) {
	for _, tt := range []struct{ acks, full, rest int }{
		{511, 0, 511}, {512, 1, 0}, {513, 1, 1}, {1024, 2, 0}, {1025, 2, 1},
	} {
		t.Run(fmt.Sprint(tt.acks), func(t *testing.T) {
			timed(t, production, func(t *testing.T, b *bench) {
				var tickets []*Ticket
				for i := range tt.acks {
					if i == 512*tt.full && tt.rest == 1 {
						time.Sleep(50 * time.Millisecond) // the last one has its own time
					}
					tickets = append(tickets, b.add(nil, true))
					b.verify()
				}
				begun := time.Now()
				synctest.Wait()
				v, l := b.read(), b.Load()
				if v["chat_ack_batches_total count"] != float64(tt.full) || v.Sum("chat_ack_batches_total") != float64(tt.full) || l.Acks != tt.rest {
					t.Fatalf("%v full batches, %d acks wait; want %d and %d", v["chat_ack_batches_total count"], l.Acks, tt.full, tt.rest)
				}
				if l.Saving+l.Due+l.Open != tt.acks || l.Saving != min(64, tt.full*512) {
					t.Fatalf("load %+v", l)
				}
				if got := saveAll(tickets); got != tt.full*512 {
					t.Fatalf("%d users of the full batches were saved, want %d", got, tt.full*512)
				}
				b.verify()
				if l = b.Load(); l.Acks != tt.rest || l.Open != tt.rest || l.Saving+l.Due != 0 {
					t.Fatalf("after the full batches %+v, want %d acks that wait", l, tt.rest)
				}
				if tt.rest == 0 {
					return
				}
				time.Sleep(time.Until(begun.Add(199 * time.Millisecond)))
				synctest.Wait()
				if saveAll(tickets) != 0 {
					t.Error("the rest was due after 199 ms")
				}
				time.Sleep(time.Millisecond)
				synctest.Wait()
				if got := saveAll(tickets); got != tt.rest {
					t.Errorf("%d of the rest were due after 200 ms, want %d", got, tt.rest)
				}
				if v = b.read(); v["chat_ack_batches_total time"] != 1 || v["chat_ack_batch_acks sum"] != float64(tt.acks) || v["chat_ack_settled_total batch"] != float64(tt.acks) {
					t.Errorf("metrics %v", v)
				}
				if b.Load().Bytes != 0 {
					t.Error("memory is still reserved")
				}
			})
		})
	}
}

// A06: later acks do not move the time of the first one, and a user with many
// acks does not hold up another one.
func TestA06TheOldestAckDecides(t *testing.T) {
	timed(t, production, func(t *testing.T, b *bench) {
		start := time.Now()
		var quiet []*Ticket
		var hot *Ticket
		for ms := range 200 {
			switch ms {
			case 0, 50, 100, 150, 199:
				quiet = append(quiet, b.add(nil, true))
			}
			hot = b.add(hot, false)
			time.Sleep(time.Millisecond)
		}
		synctest.Wait()
		if since := time.Since(start); since != 200*time.Millisecond {
			t.Fatal(since)
		}
		for i, ticket := range append(quiet, hot) {
			if !calledNow(ticket) {
				t.Errorf("user %d was not due 200 ms after the first ack", i)
			}
			ticket.saved()
		}
		if v := b.read(); v["chat_ack_batches_total time"] != 1 || v["chat_ack_batch_acks sum"] != 205 || v["chat_ack_batch_users sum"] != 6 {
			t.Errorf("metrics %v", v)
		}
		// The next batch has its own time.
		next := b.add(nil, true)
		time.Sleep(199 * time.Millisecond)
		synctest.Wait()
		if calledNow(next) {
			t.Error("the next batch was due too early")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if !calledNow(next) {
			t.Error("the next batch was not due")
		}
	})
}

// A07: the 512th ack, the timer, pressure and another write of a user at the
// same moment. Every ack has one outcome.
func TestA07EverythingAtOnce(t *testing.T) {
	for round := range 50 {
		synctest.Test(t, func(t *testing.T) {
			c := production
			if round%2 == 1 {
				c.Bytes = 512 * oneAck // the last ones come under pressure
			}
			b := newBench(t, c)
			ctx, stop := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			wg.Go(func() { _ = b.Run(ctx) })
			tickets := make([]*Ticket, 511)
			for i := range tickets {
				tickets[i] = b.add(nil, true)
			}
			time.Sleep(200*time.Millisecond - time.Nanosecond)
			var racers sync.WaitGroup
			var last *Ticket
			racers.Go(func() { time.Sleep(time.Nanosecond); last = b.add(nil, true) })
			racers.Go(func() { time.Sleep(time.Nanosecond); tickets[round].saved() }) // an ordinary write
			racers.Wait()
			tickets[round] = last
			synctest.Wait()
			b.verify()
			time.Sleep(200 * time.Millisecond) // the last one, if it came after the timer
			synctest.Wait()
			saveAll(tickets)
			b.verify()
			v := b.read()
			if v.Sum("chat_ack_settled_total") != 512 || b.Load() != (metrics.AckLoad{PeakBytes: b.Load().PeakBytes, Limit: c.Bytes}) {
				t.Fatalf("settled %v of 512, left %+v", v.Sum("chat_ack_settled_total"), b.Load())
			}
			if n := v["chat_ack_batch_acks sum"]; n != 511 && n != 512 {
				t.Fatalf("%v acks were in batches: one was in two, or was forgotten", n)
			}
			stop()
			wg.Wait()
		})
	}
}

// A late timer finds the next batch, which has its own time.
func TestALateTimerDoesNotTouchTheNextBatch(t *testing.T) {
	timed(t, production, func(t *testing.T, b *bench) {
		var tickets []*Ticket
		for range 512 { // the timer is set for 200 ms
			tickets = append(tickets, b.add(nil, true))
		}
		time.Sleep(150 * time.Millisecond)
		next := b.add(nil, true)
		saveAll(tickets)
		time.Sleep(199 * time.Millisecond) // the old timer has come and gone
		synctest.Wait()
		if calledNow(next) {
			t.Fatal("the timer of the first batch made the second one due")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if !calledNow(next) {
			t.Fatal("the second batch was not due in time")
		}
	})
}

// The first ack of a batch does not wait any more: saved with something else, or
// its device is gone. The others keep their own times.
func TestTheOldestAckIsGone(t *testing.T) {
	for name, end := range map[string]func(*Ticket){
		"saved": (*Ticket).saved, "dropped": func(t *Ticket) { t.End(Dropped) }, "fenced": func(t *Ticket) { t.End(Fenced) },
	} {
		t.Run(name, func(t *testing.T) {
			timed(t, production, func(t *testing.T, b *bench) {
				oldest := b.add(nil, true)
				time.Sleep(50 * time.Millisecond)
				second := b.add(nil, true)
				time.Sleep(50 * time.Millisecond)
				end(oldest)
				b.verify()
				time.Sleep(149 * time.Millisecond) // 199 ms after the second one
				synctest.Wait()
				if calledNow(second) {
					t.Error("due too early")
				}
				time.Sleep(time.Millisecond)
				synctest.Wait()
				if !calledNow(second) {
					t.Error("the time of the second one was moved")
				}
				if v := b.read(); v["chat_ack_batch_acks sum"] != 1 || v["chat_ack_stale_total timer"] == 0 {
					t.Errorf("metrics %v", v)
				}
			})
		})
	}
}

// A08: two processes count apart.
func TestA08EachProcessCountsForItself(t *testing.T) {
	timed(t, production, func(t *testing.T, one *bench) {
		two := newBench(t, production)
		for range 511 { // whichever shard the users are in
			one.add(nil, true)
			two.add(nil, true)
		}
		if one.Load().Acks != 511 || two.Load().Acks != 511 || one.read().Sum("chat_ack_batches_total")+two.read().Sum("chat_ack_batches_total") != 0 {
			t.Error("a batch was due although no process has 512 acks")
		}
	})
}

// A user has at most one place in the queue, and new acks wait for the next
// batch while the user is being saved.
func TestOneUserWaitsOnce(t *testing.T) {
	c := production
	c.Acks, c.Writes = 4, 1
	b := newBench(t, c)
	first := b.add(nil, true)
	hot := b.add(nil, true)
	for range 10 {
		hot = b.add(hot, false)
		b.verify()
	}
	if l := b.Load(); l.Saving != 1 || l.Due != 1 || l.Acks != 0 {
		t.Fatalf("load %+v, want both users once", l)
	}
	if !calledNow(first) {
		t.Fatal("the user with the oldest ack is not the first")
	}
	quiet := b.add(nil, true)
	first.saved()
	if !calledNow(hot) {
		t.Fatal("nobody took the free place")
	}
	hot = b.add(hot, true) // while it is being saved
	hot.saved()
	if l := b.Load(); l.Acks != 1 || l.Open != 1 {
		t.Errorf("load %+v, want only the ack of the quiet user", l)
	}
	quiet.saved()
	b.verify()
	if v := b.read(); v["chat_ack_settled_total batch"] != 12 || v["chat_ack_settled_total other_write"] != 2 {
		t.Errorf("metrics %v", v)
	}
}

// After a failure the memory stays reserved, and the place is free for others.
func TestARetryWaitsForAPlace(t *testing.T) {
	c := production
	c.Acks, c.Writes = 2, 1
	b := newBench(t, c)
	bad, good := b.add(nil, true), b.add(nil, true)
	if !calledNow(bad) {
		t.Fatal("not called")
	}
	bad.Failed()
	b.verify()
	if !calledNow(good) || b.Load().Retrying != 1 || b.Load().Bytes != 2*oneAck {
		t.Fatalf("load %+v", b.Load())
	}
	bad.Failed() // it has no place; nothing changes
	bad.tryNow()
	bad.tryNow()
	b.verify()
	if calledNow(bad) {
		t.Fatal("two users save, only one may")
	}
	good.Failed() // before its actor has seen the call
	if !calledNow(bad) {
		t.Fatal("the retry got no place")
	}
	bad.End(Found)
	good.tryNow()
	if !calledNow(good) {
		t.Fatal("not called again")
	}
	good.saved()
	b.verify()
	if v := b.read(); v["chat_ack_retries_total"] != 2 || v["chat_ack_settled_total found"] != 1 || v["chat_ack_settled_total batch"] != 1 {
		t.Errorf("metrics %v", v)
	}
}

// Those that failed are called again after a while, each time later, and all those
// of an outage only as fast as there are places.
func TestRetriesWaitLongerEachTime(t *testing.T) {
	timed(t, production, func(t *testing.T, b *bench) {
		b.jitter = func(d time.Duration) time.Duration { return d }
		var tickets []*Ticket
		for range 200 {
			tickets = append(tickets, b.add(nil, true))
		}
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		for _, wait := range []time.Duration{200, 400, 800, 1600, 3200, 5000, 5000} {
			failed := 0
			for again := true; again; { // all fail at once, 64 at a time
				again = false
				for _, ticket := range tickets {
					if calledNow(ticket) {
						ticket.Begin()
						if b.Load().Saving > 64 {
							t.Fatal("too many at the same time")
						}
						ticket.Failed()
						failed, again = failed+1, true
					}
				}
			}
			if failed != 200 || b.Load().Retrying != 200 {
				t.Fatalf("%d tries before the wait of %d ms, %+v", failed, wait, b.Load())
			}
			b.verify()
			time.Sleep(wait*time.Millisecond - time.Millisecond)
			synctest.Wait()
			if b.Load().Retrying != 200 {
				t.Errorf("tried again before %d ms", wait)
			}
			time.Sleep(firstWait/4 + time.Millisecond)
			synctest.Wait()
			if l := b.Load(); l.Retrying != 0 || l.Saving != 64 || l.Due != 136 {
				t.Errorf("after %d ms: %+v", wait, l)
			}
		}
		if saveAll(tickets) != 200 || b.Load().Bytes != 0 {
			t.Errorf("at the end %+v", b.Load())
		}
	})
}

// An actor whose write is on its way takes no second place, whatever comes in
// meanwhile, and its acks are due as soon as the write is over.
func TestNoSecondPlaceDuringAWrite(t *testing.T) {
	for _, tt := range []struct {
		name  string
		first bool // the write has an ack; otherwise it is for something else
		fails bool
	}{{"with an ack", true, false}, {"without one", false, false}, {"with an ack, and it fails", true, true}, {"without one, and it fails", false, true}} {
		t.Run(tt.name, func(t *testing.T) {
			timed(t, production, func(t *testing.T, b *bench) {
				b.jitter = func(d time.Duration) time.Duration { return d }
				var ticket *Ticket
				if tt.first {
					ticket = b.add(nil, true)
					ticket.Begin()
				}
				isNew := ticket == nil
				ticket = b.add(ticket, true)
				if isNew {
					ticket.Hold()
				}
				b.verify()
				time.Sleep(300 * time.Millisecond) // the batch of the second ack was due
				synctest.Wait()
				if l := b.Load(); calledNow(ticket) || l.Saving+l.Due != 0 || l.Acks != 0 {
					t.Fatalf("a second place: %+v", l)
				}
				if tt.fails {
					ticket.Failed()
					if calledNow(ticket) {
						t.Error("tried again at once")
					}
					time.Sleep(250 * time.Millisecond)
					synctest.Wait()
				} else if ticket.Done() {
					t.Fatal("the second ack is forgotten")
				}
				b.verify()
				if !calledNow(ticket) {
					t.Fatal("not called after the write")
				}
				ticket.saved()
				settled := 1.
				if tt.first {
					settled = 2
				}
				if v := b.read(); v["chat_ack_batches_total time"] != 1 || v.Sum("chat_ack_settled_total") != settled || b.Load().Bytes != 0 {
					t.Errorf("metrics %v", v)
				}
			})
		})
	}
}

// A call that the actor has not seen is worth nothing after a failure, and a
// ticket that has ended does nothing at all.
func TestLateCalls(t *testing.T) {
	c := production
	c.Acks = 1
	b := newBench(t, c)
	ticket := b.add(nil, true)
	ticket.Failed()
	if calledNow(ticket) {
		t.Error("a call without a place")
	}
	ticket.tryNow()
	ticket.saved()
	successor := b.add(nil, true) // the same user again
	ticket.tryNow()
	ticket.Failed()
	ticket.End(Left)
	b.verify()
	if l := b.Load(); l.Saving != 1 || l.Bytes != oneAck {
		t.Errorf("the old ticket has changed something: %+v", l)
	}
	if v := b.read(); v["chat_ack_stale_total answer"] != 1 || v.Sum("chat_ack_settled_total") != 1 {
		t.Errorf("metrics %v", v)
	}
	successor.saved()
	var none *Ticket
	none.tryNow()
	none.Failed()
	none.saved()
	none.Hold()
	none.End(Left)
	if none.Called() != nil {
		t.Error("a nil ticket is called")
	}
}

// D06: nothing to do.
func TestD06StartAndStopWithoutWork(t *testing.T) {
	timed(t, production, func(t *testing.T, b *bench) {
		time.Sleep(24 * time.Hour)
		if v := b.read(); v.Sum("chat_ack_batches_total") != 0 || b.Load() != (metrics.AckLoad{Limit: 64 << 20}) {
			t.Errorf("something has happened: %v", v)
		}
	})
	var off *Scheduler
	if off.Throttled() {
		t.Error("without a scheduler messages are refused")
	}
}

// Actors can still save after Run has ended.
func TestSavingWithoutTheTimer(t *testing.T) {
	b := newBench(t, production)
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if err := b.Run(ctx); err != nil {
		t.Fatal(err)
	}
	ticket := b.add(nil, true)
	ticket.tryNow()
	if !calledNow(ticket) {
		t.Fatal("no place")
	}
	ticket.saved()
	b.verify()
}
