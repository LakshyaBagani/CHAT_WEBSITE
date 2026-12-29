package ackbatch

import (
	"container/list"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
)

// state of a ticket. In every state its actor can get new acks. They belong to the
// open batch, unless a write that begins earlier takes them along.
type state int

const (
	pending  state = iota // its acks are in the open batch
	due                   // it waits for a place
	saving                // it has a place
	riding                // its actor makes a write without a place, for something else
	retrying              // its write failed, and it waits before the next try
	ended
)

// Ticket stands for the acks of one actor that are not saved. The actor gets it
// with the first one, and it ends when nothing waits any more. So a call for an
// old ticket never reaches another actor, or the same one later. Only its actor
// uses it. All methods work with a nil ticket and with one that has ended.
type Ticket struct {
	s     *Scheduler
	calls chan time.Time // cap 1; not empty only while saving

	// guarded by Scheduler.mu
	state   state
	waiting int       // acks in the open batch
	taken   int       // acks that have left it, but are in no write
	bytes   int64     // reserved for all, with those that are being written
	oldest  time.Time // time of the first ack that is in no write
	first   time.Time // time of the first one in the open batch
	since   time.Time // when it became due
	flight  flight
	wait    time.Duration // after the last failure
	again   time.Time     // when it is tried again
	inAll   *list.Element
	inOpen  *list.Element // nil: nothing in the open batch
	inQueue *list.Element // in due or retrying
}

// flight is a write on its way.
type flight struct {
	on      bool
	acks    int
	batched int // those whose batch was due
	bytes   int64
	oldest  time.Time
}

// Called receives a value when the actor may save: the time at which it got its
// place.
func (t *Ticket) Called() <-chan time.Time {
	if t == nil {
		return nil
	}
	return t.calls
}

// Begin says that a write begins that has all acks of the actor. It does not need
// a place: a write that is made for something else takes them along. Done or Failed
// must follow. The actor makes one write at a time, so until then it is not called.
func (t *Ticket) Begin() {
	if t == nil {
		return
	}
	s := t.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.flight.on || t.state == ended {
		return
	}
	f := flight{on: true, bytes: t.bytes - userBytes, oldest: t.oldest}
	if t.state == saving {
		f.batched = t.taken
		t.hush()
	} else {
		s.leaveQueue(t)
		t.state = riding
	}
	s.take(t)
	f.acks = t.taken
	t.taken, t.oldest, t.flight = 0, time.Time{}, f
}

// Hold is for a new ticket while a write is on its way that has none of its acks.
// Its actor is not called before Done or Failed.
func (t *Ticket) Hold() {
	if t == nil {
		return
	}
	s := t.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.flight.on || t.state == ended {
		return
	}
	s.leaveQueue(t)
	t.state, t.flight = riding, flight{on: true}
	s.dispatch()
}

// Done says that the write since Begin was saved. If other acks came meanwhile,
// they wait for their batch, or for a place if that was due. over reports that
// nothing waits any more: the ticket is worth nothing then.
func (t *Ticket) Done() (over bool) {
	if t == nil {
		return true
	}
	s := t.s
	s.mu.Lock()
	defer s.mu.Unlock()
	f := t.flight
	if !f.on {
		if t.state == ended {
			s.m.Stale.WithLabelValues("answer").Inc()
		}
		return t.state == ended
	}
	now := s.now()
	if f.acks > 0 {
		s.m.StageSeconds.WithLabelValues(metrics.StageAll).Observe(now.Sub(f.oldest).Seconds())
	}
	s.m.Settled.WithLabelValues("batch").Add(float64(f.batched))
	s.m.Settled.WithLabelValues("other_write").Add(float64(f.acks - f.batched))
	works := t.state == saving
	if works {
		s.saving--
	}
	t.flight, t.wait = flight{}, 0
	switch {
	case t.taken > 0:
		s.release(t, f.bytes)
		s.enqueue(t, now)
	case t.waiting > 0:
		s.release(t, f.bytes)
		t.state = pending
	default:
		s.close(t)
	}
	if works && s.level > calm && s.retrying.Len() > 0 {
		// The database works, and memory is short: the next one that failed
		// need not wait for its time.
		s.enqueue(s.retrying.Remove(s.retrying.Front()).(*Ticket), now)
	}
	s.dispatch()
	return t.state == ended
}

// Failed gives the place back after a write that failed, or that was not made. The
// acks and their memory stay, and the actor is called again after a while. Without a
// write and a place nothing changes.
func (t *Ticket) Failed() {
	if t == nil {
		return
	}
	s := t.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.state != saving && t.state != riding {
		return
	}
	s.leaveQueue(t)
	if f := t.flight; f.acks > 0 {
		t.taken, t.oldest = t.taken+f.acks, f.oldest
	}
	t.flight = flight{}
	t.wait = min(max(2*t.wait, firstWait), longestWait)
	t.again = s.now().Add(s.jitter(t.wait))
	s.wake()
	t.state, t.inQueue = retrying, s.retrying.PushBack(t)
	s.m.Retries.Inc()
	s.dispatch()
}

// leaveQueue takes a ticket out of where it waits, and takes its place away.
func (s *Scheduler) leaveQueue(t *Ticket) {
	switch t.state {
	case due:
		s.due.Remove(t.inQueue)
	case retrying:
		s.retrying.Remove(t.inQueue)
	case saving:
		t.hush()
		s.saving--
	}
	t.inQueue = nil
}

// hush takes back a call that the actor has not seen. It must not take it for the
// next one.
func (t *Ticket) hush() {
	select {
	case <-t.calls:
	default:
	}
}

// Outcome says what has become of acks that were not saved.
type Outcome string

const (
	Found   Outcome = "found"   // the log had them already, as an unclear write was saved
	Dropped Outcome = "dropped" // the device or the account is gone
	Fenced  Outcome = "fenced"  // a newer master owns the user
	Left    Outcome = "left"    // not saved before the stop; the devices bring them again
)

// End says that nothing of the actor waits any more, although no write has saved
// it. It gives back the place and the memory.
func (t *Ticket) End(how Outcome) {
	if t == nil {
		return
	}
	s := t.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.state == ended {
		s.m.Stale.WithLabelValues("answer").Inc()
		return
	}
	s.m.Settled.WithLabelValues(string(how)).Add(float64(t.flight.acks + t.taken + t.waiting))
	s.take(t)
	s.leaveQueue(t)
	s.close(t)
	s.dispatch()
}

// close forgets a ticket that is in no queue any more.
func (s *Scheduler) close(t *Ticket) {
	s.tickets.Remove(t.inAll)
	s.release(t, t.bytes)
	t.state, t.flight = ended, flight{}
}

func (s *Scheduler) release(t *Ticket, bytes int64) {
	t.bytes -= bytes
	s.used -= bytes
	s.press(s.used)
}
