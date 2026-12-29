// Package ackbatch decides when the acks that wait in the actors of a process are
// saved. It counts them, knows the oldest one and limits their memory. It never
// sees how far a device is: the actor of each user saves that itself.
package ackbatch

import (
	"container/list"
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
)

// ErrFull means that there is no memory for another ack now.
var ErrFull = errors.New("too many acks wait")

// Config has the limits of a process.
type Config struct {
	Acks   int           // so many new acks make a batch due
	Delay  time.Duration // and so does this age of its first one
	Bytes  int64         // memory for all acks that wait or are being saved
	Writes int           // users whose acks are saved at the same time
}

// Why a batch became due.
const (
	byCount    = "count"
	byTime     = "time"
	byPressure = "pressure"
)

const (
	noBatch = time.Hour // Run is woken when there is something to wait for

	// Waits after failures of one user. A place is needed too, so they do not all
	// come back at the same time.
	firstWait   = 200 * time.Millisecond
	longestWait = 5 * time.Second
)

// Scheduler serves the actors of all shards of a process. The open batch has the
// acks that are not due yet. When it has enough of them, or its first one is old
// enough, all its users are due, and the next ack begins another batch.
type Scheduler struct {
	config Config
	marks  marks
	now    func() time.Time
	jitter func(time.Duration) time.Duration
	m      *metrics.Acks
	woken  chan struct{} // cap 1, for Run: a batch has got its first ack, or a write has failed

	throttled atomic.Bool // like level, to be read without the lock

	// mu is held only for moments: nothing waits, calls out or takes another
	// lock while holding it.
	mu       sync.Mutex
	tickets  *list.List // all
	open     *list.List // tickets in the open batch, in the order of their first ack there
	acks     int        // in the open batch
	due      *list.List // tickets that wait for a place, in the order of coming
	retrying *list.List // tickets whose last write failed
	saving   int        // places in use
	used     int64
	peak     int64
	level    level
}

// New makes a scheduler. Run must run for as long as there are actors.
func New(c Config, now func() time.Time, m *metrics.Acks) *Scheduler {
	return &Scheduler{config: c, marks: newMarks(c.Bytes), now: now, m: m, woken: make(chan struct{}, 1),
		jitter:  func(d time.Duration) time.Duration { return d/2 + rand.N(d/2+1) },
		tickets: list.New(), open: list.New(), due: list.New(), retrying: list.New()}
}

// Run makes batches due whose time has come. It returns when ctx ends. Actors
// can still save after that: only this timer is gone.
func (s *Scheduler) Run(ctx context.Context) error {
	timer := time.NewTimer(noBatch)
	defer timer.Stop()
	for {
		timer.Reset(s.untilDue())
		select {
		case <-ctx.Done():
			return nil
		case <-s.woken:
		case <-timer.C:
			if !s.expire() {
				// Its batch was full earlier, or the oldest acks were saved with
				// something else. The present batch has its own time.
				s.m.Stale.WithLabelValues("timer").Inc()
			}
		}
	}
}

// untilDue returns when Run must look again: at the end of the open batch, or after
// a part of the shortest wait of those that failed.
func (s *Scheduler) untilDue() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := noBatch
	if s.acks > 0 {
		next = s.left()
	}
	if s.retrying.Len() > 0 {
		next = min(next, firstWait/4)
	}
	return next
}

func (s *Scheduler) wake() {
	select {
	case s.woken <- struct{}{}:
	default: // Run looks anyway
	}
}

func (s *Scheduler) left() time.Duration {
	first := s.open.Front().Value.(*Ticket).first
	return first.Add(s.config.Delay).Sub(s.now())
}

// expire makes the open batch due if its first ack is old enough, and tries those
// that failed again if their time has come. It reports whether there was anything.
func (s *Scheduler) expire() (some bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	some = s.retrying.Len() > 0
	for e := s.retrying.Front(); e != nil; {
		t := e.Value.(*Ticket)
		e = e.Next()
		if !now.Before(t.again) {
			s.retrying.Remove(t.inQueue)
			s.enqueue(t, now)
		}
	}
	if s.acks > 0 && s.left() <= 0 {
		s.m.TimerLate.Observe(-s.left().Seconds())
		s.detach(byTime)
		some = true
	}
	s.dispatch()
	return some
}

// Add counts one new ack and reserves memory for it. t is the ticket of the
// actor, or nil if nothing of it waits; then it gets one. newDevice says that no
// ack of its device waits yet. After ErrFull nothing was counted or kept.
func (s *Scheduler) Add(t *Ticket, newDevice bool) (*Ticket, error) {
	bytes := need(t == nil, newDevice)
	s.mu.Lock()
	defer s.mu.Unlock()
	would := s.used + bytes
	if would > s.config.Bytes {
		return t, ErrFull // it is throttled already: no ack is large enough to jump over that mark
	}
	s.press(would)
	s.used, s.peak = would, max(s.peak, would)
	now := s.now()
	if t == nil {
		t = &Ticket{s: s, calls: make(chan time.Time, 1)}
		t.inAll = s.tickets.PushBack(t)
	}
	t.bytes += bytes
	if t.oldest.IsZero() {
		t.oldest = now
	}
	if t.waiting == 0 {
		t.first = now
		t.inOpen = s.open.PushBack(t)
	}
	t.waiting++
	if s.acks++; s.acks == 1 {
		s.wake()
	}
	if s.acks >= s.config.Acks {
		s.detach(byCount)
	}
	s.dispatch()
	return t, nil
}

// detach ends the open batch: all its users are due.
func (s *Scheduler) detach(why string) {
	s.m.Batches.WithLabelValues(why).Inc()
	s.m.BatchAcks.Observe(float64(s.acks))
	s.m.BatchUsers.Observe(float64(s.open.Len()))
	now, waited := s.now(), s.m.StageSeconds.WithLabelValues(metrics.StageOpen)
	for s.open.Len() > 0 {
		t := s.open.Front().Value.(*Ticket)
		waited.Observe(now.Sub(t.first).Seconds())
		s.take(t)
		if t.state == pending {
			s.enqueue(t, now)
		}
	}
}

// take moves the acks of a ticket out of the open batch.
func (s *Scheduler) take(t *Ticket) {
	if t.inOpen == nil {
		return
	}
	s.open.Remove(t.inOpen)
	s.acks -= t.waiting
	t.taken, t.waiting, t.inOpen = t.taken+t.waiting, 0, nil
}

func (s *Scheduler) enqueue(t *Ticket, now time.Time) {
	t.state, t.since, t.inQueue = due, now, s.due.PushBack(t)
}

// dispatch gives the free places to those who have waited longest. Under
// pressure it does not wait until the open batch is due.
func (s *Scheduler) dispatch() {
	for s.saving < s.config.Writes {
		if s.due.Len() == 0 && s.level > calm && s.acks > 0 {
			s.detach(byPressure)
		}
		if s.due.Len() == 0 {
			return
		}
		t := s.due.Remove(s.due.Front()).(*Ticket)
		now := s.now()
		s.m.StageSeconds.WithLabelValues(metrics.StagePlace).Observe(now.Sub(t.since).Seconds())
		t.state, t.inQueue = saving, nil
		s.saving++
		t.calls <- now // there is room: a ticket has one place at a time
	}
}

// Throttled reports whether new messages must wait, so that acks can be saved.
// It is false for a nil scheduler.
func (s *Scheduler) Throttled() bool { return s != nil && s.throttled.Load() }

// Load returns what waits now.
func (s *Scheduler) Load() metrics.AckLoad {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := metrics.AckLoad{Acks: s.acks, Open: s.open.Len(), Due: s.due.Len(), Saving: s.saving, Retrying: s.retrying.Len(),
		Bytes: s.used, PeakBytes: s.peak, Limit: s.config.Bytes, Level: int(s.level)}
	now := s.now()
	for e := s.tickets.Front(); e != nil; e = e.Next() { // not in order; they are a few thousand at most
		t := e.Value.(*Ticket)
		oldest := t.oldest
		if t.flight.on {
			l.Writing++
			if t.flight.acks > 0 {
				oldest = t.flight.oldest
			}
		}
		l.OldestSeconds = max(l.OldestSeconds, now.Sub(oldest).Seconds())
	}
	return l
}
