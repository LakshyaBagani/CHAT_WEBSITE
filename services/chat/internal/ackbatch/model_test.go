package ackbatch

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
)

// D07 for the scheduler alone: random steps, compared with a model that is so
// simple that it can be read.

type step struct {
	Do   string
	User int
	N    int // 0: the ack is of another device; 2: during a write; or milliseconds that pass
}

const modelUsers = 12

var modelConfig = Config{Acks: 8, Delay: 200 * time.Millisecond, Bytes: 48 << 10, Writes: 2}

func randomSteps(seed uint64) []step {
	rnd := rand.New(rand.NewPCG(seed, 7))
	steps := make([]step, 400)
	for i := range steps {
		s := step{User: rnd.IntN(modelUsers)}
		switch n := rnd.IntN(100); {
		case n < 40:
			s.Do, s.N = "ack", rnd.IntN(3)
		case n < 55:
			s.Do, s.N = "pass", rnd.IntN(120)
		case n < 75:
			s.Do = "save" // of a user who was called
			if rnd.IntN(2) == 0 {
				s.Do = "done"
			}
		case n < 82:
			s.Do = "fail"
		case n < 87:
			s.Do = "again"
		case n < 95:
			s.Do = "other write"
			if rnd.IntN(2) == 0 {
				s.Do = "begin" // with a place or without one
			}
		case n < 98:
			s.Do = "drop"
		default:
			s.Do = "crash"
		}
		steps[i] = s
	}
	return steps
}

type modelUser struct {
	state          state
	waiting, taken int
	first, oldest  time.Duration
	bytes          int64

	wait, again time.Duration // after failures

	writing     bool
	flying      int // acks in the write
	flyingBytes int64
	flyingSince time.Duration
}

// model keeps users in plain lists and counts again whenever it needs a number.
type model struct {
	now               time.Duration
	users             map[int]*modelUser
	open, due, failed []int
	level             level
	batches, settled  int
}

func (m *model) count(st state) (n int) {
	for _, u := range m.users {
		if u.state == st {
			n++
		}
	}
	return n
}

func (m *model) writing() (n int) {
	for _, u := range m.users {
		if u.writing {
			n++
		}
	}
	return n
}

func (m *model) acks() (n int) {
	for _, u := range m.users {
		n += u.waiting
	}
	return n
}

func (m *model) bytes() (n int64) {
	for _, u := range m.users {
		n += u.bytes
	}
	return n
}

func (m *model) batch() {
	m.batches++
	for _, id := range m.open {
		u := m.users[id]
		u.taken, u.waiting = u.taken+u.waiting, 0
		if u.state == pending {
			u.state = due
			m.due = append(m.due, id)
		}
	}
	m.open = nil
}

func (m *model) places() {
	for m.count(saving) < modelConfig.Writes {
		if len(m.due) == 0 && m.level > calm && len(m.open) > 0 {
			m.batch()
		}
		if len(m.due) == 0 {
			return
		}
		m.users[m.due[0]].state = saving // it is called
		m.due = m.due[1:]
	}
}

func (m *model) press() { m.level = newMarks(modelConfig.Bytes).next(m.level, m.bytes()) }

func without(list []int, id int) []int {
	return slices.DeleteFunc(slices.Clone(list), func(x int) bool { return x == id })
}

func (m *model) do(s step) {
	u := m.users[s.User]
	switch s.Do {
	case "ack":
		hold, bytes := false, need(u == nil, u == nil || s.N == 0)
		if m.bytes()+bytes > modelConfig.Bytes {
			return
		}
		if u == nil {
			u = &modelUser{}
			m.users[s.User] = u
			hold = s.N == 2
		}
		if u.taken+u.waiting == 0 {
			u.oldest = m.now
		}
		u.bytes += bytes
		m.press()
		if u.waiting++; u.waiting == 1 {
			u.first = m.now
			m.open = append(m.open, s.User)
		}
		if m.acks() == modelConfig.Acks {
			m.batch()
		}
		if hold {
			m.places()
			m.due = without(m.due, s.User)
			u.state, u.writing = riding, true
		}
	case "pass":
		m.now += time.Duration(s.N) * time.Millisecond
		for _, id := range slices.Clone(m.failed) {
			if u := m.users[id]; u.again <= m.now {
				u.state, m.failed = due, without(m.failed, id)
				m.due = append(m.due, id)
			}
		}
		if len(m.open) > 0 && m.now-m.users[m.open[0]].first >= modelConfig.Delay {
			m.batch()
		}
	case "save":
		if u != nil && u.state == saving && !u.writing {
			m.begin(s.User)
			m.done(s.User)
		}
	case "begin":
		if u != nil && !u.writing {
			m.begin(s.User)
		}
	case "done":
		if u != nil && u.writing {
			m.done(s.User)
		}
	case "other write":
		if u != nil && !u.writing {
			m.begin(s.User)
			m.done(s.User)
		}
	case "drop":
		if u != nil {
			m.settled += u.flying + u.taken + u.waiting
			m.forget(s.User)
		}
	case "fail":
		if u != nil && (u.state == saving || u.state == riding) {
			if u.flying > 0 {
				u.oldest = u.flyingSince
			}
			u.taken, u.flying, u.flyingBytes, u.writing = u.taken+u.flying, 0, 0, false
			u.wait = min(max(2*u.wait, firstWait), longestWait)
			u.again = m.now + u.wait
			u.state = retrying
			m.failed = append(m.failed, s.User)
		}
	case "again":
		if u != nil && (u.state == pending || u.state == retrying) {
			u.taken, u.waiting, m.open = u.taken+u.waiting, 0, without(m.open, s.User)
			u.state, m.failed = due, without(m.failed, s.User)
			m.due = append(m.due, s.User)
		}
	case "crash":
		*m = model{now: m.now, users: map[int]*modelUser{}}
	}
	m.places()
}

func (m *model) begin(id int) {
	u := m.users[id]
	if u.state != saving {
		u.state = riding
	}
	m.open, m.due, m.failed = without(m.open, id), without(m.due, id), without(m.failed, id)
	u.flying, u.flyingBytes, u.flyingSince = u.taken+u.waiting, u.bytes-userBytes, u.oldest
	u.taken, u.waiting, u.writing = 0, 0, true
}

func (m *model) done(id int) {
	u := m.users[id]
	works := u.state == saving
	m.settled += u.flying
	u.bytes -= u.flyingBytes
	u.flying, u.flyingBytes, u.writing, u.wait = 0, 0, false, 0
	switch {
	case u.taken > 0:
		u.state = due
		m.due = append(m.due, id)
	case u.waiting > 0:
		u.state = pending
	default:
		delete(m.users, id)
	}
	m.press()
	if works && m.level > calm && len(m.failed) > 0 {
		next := m.failed[0]
		m.failed = m.failed[1:]
		m.users[next].state = due
		m.due = append(m.due, next)
	}
}

func (m *model) forget(id int) {
	delete(m.users, id)
	m.open, m.due, m.failed = without(m.open, id), without(m.due, id), without(m.failed, id)
	m.press()
}

// compare runs the steps with the scheduler and with the model.
func compare(t testing.TB, steps []step) error {
	start := time.Now()
	m := &model{users: map[int]*modelUser{}}
	var b *bench
	var tickets map[int]*Ticket
	restart := func() {
		b, tickets = newBench(t, modelConfig), map[int]*Ticket{}
		b.now = func() time.Time { return start.Add(m.now) }
		b.jitter = func(d time.Duration) time.Duration { return d }
	}
	restart()
	for i, s := range steps {
		m.do(s)
		ticket := tickets[s.User]
		switch s.Do {
		case "ack":
			if got, err := b.Add(ticket, ticket == nil || s.N == 0); err == nil {
				tickets[s.User] = got
				if ticket == nil && s.N == 2 {
					got.Hold()
				}
			}
		case "pass":
			b.expire()
		case "save":
			if calledNow(ticket) {
				ticket.saved()
				delete(tickets, s.User)
			}
		case "begin":
			ticket.Begin()
		case "done":
			if ticket.Done() {
				delete(tickets, s.User)
			}
		case "other write":
			if ticket != nil && !ticket.flight.on {
				ticket.saved()
				delete(tickets, s.User)
			}
		case "drop":
			ticket.End(Dropped)
			delete(tickets, s.User)
		case "fail":
			ticket.Failed()
		case "again":
			ticket.tryNow()
		case "crash":
			restart()
		}
		if err := b.check(); err != nil {
			return fmt.Errorf("step %d, %+v: %w", i, s, err)
		}
		got, want := b.Load(), metrics.AckLoad{Acks: m.acks(), Open: len(m.open), Due: len(m.due), Saving: m.count(saving),
			Retrying: len(m.failed), Writing: m.writing(), Bytes: m.bytes(), Limit: modelConfig.Bytes, Level: int(m.level)}
		if got.PeakBytes < got.Bytes {
			return fmt.Errorf("step %d, %+v: peak %d, in use %d", i, s, got.PeakBytes, got.Bytes)
		}
		var oldest time.Duration
		for _, u := range m.users {
			since := u.oldest
			if u.flying > 0 {
				since = u.flyingSince
			}
			oldest = max(oldest, m.now-since)
		}
		want.PeakBytes, want.OldestSeconds = got.PeakBytes, oldest.Seconds()
		if got != want {
			return fmt.Errorf("step %d, %+v: %+v, want %+v", i, s, got, want)
		}
		for id, u := range m.users {
			if ticket := tickets[id]; ticket == nil || ticket.state != u.state || ticket.waiting != u.waiting || ticket.taken != u.taken || ticket.flight.acks != u.flying || ticket.flight.on != u.writing {
				return fmt.Errorf("step %d, %+v: user %d is %+v, want %+v", i, s, id, ticket, u)
			}
		}
		if len(tickets) != len(m.users) {
			return fmt.Errorf("step %d, %+v: %d tickets, want %d", i, s, len(tickets), len(m.users))
		}
	}
	return nil
}

// shrink leaves out steps for as long as the rest still fails.
func shrink(steps []step, fails func([]step) bool) []step {
	for size := len(steps); size > 0; size /= 2 {
		for from := 0; from+size <= len(steps); {
			if less := slices.Concat(steps[:from], steps[from+size:]); fails(less) {
				steps = less
			} else {
				from += size
			}
		}
	}
	return steps
}

func TestD07RandomSteps(t *testing.T) {
	seeds := uint64(500)
	if testing.Short() {
		seeds = 50
	}
	for seed := range seeds {
		steps := randomSteps(seed)
		if err := compare(t, steps); err != nil {
			steps = shrink(steps, func(s []step) bool { return compare(t, s) != nil })
			t.Fatalf("seed %d: %v\nthe shortest steps that fail, for TestD07KnownSteps: %v\n%#v", seed, err, compare(t, steps), steps)
		}
	}
}

// Steps that have failed once, or that are easy to get wrong.
func TestD07KnownSteps(t *testing.T) {
	for name, steps := range map[string][]step{
		"acks during a retry belong to the next batch": {
			{"ack", 0, 1}, {"pass", 0, 200}, {"fail", 0, 0}, {"ack", 0, 1}, {"pass", 0, 200}, {"again", 0, 0}, {"save", 0, 0},
		},
		"another write takes a place away": {
			{"ack", 0, 1}, {"ack", 1, 1}, {"ack", 2, 1}, {"pass", 0, 200}, {"other write", 0, 0}, {"save", 2, 0}, {"fail", 1, 0}, {"other write", 1, 0},
		},
		"the oldest is gone, and the batch is not due yet": {
			{"ack", 0, 1}, {"pass", 0, 100}, {"ack", 1, 1}, {"drop", 0, 0}, {"pass", 0, 100}, {"pass", 0, 99}, {"pass", 0, 1},
		},
		"acks that come during a write are not lost with it": {
			{"ack", 0, 1}, {"pass", 0, 200}, {"begin", 0, 0}, {"ack", 0, 1}, {"pass", 0, 200}, {"done", 0, 0}, {"begin", 0, 0}, {"fail", 0, 0}, {"again", 0, 0}, {"save", 0, 0},
		},
		"a write for something else begins while the user waits for a place": {
			{"ack", 0, 1}, {"ack", 1, 1}, {"ack", 2, 1}, {"pass", 0, 200}, {"begin", 2, 0}, {"ack", 2, 0}, {"done", 2, 0}, {"drop", 2, 0},
		},
		"a crash forgets everything": {
			{"ack", 0, 1}, {"ack", 1, 1}, {"pass", 0, 200}, {"crash", 0, 0}, {"ack", 0, 1}, {"pass", 0, 199}, {"pass", 0, 1},
		},
	} {
		if err := compare(t, steps); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestShrink(t *testing.T) {
	fails := func(steps []step) bool { // a failure that needs two steps in this order
		ack := slices.IndexFunc(steps, func(s step) bool { return s.Do == "ack" && s.User == 3 })
		return ack >= 0 && slices.ContainsFunc(steps[ack:], func(s step) bool { return s.Do == "fail" && s.User == 3 })
	}
	steps := randomSteps(1)
	if !fails(steps) {
		t.Fatal("the steps do not fail")
	}
	if got := shrink(steps, fails); len(got) != 2 || got[0].Do != "ack" || got[1].Do != "fail" {
		t.Errorf("%v", got)
	}
}

// Actors in their own goroutines, with the real timer. Every ack has exactly one
// outcome, and nothing is left.
func TestManyActorsAtOnce(t *testing.T) {
	const actors, each = 64, 200
	b := newBench(t, Config{Acks: 16, Delay: 2 * time.Millisecond, Bytes: 40 * oneAck, Writes: 4})
	ctx, stop := context.WithCancel(t.Context())
	var timer, wg sync.WaitGroup
	timer.Go(func() { _ = b.Run(ctx) })
	var mu sync.Mutex
	accepted, refused := 0, 0
	for i := range actors {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(i), 11))
			var ticket *Ticket
			in, out := 0, 0
			for in+out < each {
				got, err := b.Add(ticket, ticket == nil || rnd.IntN(2) == 0)
				if err != nil {
					out++
				} else {
					ticket = got
					in++
				}
				switch rnd.IntN(8) {
				case 0:
					ticket.saved() // with another write
					ticket = nil
				case 1, 2, 3, 4:
					select {
					case <-ticket.Called():
						if rnd.IntN(4) == 0 {
							ticket.Failed()
							ticket.tryNow()
							continue
						}
						ticket.saved()
						ticket = nil
					case <-time.After(time.Millisecond):
					}
				}
			}
			if ticket != nil && rnd.IntN(2) == 0 {
				ticket.tryNow()
				<-ticket.Called()
				ticket.saved()
				ticket = nil
			}
			ticket.End(Left)
			mu.Lock()
			defer mu.Unlock()
			accepted, refused = accepted+in, refused+out
		})
	}
	wg.Wait()
	stop()
	timer.Wait()
	b.verify()
	v := b.read()
	if l := b.Load(); l.Bytes != 0 || l.Acks != 0 || l.Saving != 0 || l.PeakBytes > l.Limit {
		t.Errorf("at the end %+v", l)
	}
	if v.Sum("chat_ack_settled_total") != float64(accepted) || accepted == 0 {
		t.Errorf("%v of %d accepted acks have an outcome, %d were refused", v.Sum("chat_ack_settled_total"), accepted, refused)
	}
}
