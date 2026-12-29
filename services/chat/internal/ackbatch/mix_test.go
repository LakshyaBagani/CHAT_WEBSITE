package ackbatch

import (
	"container/heap"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

// The planned traffic: 250,000 people, 90% online, and messages of which 80% go to
// one other person, 18% to 10 and 2% to 100. One of three people also has a
// website. This test has only the acks for messages: how many of them does one
// saved number stand for? Nothing here is real but the scheduler.

const (
	mixPeople  = 250_000
	mixOnline  = .9
	mixWebsite = 1. / 3
	mixWrite   = 5 * time.Millisecond // of one user, assumed
	mixLength  = 10 * time.Second
)

// ways to decide when the acks of a user are saved.
const (
	atOnce    = "each ack at once"
	ownTimer  = "a timer of 200 ms for each user"
	scheduler = "the shared batcher"
)

type mixEvent struct {
	at     time.Duration
	user   int
	device int
	do     string // "ack", "due" (own timer), "saved" or "look"
}

type mixEvents []mixEvent

func (e mixEvents) Len() int           { return len(e) }
func (e mixEvents) Less(i, j int) bool { return e[i].at < e[j].at }
func (e mixEvents) Swap(i, j int)      { e[i], e[j] = e[j], e[i] }
func (e *mixEvents) Push(x any)        { *e = append(*e, x.(mixEvent)) }
func (e *mixEvents) Pop() any {
	last := len(*e) - 1
	x := (*e)[last]
	*e = (*e)[:last]
	return x
}

type mixUser struct {
	ticket  *Ticket
	new     map[int]bool // devices with an ack that is in no write
	writing bool
	due     bool // its own timer is over
	timed   bool // its own timer runs
}

type mixResult struct{ acks, numbers, writes, full, batches int }

// mixAcks makes the acks of one process that has a share of the people.
func mixAcks(rate, share float64) *mixEvents {
	rnd := rand.New(rand.NewPCG(uint64(rate), 3))
	users := int(mixPeople * share)
	events := &mixEvents{}
	for at := time.Duration(0); at < mixLength; {
		at += time.Duration(-math.Log(1-rnd.Float64()) / rate * float64(time.Second))
		to := 1
		switch kind := rnd.Float64(); {
		case kind < .02:
			to = 100
		case kind < .2:
			to = 10
		}
		for range to {
			if rnd.Float64() >= share*mixOnline {
				continue // somebody else's, or offline
			}
			user := rnd.IntN(users)
			devices := 1
			if float64(user%300) < 300*mixWebsite {
				devices = 2
			}
			for d := range devices {
				*events = append(*events, mixEvent{at + 10*time.Millisecond + time.Duration(rnd.Int64N(int64(50*time.Millisecond))), user, d, "ack"})
			}
		}
	}
	heap.Init(events)
	return events
}

func playMix(t *testing.T, way string, events *mixEvents) (r mixResult) {
	b := newBench(t, production)
	start := time.Now()
	var now time.Duration
	b.now = func() time.Time { return start.Add(now) }
	users := map[int]*mixUser{}
	active := map[int]*mixUser{} // with a ticket
	write := func(id int, u *mixUser) {
		u.ticket.Begin()
		r.writes++
		r.numbers += len(u.new)
		u.new, u.writing, u.due = map[int]bool{}, true, false
		heap.Push(events, mixEvent{at: now + mixWrite, user: id, do: "saved"})
	}
	looked := time.Duration(-1)
	for events.Len() > 0 {
		e := heap.Pop(events).(mixEvent)
		now = e.at
		u := users[e.user]
		if u == nil {
			u = &mixUser{new: map[int]bool{}}
			users[e.user] = u
		}
		switch e.do {
		case "ack":
			r.acks++
			if way == scheduler {
				isNew := u.ticket == nil
				u.ticket = b.add(u.ticket, !u.new[e.device])
				if isNew && u.writing {
					u.ticket.Hold()
				}
				active[e.user] = u
			} else if !u.timed {
				u.timed = true
				wait := time.Duration(0)
				if way == ownTimer {
					wait = production.Delay
				}
				heap.Push(events, mixEvent{at: now + wait, user: e.user, do: "due"})
			}
			u.new[e.device] = true
		case "due":
			u.timed, u.due = false, true
		case "saved":
			u.writing = false
			if u.ticket.Done() {
				u.ticket = nil
				delete(active, e.user)
			}
		case "look":
			b.expire()
		}
		if way != scheduler {
			if u.due && !u.writing {
				write(e.user, u)
			}
			continue
		}
		if at := now + b.untilDue(); at-now < noBatch && at != looked {
			looked = at
			heap.Push(events, mixEvent{at: at, do: "look"})
		}
		for id, u := range active {
			if calledNow(u.ticket) {
				write(id, u)
			}
		}
	}
	if b.verify(); b.Load().Bytes != 0 {
		t.Errorf("left: %+v", b.Load())
	}
	v := b.read()
	r.full, r.batches = int(v["chat_ack_batches_total count"]), int(v.Sum("chat_ack_batches_total"))
	return r
}

func TestAcksOfThePlannedMix(t *testing.T) {
	const share = .25 // one of 4 Chat servers
	rates := []float64{1000, 4000, 10_000}
	if testing.Short() {
		rates = rates[:1]
	}
	for _, rate := range rates {
		for _, way := range []string{atOnce, ownTimer, scheduler} {
			t.Run(fmt.Sprintf("%.0f messages a second/%s", rate, way), func(t *testing.T) {
				t.Parallel()
				r := playMix(t, way, mixAcks(rate, share))
				t.Logf("RESULT | %.0f messages a second | %s | acks=%d numbers=%d writes=%d | acks for each number=%.4f, for each write=%.4f | batches=%d, full before the time=%d",
					rate, way, r.acks, r.numbers, r.writes, float64(r.acks)/float64(r.numbers), float64(r.acks)/float64(r.writes), r.batches, r.full)
				if r.numbers > r.acks || r.writes > r.numbers || r.writes == 0 {
					t.Errorf("impossible: %+v", r)
				}
			})
		}
	}
}
