package worker

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/host"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

const (
	probeEvery = 5 * time.Second
	probeBytes = 128
	joinedFor  = 10 * time.Second // a new user writes only after this time
	lookEvery  = 50 * time.Millisecond
	leaveAfter = 5 * time.Second // when there should be fewer users
	dials      = 400             // connections that are opened at the same time
	closing    = 500             // and closed at the end
)

// play is one run of the worker's users.
type play struct {
	setup  Setup
	start  time.Time
	cpu    *host.CPU
	world  *phone.World
	track  *track
	users  []fleet.User // the own ones, in order
	comers int          // how many of them come online in the run
	phones []*phone.Phone
	index  map[fleet.User]int
	rota   fleet.Rota
	guests []int // places in users of those who come online in turns
	extras *extras
	people *people // nil, if the run does not imitate a day
	calls  caller

	stop   context.CancelFunc
	work   sync.WaitGroup
	leave  sync.WaitGroup // phones that are closing
	opened atomic.Int64   // how many of users are meant to be online
	most   atomic.Int64   // the highest value of opened
	halt   atomic.Pointer[string]

	settled  chan struct{} // closed when populate has ended
	done, of atomic.Int64  // phones that have caught up

	lastTick int64 // of the pair; only events uses it
	once     sync.Once
	summary  evidence.Summary
	ended    error
	look     lookup // of next

	visiting map[int]bool // which of guests have an open app; only populate uses it
}

// caller holds the calls of the users of a worker.
type caller interface {
	Frame(p *phone.Phone, f app.Frame)
	Close()
}

type noCalls struct{}

func (noCalls) Frame(*phone.Phone, app.Frame) {}
func (noCalls) Close()                        {}

// newPlay needs mu.
func (w *Worker) newPlay(start time.Time) (*play, error) {
	s := w.setup
	log, err := evidence.NewWriter(filepath.Join(w.data, fmt.Sprintf("run-%d", s.Run), "evidence"), s.Run, s.Worker)
	if err != nil {
		return nil, err
	}
	p := &play{setup: s, start: start, cpu: &w.cpu, track: newTrack(), users: owned(s.Shape, s.Worker), index: map[fleet.User]int{}, calls: noCalls{}, settled: make(chan struct{}), lastTick: -1, rota: s.Shape.Rota(), visiting: map[int]bool{}}
	p.world = &phone.World{Backend: w.backend, Shape: s.Shape, Run: s.Run, Start: start, Stats: stats.NewRecorder(start), Log: log, Dials: make(chan struct{}, dials)}
	p.world.Know(w.users, w.groups)
	for i, u := range p.users {
		p.phones = append(p.phones, phone.New(p.world, w.sessions[i]))
		p.index[u] = i
		if !s.Shape.Offline(u) {
			p.comers++
		} else if s.Shape.Turn > 0 {
			p.guests = append(p.guests, i)
		}
	}
	p.extras = newExtras(p)
	if s.Worker >= s.Shape.Chats {
		if p.calls, err = newCalls(p); err != nil {
			_, _ = log.Close()
			return nil, err
		}
		p.world.OnCall = p.calls.Frame
	}
	ctx, stop := context.WithCancel(context.Background())
	p.stop = stop
	if s.Talk == nil {
		p.work.Go(func() {
			p.track.events(ctx, func(n uint64, due time.Time, at *part) { p.event(ctx, n, p.message(n, due, at), due, at) })
		})
	} else {
		p.people = newPeople(p)
		p.world.Daily, p.world.OnMessage = true, p.people.arrived
		p.work.Go(func() {
			p.moments(ctx, func(n uint64, due time.Time, at *part, pair int64) {
				m := probe(max(pair, 0))
				if pair < 0 {
					m = p.planned(n, due, at)
				}
				p.event(ctx, n, m, due, at)
			})
		})
		p.work.Go(func() { p.people.run(ctx) })
	}
	p.work.Go(func() {
		defer close(p.settled)
		p.populate(ctx)
	})
	p.work.Go(func() { p.extras.run(ctx) })
	p.work.Go(func() { p.measure(ctx) })
	p.work.Go(func() { w.watch(ctx, p) })
	return p, nil
}

// watch stops the traffic if the controller is gone.
func (w *Worker) watch(ctx context.Context, p *play) {
	every := time.NewTicker(time.Second)
	defer every.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
		switch quiet := w.quiet(); {
		case quiet > w.endAfter:
			if w.Finish() == nil {
				w.log.Error("the controller is gone, so the run ends", "silent_s", int(quiet.Seconds()))
				return
			}
		case quiet > w.haltAfter:
			if p.halted() == "" {
				w.log.Warn("nothing is heard from the controller, so no more messages are written")
				p.hold("the controller was gone")
			}
		}
	}
}

func (p *play) hold(why string) { p.halt.CompareAndSwap(nil, &why) }

func (p *play) halted() string {
	if why := p.halt.Load(); why != nil {
		return *why
	}
	return ""
}

func (p *play) mine(u fleet.User) *phone.Phone {
	if i, ok := p.index[u]; ok {
		return p.phones[i]
	}
	return nil
}

// event writes one message of the plan, if its sender belongs to this worker.
func (p *play) event(ctx context.Context, n uint64, m fleet.Message, due time.Time, at *part) {
	p.world.SetStage(at.Index)
	from := p.mine(m.From)
	if from == nil {
		return
	}
	stats := p.world.Stats
	if p.halted() != "" || p.people != nil && time.Since(due) > tooLate {
		stats.Count(due, "skipped", 1)
		return
	}
	copies, away := p.rota.Copies(m, due.Sub(p.start), p.track.Level(due).Crowd())
	stats.Count(due, phone.CopiesDue, int64(copies))
	stats.Count(due, phone.AwayDue, int64(away))
	if p.people != nil {
		p.people.write(ctx, n, from, m, due)
		return
	}
	from.Write(m, p.extras.content(from, m), due)
	p.extras.written(ctx, from, m)
}

// probe is a message of the first two users.
func probe(k int64) fleet.Message {
	return fleet.Message{From: fleet.User(k % 2), To: fleet.User(1 - k%2), Group: -1, Bytes: probeBytes}
}

// message is number n of the plan. It is the same in every worker, so exactly one
// of them finds the sender among its users.
func (p *play) message(n uint64, due time.Time, at *part) fleet.Message {
	if tick := p.tick(due); tick > p.lastTick {
		p.lastTick = tick
		return probe(tick)
	}
	return p.planned(n, due, at)
}

// planned is message for those that do not belong to the clock of the first two
// users. It changes nothing.
func (p *play) planned(n uint64, due time.Time, at *part) fleet.Message {
	// Users above the crowd are only connected: nobody writes to them.
	level := p.track.Level(due)
	users := p.rota.Present(min(level.Crowd(), p.track.Level(due.Add(-joinedFor)).Crowd()))
	skew := fleet.NoSkew
	if at.Stage.Drill == plan.Skew {
		skew = fleet.SkewAt(float64(due.Sub(at.Start)) / float64(at.Stage.Length()))
	}
	m, ok := p.setup.Shape.Next(n, users, min(level.Senders, users), level.Sends, skew)
	if !ok {
		return probe(int64(n % 2))
	}
	if m.Group < 0 {
		m.To = p.rota.Away(m.To, due.Sub(p.start))
	}
	return m
}

// populate opens and closes apps so that as many are online as the plan wants.
func (p *play) populate(ctx context.Context) {
	every := time.NewTicker(lookEvery)
	defer every.Stop()
	drilled := -1
	for {
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
		if p.track.ended() {
			return // those who are online stay until the end
		}
		at := time.Now()
		level, before := p.track.Level(at), p.track.Level(at.Add(-leaveAfter))
		want := p.residents(level)
		keep := max(want, p.residents(before))
		n := int(p.opened.Load())
		for ; n < p.comers && int(p.users[n]) < want; n++ {
			ph := p.phones[n]
			p.leave.Go(func() { ph.Open(ctx) }) // waits if it is still closing
		}
		for ; n > 0 && int(p.users[n-1]) >= keep; n-- {
			ph := p.phones[n-1]
			p.leave.Go(ph.Close)
		}
		p.opened.Store(int64(n))
		p.most.Store(max(p.most.Load(), int64(n)))
		p.receive(ctx, at, level.Crowd())

		if drill, part := p.track.drill(at); drill == plan.Reconnect && drilled != part.Index && at.Sub(part.Start) > min(part.Stage.Length()/4, time.Minute) {
			drilled = part.Index
			p.cut(max(level.Crowd()/5, 1))
		}
	}
}

// residents is how many of the users who are not away have an open app. Together
// with the guests they are as many as the plan wants, and never more.
func (p *play) residents(l plan.Level) int { return l.Users - p.rota.Guests(l.Crowd()) }

// receive lets those who are away come online for their turn, and leave.
func (p *play) receive(ctx context.Context, at time.Time, crowd int) {
	since := at.Sub(p.start)
	for _, i := range p.guests {
		here := p.rota.Here(p.users[i], since, crowd)
		if here == p.visiting[i] {
			continue
		}
		ph := p.phones[i]
		if here {
			p.visiting[i] = true
			p.world.Stats.Count(at, "visits", 1)
			p.leave.Go(func() { ph.Open(ctx) })
		} else {
			delete(p.visiting, i)
			p.leave.Go(ph.Close)
		}
	}
}

// active is how many of the own users take part in more than being connected: the
// first ones.
func (p *play) active() int {
	n := int(p.opened.Load())
	l := p.track.Level(time.Now())
	if l.Active == 0 {
		return n
	}
	crowd := p.rota.Present(l.Crowd())
	return sort.Search(n, func(i int) bool { return int(p.users[i]) >= crowd })
}

// cut takes the network away from a fifth of the users at the same moment. They
// come back after the random wait of one to five seconds.
func (p *play) cut(count int) {
	first := p.setup.Shape.Callers()
	for i, u := range p.users[:p.opened.Load()] {
		if int(u) >= first && int(u) < first+count {
			p.phones[i].Cut()
			p.world.Stats.Count(time.Now(), "cut", 1)
		}
	}
}

// measure closes the windows of the numbers.
func (p *play) measure(ctx context.Context) {
	every := time.NewTicker(time.Second)
	defer every.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case at := <-every.C:
			p.world.Stats.Tick(at, p.gauges)
		}
	}
}

func (p *play) gauges() map[string]int64 {
	online, unsent := p.count()
	memory, _ := host.Memory()
	senders := 0
	for _, ph := range p.phones {
		if ph.Wrote(time.Minute) {
			senders++
		}
	}
	return map[string]int64{
		"online": int64(online), phone.Resting: int64(p.away(time.Now())), "unsent": int64(unsent), "senders": int64(senders), "goroutines": int64(runtime.NumGoroutine()), "memory": memory,
		"cpu_permille": int64(p.cpu.Used() * 1000), "workers": 1,
	}
}

// away is how many are not online at a time because the tool itself wants it.
func (p *play) away(at time.Time) int {
	n := p.world.Resting()
	if p.setup.Worker == 0 { // the turns are the same for all workers, so one counts
		n += p.rota.Vacant(at.Sub(p.start), p.track.Level(at).Crowd())
	}
	return n
}

// count says how many are online, and how many messages have no answer.
func (p *play) count() (online, unsent int) {
	for _, ph := range p.phones {
		if ph.Online() {
			online++
		}
		unsent += ph.Unsent()
	}
	return online, unsent
}

func (p *play) until(ctx context.Context, longest time.Duration, done func() bool) bool {
	end := time.Now().Add(longest)
	for !done() {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(100 * time.Millisecond):
		}
		if time.Now().After(end) {
			return done()
		}
	}
	return true
}

// drain waits until everything that was written has an answer. Who was closed
// with unsent messages comes back for that. It must not wait until everybody
// catches up: those who are ready by then would never get these messages.
func (p *play) drain(ctx context.Context, longest time.Duration) error {
	p.calls.Close()
	if p.people != nil {
		p.people.close()
	}
	<-p.settled
	p.leave.Wait()
	for _, ph := range p.phones {
		if ph.Unsent() > 0 {
			ph.Open(context.WithoutCancel(ctx)) // until finish closes it
		}
	}
	p.until(ctx, longest, func() bool {
		_, unsent := p.count()
		return unsent == 0
	})
	return ctx.Err()
}
