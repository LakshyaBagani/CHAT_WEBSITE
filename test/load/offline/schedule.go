package offline

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

// What the brief of the P0 plan asks for. It is written down here a second time, so that
// a change of the plan is noticed.
var (
	steps = []float64{2_000, 4_000, 6_000, 8_000, 9_000, 9_500, 10_100, 10_100} // messages a second; the last one for the hour
	crowd = []int{2, 1_000, 10_000, 50_000, 100_000, 150_000}                   // and then all
)

const (
	mostUsers = 201_000
	mostRate  = 10_100.0
	direct    = 0.80 // the mix of the messages, and how many people get one of them
	small     = 0.18
	large     = 0.02
	inSmall   = 10
	inLarge   = 100
)

func (c Checker) plan(b *book, t plan.Timeline, part float64) {
	f := plan.FleetOf(c.Profile)
	if plan.Agreed(c.Profile) {
		b.add("at most 300 vCPUs", f.VCPUs > 0 && f.VCPUs <= 300 && plan.MostVCPUs == 300, "%d vCPUs on %d machines", f.VCPUs, f.Machines)
		b.add("as many workers as the fleet has", f.Workers == c.Workers, "%d of %d", c.Workers, f.Workers)
	}
	var users []int
	var rates []float64
	ungated, loose, most := "", "", plan.Level{}
	for _, s := range t {
		most.Users, most.Sends = max(most.Users, s.Level.Users), max(most.Sends, s.Level.Sends)
		switch s.Phase {
		case plan.Rising:
			if s.Hold == 0 {
				continue
			}
			users = append(users, s.Level.Users)
			if _, ok := control.EachOf(c.Profile, s); !ok && s.Level.Users > 2 {
				loose += " " + s.Name
			}
		case plan.Reference, plan.Throughput, plan.Confirmed:
			if s.Hold == 0 {
				continue
			}
			rates = append(rates, s.Level.Sends/part)
			if each, ok := control.EachOf(c.Profile, s); !ok || each.Users == 0 {
				ungated += " " + s.Name
			}
		}
	}
	if part == 1 {
		b.add("users come in the agreed steps", slices.Equal(users, crowd), "%v, and then %d", users, most.Users)
		b.add("every full minute of these steps is looked at", loose == "", "without:%s", either(loose, " none"))
	}
	b.add("messages grow in the agreed steps", slices.EqualFunc(rates, steps, near), "%.6g", rates)
	b.add("nothing is above the goal", float64(most.Users) <= math.Ceil(mostUsers*part) && most.Sends <= mostRate*part+1e-9, "at most %d users and %.6g messages/s", most.Users, most.Sends)
	b.add("every hold has all gates", ungated == "", "without:%s", either(ungated, " none"))
	needed, last := plan.GoalMinutes, hour(t)
	if part < 1 {
		needed = 5
	}
	b.add("the last hold has enough full minutes", control.FullMinutes(last) >= needed, "%d, and %d are needed", control.FullMinutes(last), needed)
	c.afterFailure(b, t, part)
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6*math.Max(b, 1) }

func either(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// hour is the hold at the rate of the goal.
func hour(t plan.Timeline) plan.Stage {
	i := slices.IndexFunc(t, func(s plan.Stage) bool { return s.Phase == plan.Confirmed })
	if i < 0 {
		return plan.Stage{}
	}
	return t[i]
}

// afterFailure plays the search against an invented backend that takes 7,200 messages a
// second: after 8,000 it must go back, and then up in steps of 500.
func (c Checker) afterFailure(b *book, t plan.Timeline, part float64) {
	m := search.Model{Sends: 7_200 * part, Waits: true, Notice: 130 * time.Second, Extra: 2 * time.Hour}
	var tried []float64
	failed := false
	for _, r := range m.Try(t).Ran {
		// What a step wanted: one that fails on its way up never gets there.
		rate := r.Stage.Level.Sends / part
		failed = failed || near(rate, 8_000)
		if p := r.Stage.Phase; failed && (p == plan.Throughput || p == plan.Confirmed) && (len(tried) == 0 || !near(tried[len(tried)-1], rate)) {
			tried = append(tried, rate)
		}
	}
	has := func(want float64) bool {
		return slices.ContainsFunc(tried, func(x float64) bool { return near(x, want) })
	}
	b.add("after a failure it goes back and then up by 500", has(6_000) && has(6_500) && has(7_000) && has(7_500) && !has(8_500) && !has(9_000), "a backend that takes 7,200/s: %.6g", tried)
}

// ledger looks at each planned message.
type ledger struct {
	shape  fleet.Shape
	stages []planned

	next     uint64
	last     time.Duration
	seconds  []int32
	workers  []int64
	written  []uint32 // by each account
	kinds    map[string]int64
	away     int64
	copies   int64
	hold     int // the stage in which the mix is counted
	sizes    map[string]int
	sum      uint64
	problems map[string]string // the first of each kind
}

// planned is a stage with what was planned before it.
type planned struct {
	plan.Stage

	before plan.Level
	from   time.Duration
	count  int64
}

func (l *ledger) wrong(kind, format string, args ...any) {
	if l.problems[kind] == "" {
		l.problems[kind] = fmt.Sprintf(format, args...)
	}
}

const (
	inOrder  = "every number comes once, and in order"
	ownID    = "every message has an id of its own"
	whoWrite = "only people who are online write, and not to themselves"
)

func (l *ledger) take(m worker.Planned) {
	if m.Number != l.next || m.Due < l.last {
		l.wrong(inOrder, "message %d at %v came when %d was next, after %v", m.Number, m.Due, l.next, l.last)
	}
	l.next, l.last = m.Number+1, m.Due
	if s := int(m.Due / time.Second); s >= 0 && s < len(l.seconds) {
		l.seconds[s]++
	}
	l.stages[m.Stage].count++
	if l.shape.Offline(m.From) || m.From < 0 || m.Group < 0 && (m.To == m.From || m.To < 0 || int(m.To) >= l.shape.Accounts()) {
		l.wrong(whoWrite, "message %d goes from %d to %d", m.Number, m.From, m.To)
		return
	}
	l.workers[l.shape.Owner(m.From)]++
	l.written[m.From]++
	// A number of its own for each message of a person: if the id gives it back, no two
	// ids are the same.
	id := fleet.ID{Run: 1, From: m.From, Seq: l.written[m.From], At: time.UnixMilli(m.Due.Milliseconds())}
	if back, ok := fleet.ParseID(id.String()); !ok || back != id {
		l.wrong(ownID, "%+v became %+v", id, back)
	}
	l.add(m)
	if m.Stage != l.hold {
		return
	}
	kind := ""
	if m.Group >= 0 {
		kind, _ = l.shape.Find(m.Group)
	} else if l.shape.Offline(m.To) {
		l.away++
	}
	l.kinds[kind]++
	l.copies += int64(l.size(kind, m.Message))
}

func (l *ledger) size(kind string, m fleet.Message) int {
	n, ok := l.sizes[kind]
	if !ok {
		n = len(l.shape.Recipients(m))
		l.sizes[kind] = n
	}
	return n
}

// add mixes a message into the sum of all.
func (l *ledger) add(m worker.Planned) { l.sum = fold(l.sum, m) }

func fold(sum uint64, m worker.Planned) uint64 {
	for _, v := range [...]uint64{m.Number, uint64(m.From), uint64(m.To), uint64(m.Group), uint64(m.Bytes), uint64(m.Due)} {
		sum = (sum ^ v) * 0x100000001b3
		sum ^= sum >> 29
	}
	return sum
}

func (c Checker) schedule(ctx context.Context, b *book, t plan.Timeline, shape fleet.Shape) error {
	l := &ledger{
		shape: shape, seconds: make([]int32, int(t.Length()/time.Second)), workers: make([]int64, shape.Workers()), written: make([]uint32, shape.Accounts()),
		kinds: map[string]int64{}, sizes: map[string]int{}, problems: map[string]string{}, hold: -1,
	}
	before, from := t[0].Level, time.Duration(0)
	for i, s := range t {
		l.stages = append(l.stages, planned{Stage: s, before: before, from: from})
		before, from = s.Level, from+s.Length()
		if s.Phase == plan.Confirmed {
			l.hold = i
		}
	}
	// The first and the last worker go through the plan, each for itself.
	setup := worker.Setup{Run: 1, Shape: shape, Talk: talk.Daily(shape.Seed)}
	other := setup
	other.Worker = shape.Workers() - 1
	sum, ended := uint64(0), make(chan error, 1)
	go func() {
		ended <- worker.Rehearse(ctx, other, t, func(m worker.Planned) { sum = fold(sum, m) })
	}()
	if err := errors.Join(worker.Rehearse(ctx, setup, t, l.take), <-ended); err != nil {
		return fmt.Errorf("offline: %w", err)
	}
	l.totals(b, t)
	b.add("all workers see the same schedule", sum == l.sum, "the sums of the first and the last worker are %016x and %016x", l.sum, sum)
	l.split(b)
	l.people(b)
	l.mix(b)
	return nil
}

func (l *ledger) totals(b *book, t plan.Timeline) {
	b.add("all messages of the plan are there", math.Abs(float64(l.next)-t.Messages()) < 1, "%d, and the plan has %.1f", l.next, t.Messages())
	worst := ""
	for _, s := range l.stages {
		if want := s.Sent(s.before, s.Length()); math.Abs(float64(s.count)-want) > 1 && worst == "" {
			worst = fmt.Sprintf("%s has %d and not %.1f", s.Name, s.count, want)
		}
	}
	b.add("each stage has its messages", worst == "", "%s", either(worst, fmt.Sprintf("%d stages", len(l.stages))))
	off, at := 0.0, 0
	for _, s := range l.stages {
		for k := range int(s.Length() / time.Second) {
			second := time.Duration(k) * time.Second
			// The rate goes up in a line, so its average is in the middle.
			want := (s.At(s.before, second).Sends + s.At(s.before, second+time.Second-1).Sends) / 2
			if x := math.Abs(float64(l.seconds[int(s.from/time.Second)+k]) - want); x > off {
				off, at = x, int(s.from/time.Second)+k
			}
		}
	}
	b.add("every second has its messages", off < 1.01, "the worst of %d seconds is number %d: %.2f messages away from the plan", len(l.seconds), at, off)
	for _, kind := range []string{inOrder, ownID, whoWrite} {
		b.add(kind, l.problems[kind] == "", "%s", either(l.problems[kind], fmt.Sprintf("%d messages", l.next)))
	}
}

func (l *ledger) split(b *book) {
	accounts := make([]int, l.shape.Workers())
	for u := range l.shape.Users {
		accounts[l.shape.Owner(fleet.User(u))]++
	}
	each := float64(l.next) / float64(len(l.workers))
	low, high := slices.Min(l.workers), slices.Max(l.workers)
	// A laptop has so few people that one of them weighs much.
	fair := 0.03 + 3/math.Sqrt(float64(l.shape.Users)/float64(len(l.workers)))
	b.add("the workers share the messages evenly", float64(low) >= each*(1-fair) && float64(high) <= each*(1+fair), "%d to %d for each of %d", low, high, len(l.workers))
	b.add("the workers share the users evenly", slices.Max(accounts)-slices.Min(accounts) <= 2+l.shape.Users/1000, "%d to %d online at the peak", slices.Min(accounts), slices.Max(accounts))
}

// people counts who is connected during the hour.
func (l *ledger) people(b *book) {
	s := l.stages[l.hold]
	rota, least := l.shape.Rota(), math.MaxInt
	crowd := s.Level.Crowd()
	for at := s.from; at < s.from+s.Length(); at += stats.Width {
		n := rota.Present(crowd)
		for u := l.shape.Users; u < l.shape.Accounts(); u++ {
			if rota.Here(fleet.User(u), at, crowd) {
				n++
			}
		}
		least = min(least, n)
	}
	want := 200_000 * l.shape.Users / mostUsers
	b.add("enough different people are connected in the hour", least >= want*99/100 && (l.shape.Users < 1000 || least >= want), "at least %d of %d accounts at every ten seconds, and the goal needs %d", least, l.shape.Accounts(), want)
	writers, most := 0, uint32(0)
	for _, n := range l.written {
		if n > 0 {
			writers++
		}
		most = max(most, n)
	}
	b.add("nobody writes more than an id can count", most < fleet.MaxSeq, "%d people write, one of them %d messages", writers, most)
}

func (l *ledger) mix(b *book) {
	all := float64(l.stages[l.hold].count)
	share := func(kind string) float64 { return float64(l.kinds[kind]) / all }
	d, s, g := share(""), share(fleet.SmallGroup), share(fleet.BigGroup)
	// On a laptop, 201 people have only two large groups.
	off := 0.005 + 1/math.Sqrt(all)
	ok := math.Abs(d-direct) < off && math.Abs(s-small) < off && math.Abs(g-large) < off
	b.add("the messages have the agreed mix", ok, "%.1f%% direct, %.1f%% in small groups and %.1f%% in large ones", 100*d, 100*s, 100*g)
	sized := (l.sizes[fleet.SmallGroup] == inSmall || s == 0) && (l.sizes[fleet.BigGroup] == inLarge || g == 0) && l.sizes[""] == 1
	b.add("groups have the agreed size", sized, "1, %d and %d people get a message: %.2f copies of each, and %.1f%% of the direct ones go to people who are away", l.sizes[fleet.SmallGroup], l.sizes[fleet.BigGroup],
		float64(l.copies)/all, 100*float64(l.away)/math.Max(float64(l.kinds[""]), 1))
}
