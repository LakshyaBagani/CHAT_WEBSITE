package control

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// Searcher decides what comes next in a run that looks for more than one limit.
type Searcher interface {
	// Next takes what the stages have shown since the last question. An outcome
	// can come a second time. now is when the next stage begins.
	Next(now time.Duration, done []search.Outcome, room search.Room) search.Step
	Axes() []search.Axis
}

// quest is what only such a run knows.
type quest struct {
	searcher Searcher
	waits    float64 // copies of each message that wait for people who are away

	// Only the goroutine that plays the stages uses this one.
	told map[int]told

	// All others need the mu of the run.
	marks     map[int][]mark // by the number of the stage
	fresh     int            // the first window after the last stage that has ended early
	state     monitor.State  // the last one
	seen      time.Time      // when it came, or zero
	waiting   []gate.Waiting
	oldest    []gate.Waiting // the same with the age of the oldest work
	connected []gate.Waiting // the connections of all Connection servers
	used      budget.Used
	fetched   float64       // copies that people have got who had been away
	poor      string        // why no more load may be paid for
	over      string        // that the run costs more than was hoped, which is only noted
	ending    bool          // a stage was ended because of no money
	held      string        // what was being repaired at the last question to the search
	hold      string        // what is being repaired now
	broken    search.Span   // when something was broken for the last time; its end counts if there is no hold
	lame      string        // why something will not get well
	idle      bool          // the load has ended
	failed    bool          // and that is no order to stop
	answer    repair.Result // the last one of the operator
	strikes   []strike      // what was broken on purpose
	mending   mender
}

// told is an outcome that the search knows. The final one was made with all
// windows of the stage.
type told struct {
	search.Outcome

	final bool
}

// spot is where another controller has stopped. The zero one is the beginning.
type spot struct {
	end     time.Time       // of the last stage
	step    *search.Step    // what the search wants next, if it was asked
	playing bool            // the last step was placed
	first   int             // stage of that step
	sent    bool            // all workers have it
	halted  string          // why the load was taken away
	loaded  *loaded         // the load is over
	done    map[string]done // the last steps
}

// mark is something that has gone wrong in a stage and that its goals do not
// show. Without a health it only explains why goals were missed.
type mark struct {
	key     string
	health  search.Health
	ceiling search.Ceiling
	why     string
	last    time.Duration // when it was last seen, since the start
}

// looks reports whether a plan is one for a search.
func looks(t plan.Timeline) bool {
	return slices.ContainsFunc(t, func(s plan.Stage) bool { return s.Phase != plan.NoPhase })
}

// overloads reports whether a stage can have more load than the backend must
// bear: it belongs to the search for a limit.
func overloads(s plan.Stage) bool {
	switch s.Phase {
	case plan.Throughput, plan.Connections, plan.Combined, plan.Confirmed, plan.Faults:
		return true
	}
	return false
}

// sought reports whether a failed stage is what the run has looked for: the first
// load that is too much, also in the waves, or how a burst goes. A recovery that
// does not work is not.
func sought(s plan.Stage, r StageResult) bool {
	if r.Verdict != Missed && r.Verdict != Useless || s.Phase == plan.NoPhase || s.Phase == plan.Recovery {
		return false
	}
	return s.Check == plan.CheckHold || plan.Named(s.Name, "_recover")
}

// overcome reports whether the load of a failed stage was healthy later in the same
// part of the run. Directly after too much load, work can still wait, and the
// search then looks once more.
func overcome(s plan.Stage, r StageResult, later []StageResult) bool {
	return s.Check == plan.CheckLate && r.Verdict == Missed && slices.ContainsFunc(later, func(x StageResult) bool {
		return x.Verdict == Met && x.Phase == r.Phase && x.Level.Users >= r.Level.Users && x.Level.Sends >= r.Level.Sends
	})
}

func newQuest(s Searcher, m mender, shape fleet.Shape, peak plan.Level) *quest {
	return &quest{searcher: s, waits: waits(shape, peak), told: map[int]told{}, marks: map[int][]mark{}, mending: m}
}

// waits counts how many copies of a message are for people who are never online,
// with the first messages of the plan.
func waits(s fleet.Shape, l plan.Level) float64 {
	const some = 5000
	away := 0
	for n := range uint64(some) {
		m, ok := s.Next(n, l.Users, l.Senders, l.Sends, fleet.NoSkew)
		if !ok {
			return 0
		}
		for _, u := range s.Recipients(m) {
			if s.Offline(u) {
				away++
			}
		}
	}
	return float64(away) / some
}

// seek is play for a plan with phases: the search says what comes next.
// It goes on where another controller has stopped.
func (r *run) seek(ctx, work context.Context, polls *sync.WaitGroup) (stopped string) {
	at := r.spot
	for range 3 { // without an answer, there is no room for any load
		if r.ask(work); r.Watch == nil || !r.quest.seen.IsZero() || !sleep(work, againIn) {
			break
		}
	}
	look := sync.OnceFunc(func() {
		polls.Go(func() { r.poll(work) })
		polls.Go(func() { r.observe(work) })
		polls.Go(func() { r.spend(work) })
		if r.Operator != nil {
			polls.Go(func() { r.mend(work) })
		}
	})
	if at.end.IsZero() {
		at.end = r.start
	}
	if len(r.placed) > 0 {
		look()
		if at.loaded != nil {
			return at.loaded.Stopped
		}
		if why := r.rejoin(work, at); why != "" {
			return why
		}
	}
	first, until := at.first, at.end
	for end, playing := at.end, at.playing; ; playing = false {
		if !playing {
			step := r.next(end, at.step)
			at.step = nil
			if len(step.Stages) == 0 {
				if why := r.wait(ctx, end); why != "" {
					return r.halt(work, why)
				}
				return ""
			}
			if why := r.unpaid(step); why != "" {
				return r.halt(work, why)
			}
			if s := misfit(step, r.manifest.Shape); s != "" {
				r.broken("there are not enough accounts for the stage " + s)
				return r.halt(work, r.hurry())
			}
			var err error
			if first, until, err = r.place(work, step.Stages); err != nil {
				r.broken(err.Error())
			}
			look()
		}
		why, early := r.waitOr(ctx, until.Add(-decideAhead), func() string { return r.spoilt(first) })
		if why == "" && early == "" {
			// A short stage has no numbers yet. The next one begins later then.
			why, _ = r.waitOr(ctx, until.Add(numbersMost), func() string { return r.counted(first) })
		}
		if why != "" {
			return r.halt(work, why)
		}
		if end = until; early != "" {
			end = r.shorten(early)
		}
	}
}

const numbersMost = 20 * time.Second // after the end of a stage

// counted is not empty when there are numbers of all holds of a step. A ramp that
// is so short is judged later.
func (r *run) counted(first int) string {
	r.mu.Lock()
	placed, seen := slices.Clone(r.placed[first:]), len(r.windows)
	r.mu.Unlock()
	for _, s := range placed {
		if from, _ := r.span(s); s.Stage.Hold > 0 && seen <= from {
			return ""
		}
	}
	return "there are numbers"
}

// next tells the search what has happened and asks it what to do. before is its
// answer if another controller has asked already.
func (r *run) next(at time.Time, before *search.Step) search.Step {
	if before != nil {
		return *before
	}
	step := r.consult(at.Sub(r.start), r.news(), r.room())
	for _, n := range step.Notes {
		r.decide(n.What, n.Why)
	}
	return step
}

// consult asks the search, and keeps the question with its answer.
func (r *run) consult(at time.Duration, news []heard, room search.Room) search.Step {
	list := make([]search.Outcome, len(news))
	for i, n := range news {
		list[i] = n.Outcome
	}
	step := r.quest.searcher.Next(at, list, room)
	_ = r.keep(entry{Asked: &asked{at, news, room, step}}) // the run ends if it cannot be kept
	r.mu.Lock()
	r.quest.held = room.Hold
	r.mu.Unlock()
	return step
}

// tell gives the search what is new after the last stage. There are no more
// stages, so what it would do next does not matter.
func (r *run) tell() {
	if news := r.news(); len(news) > 0 {
		r.consult(r.elapsed(), news, search.Room{Full: "the load has ended", Ceiling: search.Clock})
	}
}

// news are the outcomes that the search does not know, or knows wrongly.
func (r *run) news() (list []heard) {
	r.mu.Lock()
	placed, seen := slices.Clone(r.placed), len(r.windows)
	r.mu.Unlock()
	q := r.quest
	for _, s := range placed {
		before, known := q.told[s.Index]
		_, last := r.span(s)
		all := seen >= last
		if s.Stage.Phase == plan.NoPhase || before.final || known && !all {
			continue
		}
		g := r.grade(s)
		if g.health == "" {
			continue // the run was stopped in it
		}
		o := search.Outcome{
			Index: s.Index, Stage: s.Stage, Level: g.Level, Health: g.health, Ceiling: g.ceiling, Why: g.Why,
			From: s.Start.Sub(r.start), To: s.until.Sub(r.start),
		}
		q.told[s.Index] = told{o, all}
		switch {
		case !known:
			r.decide(fmt.Sprintf("%s: %s", s.Stage.Name, o.Health), o.Why)
		case o.Health == before.Health && o.Ceiling == before.Ceiling:
			continue
		default:
			r.decide(fmt.Sprintf("%s: %s, and not %s", s.Stage.Name, o.Health, before.Health), o.Why)
		}
		list = append(list, heard{o, all})
	}
	return list
}

// halt ends the load at once. The search must know why, but it does not decide
// any more.
func (r *run) halt(ctx context.Context, why string) string {
	if why != byHand && why != outOfTime && r.hurry() != "" {
		r.mu.Lock()
		tool := r.fault != ""
		r.mu.Unlock()
		if tool {
			r.mark(r.elapsed(), mark{key: why, health: search.Critical, ceiling: search.Tool, why: why})
		}
	}
	r.cut(ctx, why)
	return why
}

// unpaid says that the search wants more load although there is no money for it.
// That must never happen, so the run ends then.
func (r *run) unpaid(step search.Step) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.quest.poor == "" || len(r.placed) == 0 {
		return ""
	}
	last := r.placed[len(r.placed)-1]
	now := last.level(last.until)
	for _, s := range step.Stages {
		if s.Phase != plan.Recovery && (s.Level.Users > now.Users || s.Level.Sends > now.Sends) {
			return r.quest.poor
		}
	}
	return ""
}

// misfit is the first stage that needs more users or calls than were prepared, or
// "". A worker would look for users who do not exist.
func misfit(step search.Step, shape fleet.Shape) string {
	for _, s := range step.Stages {
		if l := s.Level; l.Users > shape.Users || l.PairCalls > shape.Pairs || l.GroupRooms > shape.Rooms {
			return s.Name
		}
	}
	return ""
}

// spoilt says why the stage that is played now must end early, or "". first is
// the number of the first stage of this step.
func (r *run) spoilt(first int) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !time.Now().After(r.placed[first].Start) {
		return ""
	}
	now := r.stageAt(r.elapsed())
	if now.Stage.Phase == plan.Recovery {
		return "" // there is nothing better to do
	}
	if r.quest.poor != "" && !r.quest.ending {
		return r.quest.poor
	}
	if now.held != "" {
		return "" // it is known what is wrong
	}
	for _, s := range r.placed[first:] {
		// A burst ends by itself, and what follows it is there to recover.
		if s.Index > now.Index || !steady(s.Stage) {
			continue
		}
		for _, m := range r.quest.marks[s.Index] {
			if m.health != "" {
				return m.why
			}
		}
	}
	return ""
}

// shorten ends the stage that is played now. It returns when that is.
func (r *run) shorten(why string) time.Time {
	r.mu.Lock()
	s := r.trim(r.moment(time.Now().Add(stopIn)))
	e := ended{Stage: s.Index, Until: s.until, Why: why, Fresh: int((s.until.Sub(r.start) + stats.Width - 1) / stats.Width)}
	if r.quest.poor != "" && !r.quest.ending {
		e.Money = r.quest.poor
	}
	r.close(e)
	r.mu.Unlock()
	_ = r.keep(entry{Ended: &e}) // the run ends if it cannot be kept
	r.decide("stage "+s.Stage.Name+" ends early", why)
	return s.until
}

// close ends a stage early, and forgets those behind it. It needs mu.
func (r *run) close(e ended) {
	r.placed = r.placed[:e.Stage+1]
	r.placed[e.Stage].until = e.Until
	last := e.Until.Sub(r.start)
	if e.Money != "" {
		r.quest.ending = true
		r.quest.add(e.Stage, mark{key: "money", ceiling: search.Money, why: e.Money, last: last})
	}
	if len(r.quest.marks[e.Stage]) == 0 { // another stage of this step was not good
		r.quest.add(e.Stage, mark{key: "early", health: search.Invalid, ceiling: search.Tool, why: "it was ended early: " + e.Why, last: last})
	}
	r.quest.fresh = e.Fresh
}

// add notes a mark, or that it goes on. It needs the mu of the run.
func (q *quest) add(stage int, m mark) (first bool) {
	i := slices.IndexFunc(q.marks[stage], func(o mark) bool { return o.key == m.key })
	if i >= 0 {
		q.marks[stage][i].last = m.last
		return false
	}
	q.marks[stage] = append(q.marks[stage], m)
	return true
}

// mark notes what has gone wrong in the stage at a time.
func (r *run) mark(at time.Duration, m mark) {
	m.last = at
	r.mu.Lock()
	s := r.stageAt(at)
	known := slices.ContainsFunc(r.quest.marks[s.Index], func(o mark) bool { return o.key == m.key })
	r.mu.Unlock()
	e := entry{Marked: &marked{s.Index, m.key, m.health, m.ceiling, m.why, m.last}}
	if known {
		r.jot(e)
	} else {
		_ = r.keep(e) // the run ends if it cannot be kept
	}
	r.mu.Lock()
	first := r.quest.add(s.Index, m)
	r.mu.Unlock()
	if first {
		r.decide("something is wrong in "+s.Stage.Name, m.why)
	}
}

// critical ends the run at once: wrong data, or a danger.
func (r *run) critical(at time.Duration, c search.Ceiling, why string) {
	if r.hurry() == "" {
		r.mark(at, mark{key: why, health: search.Critical, ceiling: c, why: why})
	}
	r.must(why)
}

// inspect looks at ten new seconds.
func (r *run) inspect(w stats.Window) {
	at := time.Duration(w.Index) * stats.Width
	if why := gate.Wrong([]stats.Window{w}); why != "" {
		r.critical(at, search.Goal, why)
	}
	r.mu.Lock()
	r.quest.uses(w)
	r.mu.Unlock()
	r.badMinutes(at)
}

// badMinutes marks the stage at a time if the last two minutes were bad.
func (r *run) badMinutes(at time.Duration) {
	r.mu.Lock()
	var last []stats.Window
	if n := len(r.windows) - r.quest.fresh; n >= 2*minute && n%minute == 0 {
		last = slices.Clone(r.windows[len(r.windows)-2*minute:])
	}
	for _, x := range last {
		from := time.Duration(x.Index) * stats.Width
		if !steady(r.stageAt(from).Stage) || !steady(r.stageAt(from+stats.Width-time.Millisecond).Stage) {
			last = nil
			break
		}
	}
	r.mu.Unlock()
	if last == nil {
		return
	}
	if first, second := gate.Trouble(last[:minute]), gate.Trouble(last[minute:]); first != "" && second != "" {
		r.mark(at, mark{key: "two bad minutes", health: search.Missed, ceiling: ceiling(last), why: "two bad minutes: " + second})
	}
}

// ceiling is Down if the backend has not even confirmed half of the messages of
// the last minute.
func ceiling(windows []stats.Window) search.Ceiling {
	if gate.Works(windows[max(len(windows)-minute, 0):]) {
		return search.Goal
	}
	return search.Down
}

const recordBytes = 48 // of the evidence, before it is compressed

// uses adds what costs money. It needs the mu of the run.
func (q *quest) uses(w stats.Window) {
	messages, copies := float64(w.Counts[phone.Confirmed]), float64(w.Counts[phone.Copies])
	q.used.Messages += messages
	q.used.Copies += copies
	q.used.FileBytes += float64(w.Counts["bytes_up"] + w.Counts["bytes_down"])
	q.used.EvidenceBytes += recordBytes * (2*messages + copies)
	q.fetched += float64(w.Counts[phone.Waited])
}

// observe asks the monitor for more than an alarm. If it says nothing, room
// notices how old the last answer is.
func (r *run) observe(ctx context.Context) {
	every := time.NewTicker(r.pace.alarm)
	defer every.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
		r.heed(r.ask(ctx))
	}
}

// heed takes over what is bad now.
func (r *run) heed(open []monitor.Incident) {
	for _, i := range open {
		r.mu.Lock()
		ours := r.ours(i)
		r.mu.Unlock()
		if ours {
			continue
		}
		switch at := r.elapsed(); i.Ceiling {
		case search.Safety:
			r.critical(at, i.Ceiling, i.String())
		case search.Down, search.Goal:
			r.mark(at, mark{key: i.String(), health: search.Missed, ceiling: i.Ceiling, why: i.String()})
		case search.Setting:
			r.mark(at, mark{key: i.String(), ceiling: i.Ceiling, why: i.String()})
		}
	}
}

// ask keeps what the monitor says. It returns what is bad now.
func (r *run) ask(ctx context.Context) []monitor.Incident {
	if r.Watch == nil {
		return nil
	}
	s, err := r.Watch.State(ctx)
	if err != nil {
		return nil
	}
	l := looked{At: r.elapsed()}
	if s.Backlog != nil {
		l.Backlog = new(float64(*s.Backlog))
	}
	if s.Oldest != nil {
		l.Oldest = new(float64(*s.Oldest))
	}
	if s.Connected != nil {
		l.Connected = new(float64(*s.Connected))
	}
	if l.Backlog != nil || l.Oldest != nil || l.Connected != nil {
		r.jot(entry{Looked: &l})
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.quest.state, r.quest.seen = s, time.Now()
	r.quest.look(l)
	return s.Open
}

// look keeps how much work waits. It needs the mu of the run.
func (q *quest) look(l looked) {
	if l.Backlog != nil {
		q.waiting = append(q.waiting, gate.Waiting{At: l.At, N: *l.Backlog})
	}
	if l.Oldest != nil {
		q.oldest = append(q.oldest, gate.Waiting{At: l.At, N: *l.Oldest})
	}
	if l.Connected != nil {
		q.connected = append(q.connected, gate.Waiting{At: l.At, N: *l.Connected})
	}
}

const spendEvery = 30 * time.Second

// spend asks again and again whether there is money for the rest.
func (r *run) spend(ctx context.Context) {
	if r.Money == nil {
		return
	}
	every := time.NewTicker(r.pace.spend)
	defer every.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
		r.afford()
	}
}
