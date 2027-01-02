package search

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// State is what a search with a fixed crowd does now. The controller does what
// comes before and after it: it checks the fleet, makes the accounts, and at the end
// it lets everybody catch up, audits and saves.
type State string

// The states, in the order of a run in which everything is found.
const (
	Ramp       State = "RAMP"       // the waves up to all users
	Settle     State = "SETTLE"     // the users stay, with fewer messages, after a failed wave
	Hold       State = "REFERENCE"  // the reference load
	Coarse     State = "COARSE"     // more messages in big steps
	Recover    State = "RECOVER"    // few messages, until the backend is well again
	Revalidate State = "REVALIDATE" // the last healthy rate once more
	Fine       State = "FINE"       // more messages in small steps
	Confirm    State = "CONFIRM"    // the highest healthy rate for longer
	Burst      State = "BURST"
	Chaos      State = "CHAOS" // something is broken on purpose
	Drain      State = "DRAIN" // the way back
	Over       State = "OVER"
)

const (
	slowsMost    = 3   // failures in the waves, each with fewer messages, before the crowd itself is too much
	refsMost     = 3   // rates that are tried as the reference
	lessThan     = 0.6 // of the reference that has failed: 3,000 instead of 5,000
	recoversMost = 3   // holds in a row until the backend must be well again
	validsMost   = 3   // rates that were healthy and are not any more, one after the other
	confirmsMost = 6
	waitsMost    = 2 // holds in which nothing may grow, before the growth ends
	drainMost    = 10 * time.Minute
	stepsMost    = 100 // changes of the state without a stage, which are never so many
)

// Fixed looks for the most messages a second of a crowd that does not change. It
// brings everybody online first, also if the backend cannot take the planned
// messages then: in that case it goes on with fewer. It is not safe for concurrent
// use, and the same questions always lead to the same answers.
type Fixed struct {
	course
	end time.Duration // no stage ends later

	log   []*trial
	asked int // the first stage of the last step
	at    time.Duration
	room  Room
	notes []Note

	state State
	first int           // stage of the step that runs: its ramp, and what belongs to it
	left  plan.Timeline // of it, still to come
	hurt  *trial        // a failure that waits until a repair is over

	wave     int     // the next one
	slow     float64 // the most messages in the waves; 0: as planned
	slows    int
	refs     int     // tries of the reference
	base     float64 // the rate of the reference, once it was healthy
	fails    int     // recoveries that were not healthy, in a row
	valids   int
	confirms int
	waits    int
	next     int     // row of the bursts or faults
	saved    counted // before the step that runs
	repair   repair
	after    State // what comes behind a recovery

	unsteady  bool // a rate was not healthy, and then it was
	ceiling   Ceiling
	why       string // the messages do not grow any more, if no rate has failed
	crowdWhy  string // there was no healthy load with everybody online
	crowdEnds Ceiling
	lame      bool   // the load tool has failed twice at the same load
	short     string // why the best rate was not confirmed
	dropped   map[int]string
}

// counted is what a step has used up. If the step does not count, it gets it back.
type counted struct {
	state                State
	wave, next, confirms int
}

// course is the plan in its parts.
type course struct {
	plan.Timeline

	waves   []rung
	rates   []float64 // the reference, and the steps after it
	near    float64   // the small step
	top     plan.Level
	settle  time.Duration
	enough  time.Duration // for a rate to be confirmed
	bursts  plan.Timeline
	faults  plan.Timeline
	confirm plan.Stage
	hold    plan.Stage // the reference
	ramp    plan.Stage // of a step
	look    plan.Stage // its hold
	drain   plan.Timeline
}

func newCourse(t plan.Timeline) course {
	c := course{Timeline: t}
	var rising plan.Timeline
	for _, s := range t {
		switch s.Phase {
		case plan.Rising:
			rising = append(rising, s)
		case plan.Reference:
			c.hold = s
		case plan.Throughput:
			if s.Ramp > 0 {
				c.ramp = s
			} else {
				c.look = s
			}
		case plan.Confirmed:
			c.confirm = s
		case plan.Bursts:
			c.bursts = append(c.bursts, s)
		case plan.Faults:
			c.faults = append(c.faults, s)
		case plan.Recovery:
			c.drain = append(c.drain, s)
		}
	}
	c.waves = rungs(rising)
	c.rates, c.near = plan.StepsOf(t)
	c.top = c.confirm.Level
	c.enough = c.confirm.Hold
	c.settle = c.look.Hold * 3 / 4 // for a plan without bursts
	if len(c.bursts) > 1 {
		c.settle = c.bursts[1].Hold
	}
	return c
}

func (c course) complete() bool {
	return len(c.waves) > 0 && c.hold.Hold > 0 && c.near > 0 && c.ramp.Ramp > 0 && c.look.Hold > 0 && c.confirm.Hold > 0 && c.settle > 0 && len(c.drain) > 0
}

// with is the full crowd with a rate.
func (c course) with(sends float64) plan.Level {
	l := c.top
	l.Sends = sends
	return staffed(l)
}

func (c course) fine() float64 { return c.near }

// coarse is the planned rate after a healthy one, or the highest.
func (c course) coarse(sends float64) float64 {
	for _, r := range c.rates {
		if r > sends+tiny {
			return r
		}
	}
	return c.top.Sends
}

// floor is a whole number of small steps, or the rate itself if it is below one.
func (c course) floor(sends float64) float64 {
	return tidy(max(math.Floor(sends/c.fine()+tiny)*c.fine(), min(c.fine(), sends)))
}

// tidy takes away what the binary numbers add.
func tidy(x float64) float64 { return math.Round(x*1e4) / 1e4 }

// NewFixed starts such a search. t is what happens if everything is healthy, and
// extra is how much longer than it the load may last.
func NewFixed(t plan.Timeline, extra time.Duration) *Fixed {
	return &Fixed{course: newCourse(t), end: t.Length() + extra, state: Ramp, dropped: map[int]string{}}
}

// Next is that of Search.
func (s *Fixed) Next(now time.Duration, outcomes []Outcome, room Room) Step {
	s.notes, s.at, s.room = nil, now, room
	if s.state == Over {
		s.hear(outcomes)
		return Step{Notes: s.notes}
	}
	if !s.complete() {
		s.state = Over
		s.note("there is no search", "the plan does not have all parts of one with a fixed crowd")
		return Step{Notes: s.notes}
	}
	bad := s.hear(outcomes)
	if why := s.danger(); why != "" {
		s.left = nil
		s.stop(cmp.Or(s.ceilingOf(), Safety), why)
		s.turn(Over, "there must be no more load: "+why)
		return Step{Notes: s.notes}
	}
	return Step{Stages: s.decide(bad), Notes: s.notes}
}

// ceilingOf is what the critical stage says.
func (s *Fixed) ceilingOf() Ceiling {
	for _, t := range s.log {
		if t.known && t.out.Health == Critical {
			return t.out.Ceiling
		}
	}
	return ""
}

func (s *Fixed) danger() string {
	for _, t := range s.log {
		if t.known && t.out.Health == Critical {
			return t.Name + ": " + t.out.Why
		}
	}
	return ""
}

// hear keeps the outcomes. It returns the first stage that is a failure now and was
// none before.
func (s *Fixed) hear(outcomes []Outcome) (bad *trial) {
	last := -1
	was := map[*trial]bool{}
	for _, t := range s.log {
		was[t] = s.failed(t)
	}
	for _, o := range outcomes {
		if o.Index >= 0 && o.Index < len(s.log) {
			t := s.log[o.Index]
			good := t.healthy()
			t.hear(o, s.settle, s.room.Full)
			last = max(last, o.Index)
			if o.Index < len(s.log)-1 && t.Hold == 0 && good && t.shows() && t.ceiling() != Down && t.out.Health != Critical {
				// Its hold runs already, and that says more than the seconds in which
				// people come and calls begin.
				t.standing = open
				s.note(t.Name+" does not count", "the hold after it decides: %s", t.out.Why)
			}
		}
	}
	if len(s.log) == 0 || s.state == Over {
		return nil
	}
	if last >= s.asked {
		s.log = s.log[:last+1] // it was ended early, and nothing behind it has happened
	}
	if t := s.log[len(s.log)-1]; !t.known {
		t.hear(Outcome{Health: Invalid, Ceiling: cmp.Or(s.room.Ceiling, Tool), Why: "nobody knows how this stage went", From: t.from, To: s.at}, s.settle, "")
	}
	for _, t := range s.log {
		if s.failed(t) && !was[t] {
			return t
		}
	}
	return nil
}

// failed reports whether a stage says that something was not well. A ramp down does
// not, and a burst is only watched, unless it was ended early.
func (s *Fixed) failed(t *trial) bool {
	if !t.known || t.excused || t.standing != counts || t.Phase == plan.Recovery || t.out.Health == Healthy || t.out.Health == unknown {
		return false
	}
	if t.watched() {
		return t.out.To-t.out.From < t.Length()
	}
	return true
}

// decide is the next step. bad is a new failure.
func (s *Fixed) decide(bad *trial) plan.Timeline {
	if s.state == Drain {
		return s.pop()
	}
	if full := s.room.Full; full != "" && (s.room.Ceiling == Money || s.room.Ceiling == Clock) {
		s.stop(s.room.Ceiling, full)
		return s.leave(full)
	}
	if bad != nil && s.pardon(bad) {
		bad = nil
	}
	if bad != nil && s.hurt == nil {
		s.hurt = bad
	}
	if stages, over := s.keep(); stages != nil || over {
		return stages
	}
	if t := s.hurt; t != nil {
		s.hurt = nil
		if !t.excused {
			return s.fall(t)
		}
	}
	if len(s.left) > 0 {
		return s.pop()
	}
	for range stepsMost {
		if s.state == Over {
			return nil
		}
		if s.state != Settle && s.state != Recover {
			s.saved = counted{s.state, s.wave, s.next, s.confirms}
		}
		if stages := s.forward(); len(stages) > 0 {
			return stages
		}
	}
	return s.leave("the search does not know what to do")
}

// forward does what follows a healthy step. It returns nothing if only the state has
// changed.
func (s *Fixed) forward() plan.Timeline {
	switch s.state {
	case Ramp:
		return s.rise()
	case Settle, Recover:
		if t := s.running(); !t.healthy() || t.Check != plan.CheckLate { // a repair came between
			return s.start(plan.Timeline{s.extra(s.load(), "_settle", "few messages, until the backend is well again", s.settle)})
		}
		if s.state == Recover {
			return s.recovered()
		}
		s.turn(Ramp, "the users are well with "+number(s.load().Sends)+" messages/s, and more of them come at this rate")
	case Hold:
		if t := s.running(); t.Phase == plan.Reference && t.whole() && t.Hold >= s.hold.Hold && s.pass() == t.Level.Sends {
			s.base = t.Level.Sends
			s.turn(Coarse, "the reference is healthy: "+said(plan.Reference, t.Level))
			return nil
		}
		return s.reference()
	case Coarse:
		return s.climb()
	case Revalidate:
		return s.validated()
	case Fine:
		return s.creep()
	case Confirm:
		return s.confirmed()
	case Burst:
		return s.burst()
	case Chaos:
		return s.chaos()
	}
	return nil
}

// validated goes on after the last healthy rate was looked at again.
func (s *Fixed) validated() plan.Timeline {
	if t := s.running(); !t.held() || t.Level.Sends != s.pass() { // something came between
		if !s.fits(s.ramp.Ramp + s.look.Hold) {
			s.stop(Clock, "there is no time to look at the last healthy rate again")
			s.turn(Confirm, s.why)
			return nil
		}
		return s.startAs(settling, s.step(s.pass(), plan.Throughput, "the last healthy rate once more"))
	}
	s.valids = 0
	if x := s.limit(); x != nil {
		s.turn(Fine, fmt.Sprintf("%s messages/s are healthy again, and %s were not", number(s.pass()), number(x.Level.Sends)))
	} else {
		s.turn(Coarse, "the last healthy rate is healthy again")
	}
	return nil
}

// ---- The waves ----

func (s *Fixed) rise() plan.Timeline {
	now := s.load()
	for s.wave < len(s.waves) {
		r := s.waves[s.wave]
		l := r.level()
		if len(s.log) > 0 && s.slow > 0 {
			if r.burst() || r.Timeline[len(r.Timeline)-1].Chained || l.Users <= now.Users {
				for _, x := range r.Timeline {
					s.dropped[x.Row] = "a wave before it has failed, so there are fewer messages and no more bursts until everybody is online"
				}
				s.wave++
				continue
			}
			l.Sends = min(l.Sends, s.slow)
			for _, x := range r.Timeline {
				if !equal(x.Level, staffed(l)) {
					s.dropped[x.Row] = "with fewer messages, because a wave before it has failed"
				}
			}
			r = r.at(staffed(l))
		}
		if r.burst() && s.room.Sends > 0 && l.Sends > s.room.Sends {
			for _, x := range r.Timeline {
				s.dropped[x.Row] = "the workers can only write " + number(s.room.Sends) + " messages/s"
			}
			s.note("no burst", "the workers can only write %s messages/s", number(s.room.Sends))
			s.wave++
			continue
		}
		if s.grows(l) && s.room.Full != "" {
			if !s.mayWait() {
				return s.unreached(s.room.Ceiling, s.room.Full)
			}
			return s.pause()
		}
		for _, most := range []struct {
			want, most float64
			what       string
			ceiling    Ceiling
		}{
			{float64(l.Users), float64(s.room.Users), "connections", Setting},
			{l.Sends, s.room.Sends, "messages/s", Tool},
			{float64(l.PairCalls), float64(s.room.Calls), "calls", Tool},
		} {
			if most.most > 0 && most.want > most.most {
				return s.unreached(most.ceiling, fmt.Sprintf("the settings and the workers take no more than %s %s", number(most.most), most.what))
			}
		}
		if !s.fits(r.length()) {
			return s.unreached(Clock, "there is no time for the next wave")
		}
		s.wave++
		return s.start(r.Timeline)
	}
	s.turn(Hold, "everybody is online")
	return nil
}

// slower keeps the users who are there and lowers the messages. If that does not
// help, there are fewer users, and then the crowd itself is too much.
func (s *Fixed) slower(t *trial) plan.Timeline {
	s.slows++
	now := t.reached()
	if s.slows > slowsMost {
		return s.unreached(t.ceiling(), "also with few messages: "+t.Name+": "+t.out.Why)
	}
	safe := 0.0 // the highest rate that was held below this one
	people := plan.Level{Users: 2}
	for _, x := range s.log {
		l := x.reached()
		if !x.held() || !x.whole() {
			continue
		}
		if l.Sends < now.Sends-tiny {
			safe = max(safe, l.Sends)
		}
		if l.Users < now.Users && l.Users > people.Users {
			people = l
		}
	}
	if s.slow > 0 {
		safe = min(safe, s.slow/2)
	}
	l := now
	if s.slows > 1 {
		l = people
	}
	s.slow = tidy(max(safe, plan.Probe))
	l.Sends = s.slow
	if l.Users <= 2 {
		l = s.waves[0].level()
	}
	l = staffed(l)
	s.wave = 0 // those that are not above the users who are there are left out
	if !s.fits(s.settle) {
		return s.unreached(Clock, "there is no time to go on after "+t.Name+": "+t.out.Why)
	}
	s.turn(Settle, fmt.Sprintf("%s: %s; the users stay, and there are only %s messages/s until everybody is online (%d of %d)", t.Name, t.out.Why, number(l.Sends), s.slows, slowsMost))
	return s.start(plan.Timeline{s.extra(l, "_settle", "the users who are there, with fewer messages", s.settle)})
}

// unreached ends the search: without everybody online there is no result for this
// crowd, and a smaller one is not called by its name.
func (s *Fixed) unreached(c Ceiling, why string) plan.Timeline {
	s.crowdEnds, s.crowdWhy = c, why
	s.stop(c, "there was no healthy load with everybody online, so there was nothing to search from: "+why)
	s.note(fmt.Sprintf("no result for %s users", number(float64(s.top.Users))), "%s", why)
	return s.leave(why)
}

// ---- The reference ----

func (s *Fixed) reference() plan.Timeline {
	rate := s.hold.Level.Sends
	if s.slow > 0 {
		rate = min(rate, s.slow)
	}
	for range s.refs {
		rate = s.floor(rate * lessThan)
	}
	hold := remade(s.hold, s.with(rate))
	if hold.Row == 0 {
		s.dropped[s.hold.Row] = "with fewer messages, because the planned rate was not healthy"
	}
	stages := plan.Timeline{hold}
	if now := s.load(); !equal(now, hold.Level) {
		stages = append(plan.Timeline{s.toward(hold.Level, plan.Reference, "to the reference load")}, hold)
	}
	if !s.fits(stages.Length()) {
		return s.unreached(Clock, "there is no time for the reference load")
	}
	return s.start(stages)
}

// ---- More messages ----

// climb is the next coarse step, or nothing if there is none.
func (s *Fixed) climb() plan.Timeline {
	if s.limit() != nil {
		s.turn(Fine, "the limit is between two coarse steps")
		return nil
	}
	return s.more(s.coarse(s.pass()))
}

// creep is the next small step. The rate that has failed belongs to them.
func (s *Fixed) creep() plan.Timeline {
	limit := s.limit()
	if limit == nil {
		s.turn(Coarse, "the rate that has failed was healthy after all")
		return nil
	}
	to := limit.Level.Sends
	next := tidy(min(s.pass()+s.fine(), to))
	switch {
	case next > to-tiny && s.held(next):
		s.unsteady = true
		s.turn(Confirm, fmt.Sprintf("%s messages/s have failed once and were healthy once, so the lower rate counts", number(to)))
	case next > to-tiny && limit.move != growing:
		s.turn(Confirm, fmt.Sprintf("%s messages/s were healthy, and %s were not", number(s.pass()), number(to)))
	default:
		return s.more(next)
	}
	return nil
}

// more goes to a rate, if that is possible.
func (s *Fixed) more(rate float64) plan.Timeline {
	most, ceiling, why := s.top.Sends, Top, "the highest planned rate was healthy"
	if x := s.room.Sends; x > 0 && x < most {
		most, ceiling, why = roundedDown(x), Tool, fmt.Sprintf("the workers can write no more than %s messages/s", number(x))
	}
	rate = tidy(min(rate, most))
	switch {
	case s.why != "":
	case rate <= s.pass()+tiny:
		s.stop(ceiling, why)
	case s.room.Full != "":
		if s.mayWait() {
			return s.pause()
		}
		s.stop(s.room.Ceiling, s.room.Full)
	case !s.fits(s.untilHeld(rate)):
		s.stop(Clock, fmt.Sprintf("there is no time to try %s messages/s and to confirm the best rate after it", number(rate)))
	default:
		m := growing
		if s.state == Fine {
			m = nearing
		}
		return s.startAs(m, s.step(rate, plan.Throughput, "more messages, the same users"))
	}
	s.turn(Confirm, s.why)
	return nil
}

// untilHeld is how long it takes from the step to a rate until the best rate was held for
// long: if the step fails and the backend must get well again, or, for a planned step,
// if all of the plan is healthy. The shorter time is enough, because after a planned step
// that fails there may be less than the whole hold. Without this, the last steps of a plan
// that ends with its hold would never fit into its own time.
func (s *Fixed) untilHeld(rate float64) time.Duration {
	fails := s.ramp.Ramp + s.look.Hold + 2*s.settle + s.ramp.Ramp + s.enough
	if s.state != Coarse || !slices.Contains(s.rates, rate) {
		return fails
	}
	var healthy time.Duration
	for _, x := range s.Timeline {
		if x.Phase == plan.Confirmed || x.Phase == plan.Throughput && x.Level.Sends > rate-tiny {
			healthy += x.Length()
		}
	}
	return min(fails, healthy)
}

func (s *Fixed) step(rate float64, phase plan.Phase, purpose string) plan.Timeline {
	l := s.with(rate)
	for i, x := range s.Timeline {
		if x.Phase == phase && x.Ramp > 0 && equal(x.Level, l) && !slices.ContainsFunc(s.log, func(t *trial) bool { return t.Row == x.Row }) {
			return s.Timeline[i : i+2 : i+2]
		}
	}
	look := s.look
	look.Row, look.Level, look.Phase, look.Name, look.Purpose = 0, l, phase, plan.StageName(phase, l, ""), purpose
	if equal(s.load(), l) {
		return plan.Timeline{look}
	}
	return plan.Timeline{s.toward(l, phase, purpose), look}
}

func (s *Fixed) toward(l plan.Level, phase plan.Phase, purpose string) plan.Stage {
	return plan.Stage{Name: plan.StageName(phase, l, "_ramp"), Phase: phase, Level: l, Ramp: s.ramp.Ramp, Purpose: purpose}
}

// extra is a hold that the plan does not have. Its second half must be healthy.
func (s *Fixed) extra(l plan.Level, what, purpose string, hold time.Duration) plan.Stage {
	phase := s.phase()
	return plan.Stage{Name: plan.StageName(phase, l, what), Phase: phase, Level: l, Hold: hold, Check: plan.CheckLate, Purpose: purpose}
}

// phase is the one of the last stage.
func (s *Fixed) phase() plan.Phase {
	if t := s.running(); t != nil {
		return t.Phase
	}
	return plan.Rising
}

// ---- After a failure ----

// fall lowers the load at once.
func (s *Fixed) fall(t *trial) plan.Timeline {
	s.left = nil
	if s.state != Recover {
		s.fails = 0
	}
	if t.out.Health == Invalid && s.pardonable(t) && s.state != Recover && s.state != Chaos { // nothing is broken twice
		// The load tool has failed, and that says nothing about the backend. The step
		// runs again, once.
		s.forget(t)
		s.note(t.Name+" will run again, once", "the load tool has failed, and that says nothing about the backend: %s", t.out.Why)
	}
	switch s.state {
	case Ramp, Settle:
		if t.excused && s.fits(s.settle) {
			return s.start(plan.Timeline{s.extra(s.calmer(t), "_settle", "a load that was healthy, after a failure of the load tool", s.settle)})
		}
		return s.slower(t)
	case Hold:
		if !t.excused {
			s.refs++
			if s.refs >= refsMost {
				return s.unreached(t.ceiling(), "no rate was healthy with everybody online: "+t.Name+": "+t.out.Why)
			}
		}
		s.after = Hold
	case Recover:
		s.fails++
		if s.fails >= recoversMost {
			why := fmt.Sprintf("the backend was not well again after %d times of rest: %s: %s", s.fails, t.Name, t.out.Why)
			s.short = cmp.Or(s.short, why)
			s.stop(t.ceiling(), why)
			return s.leave(why)
		}
	case Coarse, Fine:
		s.after = Revalidate
		if s.state == Fine && !t.excused {
			s.after = Confirm
		}
		if t.out.Health == Invalid && !t.excused {
			s.lame = s.why == ""
			s.stop(Tool, "the load tool has failed twice: "+t.Name+": "+t.out.Why)
			s.after = Confirm
		}
	case Revalidate:
		s.valids++
		s.after = Revalidate
		if s.valids >= validsMost {
			s.after = Confirm
			s.stop(t.ceiling(), "rates that were healthy are not any more: "+t.out.Why)
		}
	case Confirm:
		s.after = Confirm
	case Burst, Chaos:
		if s.after = s.state; t.Phase == plan.Confirmed {
			s.after = Confirm // it was not healthy after all
		}
	}
	if s.pass() == 0 && s.after != Hold {
		// Even the reference is not healthy any more: find another one.
		s.base, s.after = 0, Hold
		if s.refs++; s.refs >= refsMost {
			return s.unreached(t.ceiling(), "no rate was healthy with everybody online: "+t.out.Why)
		}
	}
	rate := s.calmRate(t)
	if !s.fits(s.settle) {
		s.short = cmp.Or(s.short, "there was only time for the way back")
		s.stop(Clock, "there was only time for the way back")
		return s.leave("there is no time to recover: " + t.out.Why)
	}
	s.turn(Recover, fmt.Sprintf("%s: %s; the users stay, with only %s messages/s", t.Name, t.out.Why, number(rate)))
	x := s.extra(s.with(rate), "_settle", "few messages, until the backend is well again", s.settle)
	return s.start(plan.Timeline{x})
}

// calmRate is at most the reference, and at most half of the rate that has failed
// and of the last healthy one.
func (s *Fixed) calmRate(t *trial) float64 {
	rate := cmp.Or(s.base, s.hold.Level.Sends)
	rate = min(rate, t.reached().Sends/2)
	if x := s.pass(); x > 0 {
		rate = min(rate, max(x/2, plan.Probe))
	}
	return s.floor(max(rate, plan.Probe))
}

// calmer is the highest load that was healthy and is not above the one that has
// failed.
func (s *Fixed) calmer(t *trial) plan.Level {
	best := s.waves[0].level()
	for _, x := range s.log {
		if l := x.reached(); x.held() && covers(t.reached(), l) && bigger(l, best) {
			best = l
		}
	}
	return best
}

// recovered goes on after the backend is well again.
func (s *Fixed) recovered() plan.Timeline {
	s.fails = 0
	if s.after == Revalidate && s.room.Full != "" {
		if s.mayWait() {
			return s.pause()
		}
		s.stop(s.room.Ceiling, s.room.Full)
		s.after = Confirm
	}
	s.turn(s.after, "the backend is well again")
	return nil
}

// ---- The long hold ----

func (s *Fixed) confirmed() plan.Timeline {
	last := s.running()
	if last.Phase == plan.Confirmed && last.Check == plan.CheckHold && last.Hold > 0 && last.held() {
		s.turn(Burst, fmt.Sprintf("%s messages/s were healthy for %s", number(last.Level.Sends), spoken(last.out.To-last.out.From)))
		return nil
	}
	rate := s.pass()
	if x := s.limit(); x != nil && x.Phase == plan.Confirmed {
		rate = s.floor(x.Level.Sends - s.fine()) // one small step below the one that has failed here
		if x.Level.Sends <= s.fine()+tiny {
			rate = 0
		}
	}
	skip := func(why string) plan.Timeline {
		s.short = cmp.Or(s.short, why)
		s.note("the best rate is not confirmed", "%s", why)
		s.turn(Burst, why)
		return nil
	}
	if rate <= 0 {
		return skip("no rate is left that could be healthy")
	}
	if s.confirms >= confirmsMost {
		return skip(fmt.Sprintf("no rate was healthy for long, after %d tries", s.confirms))
	}
	l := s.with(rate)
	if s.grows(l) && s.room.Full != "" {
		if !s.mayWait() {
			return skip("the load may not grow: " + s.room.Full)
		}
		return s.pause()
	}
	stages := plan.Timeline{}
	if !equal(s.load(), l) {
		stages = append(stages, s.toward(l, plan.Confirmed, "to the best healthy rate"))
	}
	hold := s.confirm
	if !equal(l, hold.Level) || s.confirms > 0 {
		hold.Row, hold.Level, hold.Name = 0, l, plan.StageName(plan.Confirmed, l, "")
		s.dropped[s.confirm.Row] = "the best healthy rate is another one"
	}
	room := (s.end - s.at - stages.Length() - s.drain.Length()).Truncate(time.Second)
	if room < s.enough {
		if hold.Hold = room; room < s.settle {
			return skip("there was no time to hold it for longer")
		}
		s.short = "there was only time for " + spoken(room)
	}
	s.confirms++
	s.note("hold "+number(rate)+" messages/s for "+spoken(hold.Hold), "it is the highest healthy rate (try %d of %d)", s.confirms, confirmsMost)
	return s.startAs(closing, append(stages, hold))
}

// ---- Bursts ----

// burst goes back to the reference rate, and then from there up and down. It comes
// after the search: only then it is known how much the backend does in a second, and
// how long a burst would keep it busy.
func (s *Fixed) burst() plan.Timeline {
	if s.next >= len(s.bursts) {
		s.next = 0
		s.turn(Chaos, "there are no more bursts")
		return nil
	}
	rows := s.bursts[s.next:]
	drop := func(n int, why string) {
		for _, x := range rows[:n] {
			s.dropped[x.Row] = why
		}
		s.next += n
	}
	base := s.with(s.base)
	if s.base == 0 {
		drop(len(rows), "there was no reference load")
		return nil
	}
	if s.next == 0 || !equal(s.load(), base) {
		back := plan.Timeline{remade(s.bursts[0], base), remade(s.bursts[1], base)}
		if equal(s.load(), base) {
			back = back[1:]
		}
		if !s.fits(back.Length()) {
			drop(len(rows), "there was no time for the bursts")
			return nil
		}
		if s.next == 0 {
			if back[0].Row == 0 {
				drop(2, "the reference has another rate")
			} else {
				s.next += 2
			}
		} else {
			for i := range back {
				back[i].Row = 0
			}
		}
		return s.startAs(closing, back)
	}
	r := plan.Timeline{rows[0], remade(rows[1], base)}
	high, most, limit := r[0].Level.Sends, s.best(), float64(drainMost/time.Second)
	if s.settle < time.Minute {
		limit = 4 * s.settle.Seconds()
	}
	wait := 0.0 // seconds until the work of the burst is done
	if high > most {
		wait = math.Inf(1)
		if spare := most - base.Sends; spare > 0 {
			wait = (high - most) * r[0].Hold.Seconds() / spare
		}
	}
	name := number(high) + " messages/s"
	why := ""
	switch {
	case s.room.Full != "":
		why = s.room.Full
	case s.room.Sends > 0 && high > s.room.Sends:
		why = fmt.Sprintf("the workers can write no more than %s messages/s", number(s.room.Sends))
	case high <= base.Sends:
		why = "it is not above the reference rate"
	case wait > limit:
		why = fmt.Sprintf("the backend was healthy with %s messages/s at the most, so the work of this burst would wait for more than %s", number(most), spoken(time.Duration(limit)*time.Second))
	default:
		r[1].Hold = max(r[1].Hold, time.Duration(math.Ceil(2*wait))*time.Second)
		if !s.fits(r.Length()) {
			why = "there was no time for it"
		}
	}
	if why != "" {
		s.note("no burst of "+name, "%s", why)
		drop(2, why)
		return nil
	}
	s.note("a burst of "+name+" for "+spoken(r[0].Hold), "%s messages can wait after it, for about %.0f s", number(math.Ceil(max(high-most, 0)*r[0].Hold.Seconds())), wait)
	s.next += 2
	return s.startAs(closing, r)
}

// ---- Faults ----

// chaos breaks one thing after the other, at a rate with power to spare.
func (s *Fixed) chaos() plan.Timeline {
	rows := s.faults
	drop := func(n int, why string) {
		for _, x := range rows[s.next : s.next+n] {
			s.dropped[x.Row] = why
		}
		s.next += n
	}
	if s.next < len(rows) && s.best() == 0 {
		drop(len(rows)-s.next, "no rate was healthy")
	}
	if s.next >= len(rows) {
		return s.leave("everything that was planned was tried, or left out")
	}
	calm := s.with(tidy(plan.HeadroomOf(s.best(), s.fine())))
	r := plan.Timeline{remade(rows[s.next], calm), remade(rows[s.next+1], calm)}
	for i := range r {
		if rows[s.next].Fault != "" || rows[s.next].Drill != plan.NoDrill {
			r[i].Name = rows[s.next+i].Name // it says what is broken, and not how much is written
		}
	}
	switch there := equal(s.load(), calm); {
	case s.next == 0 && there:
		r = r[1:]
	case s.next > 0 && !there:
		r = append(plan.Timeline{s.toward(calm, plan.Faults, "back to the rate with power to spare")}, r...)
	}
	if s.room.Full != "" {
		drop(len(rows)-s.next, s.room.Full)
		return nil
	}
	if !s.fits(r.Length()) {
		drop(len(rows)-s.next, "there was no time for it")
		return nil
	}
	s.next += 2
	return s.startAs(closing, r)
}

// ---- The end ----

// leave begins the way back.
func (s *Fixed) leave(why string) plan.Timeline {
	s.turn(Drain, why)
	s.hurt, s.repair.on = nil, false
	s.left = s.drain.Clone()
	now := s.load()
	for len(s.left) > 1 && s.left[0].Level.Users >= now.Users {
		s.dropped[s.left[0].Row] = "there were already fewer users"
		s.left = s.left[1:]
	}
	s.left[0].Level.Sends = min(s.left[0].Level.Sends, max(now.Sends, plan.Probe))
	s.left[0].Level = staffed(s.left[0].Level)
	s.first = len(s.log)
	return s.pop()
}

// stop ends the growth of the messages. The first reason counts.
func (s *Fixed) stop(c Ceiling, why string) {
	if s.why == "" {
		s.ceiling, s.why = c, why
	}
}

// fits reports whether a step can still come before the way back.
func (s *Fixed) fits(d time.Duration) bool { return s.at+d+s.drain.Length() <= s.end }

// ---- The steps ----

func (s *Fixed) start(stages plan.Timeline) plan.Timeline { return s.startAs(growing, stages) }

func (s *Fixed) startAs(m move, stages plan.Timeline) plan.Timeline {
	s.first, s.left, s.waits = len(s.log), stages.Clone(), 0
	return s.popAs(m)
}

func (s *Fixed) pop() plan.Timeline {
	m := growing
	if s.first < len(s.log) {
		m = s.log[s.first].move
	}
	return s.popAs(m)
}

// popAs takes the next stage of the step, and those that must follow it.
func (s *Fixed) popAs(m move) plan.Timeline {
	if len(s.left) == 0 {
		s.turn(Over, "the first two users are alone again")
		return nil
	}
	n := 1
	for n < len(s.left) && s.left[n].Chained {
		n++
	}
	stages := s.left[:n:n]
	s.left = s.left[n:]
	return s.push(m, stages)
}

// push notes stages before they leave.
func (s *Fixed) push(m move, stages plan.Timeline) plan.Timeline {
	from := s.at
	s.asked = len(s.log)
	stages = stages.Clone()
	for i := range stages {
		x := &stages[i]
		x.Name = uniqueIn(s.log, x.Name)
		before := x.Level
		if t := s.running(); t != nil {
			before = t.reached()
		}
		s.log = append(s.log, &trial{Stage: *x, before: before, from: from, move: m})
		from += x.Length()
	}
	return stages
}

func uniqueIn(log []*trial, name string) string {
	for i, n := 2, name; ; i++ {
		if !slices.ContainsFunc(log, func(t *trial) bool { return t.Name == n }) {
			return n
		}
		n = fmt.Sprintf("%s_%d", name, i)
	}
}

func (s *Fixed) turn(to State, why string) {
	s.note(fmt.Sprintf("%s -> %s", s.state, to), "%s", why)
	s.state = to
}

func (s *Fixed) note(what, why string, args ...any) {
	s.notes = append(s.notes, Note{What: what, Why: fmt.Sprintf(why, args...)})
}

// State is what the search does now.
func (s *Fixed) State() State { return s.state }

func (s *Fixed) running() *trial {
	if len(s.log) == 0 {
		return nil
	}
	return s.log[len(s.log)-1]
}

func (s *Fixed) load() plan.Level {
	if t := s.running(); t != nil {
		return t.reached()
	}
	return s.waves[0].level()
}

func (s *Fixed) grows(l plan.Level) bool { return len(s.log) > 0 && more(l, s.load()) }

func (s *Fixed) trials() []*trial { return s.log }
