package search

import (
	"fmt"
	"math"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

const (
	worthIt    = 1.05 // a load that is less above the last healthy one shows nothing new
	closeTo    = 1.10 // the limit is known well enough
	fewer      = 0.8  // of the load, for the second try of a long hold
	settleMost = 3    // the last healthy load, and two lower ones
	pausesMost = 2    // of a phase, until the room is back
	trims      = 0.1  // of a stage, if the run is a little late
	againMost  = 3    // times that the lowest load of the plan is held once more
	easesMost  = 2    // times that there are fewer messages, until the waiting work is done

	halvesInWaves = 2 // between the last healthy and the first failed load
	halvesOfPair  = 4 // while only the first two users are healthy
)

// goOn is the next step of a phase, or nothing if it is over. All phases go the
// same way: up, back after a failure, nearer to the limit, a longer hold, and
// back to the load with which it has begun.
func (s *Search) goOn(p *part) plan.Timeline {
	if p.phase == plan.Recovery {
		return p.next()
	}
	if full := s.room.Full; full != "" && (s.room.Ceiling == Money || s.room.Ceiling == Clock) {
		p.end(s.room.Ceiling, full)
		s.recovery(s.room.Ceiling, full)
		return s.part().next()
	}
	if why := s.trouble(p); why != "" {
		if stages := s.once(p, why); stages != nil {
			return stages
		}
		t := s.last()
		if stages := s.absorb(p, t, why); stages != nil {
			return stages
		}
		grew := p.move == growing
		if grew {
			p.redo(t)
		}
		p.left = nil
		s.save(p)
		stages := s.fall(p, t, why)
		if grew {
			s.forgive(p, t)
		}
		return stages
	}
	if len(p.left) == 0 {
		p.soak = dry
		s.save(p)
	}
	p.settles, p.settled = 0, 0
	if stages := s.rest(p); stages != nil {
		return stages
	}
	if p.axis() && s.spoiler(p.base, true) != nil {
		s.lose(p, "even the load with which it began was not healthy any more")
		return nil
	}
	if stages := s.rise(p); stages != nil {
		return stages
	}
	if p.move != closing && s.sunk(p) {
		s.lose(p, "the load could not go back to the one with which it began")
		return nil
	}
	for _, step := range []func(*part) plan.Timeline{s.climb, s.halve, s.nearer, s.confirm, s.back} {
		if stages := step(p); stages != nil {
			return stages
		}
	}
	return nil
}

// rest is what is left of a rung. If the load grows in it, that must be possible now:
// the room was asked before the rung began, and that can be a while ago.
func (s *Search) rest(p *part) plan.Timeline {
	now := s.load()
	if len(p.left) == 0 || !more(p.left[0].Level, now) {
		return p.next()
	}
	if s.room.Full != "" {
		stages := s.pause(p, now)
		if stages == nil {
			p.left = nil
		}
		return stages
	}
	if c, why := s.barred(p, p.left[0].Level); c != "" {
		p.end(c, why)
		p.left = nil
	}
	return p.next()
}

// barred says what forbids to go to a load now, or nothing.
func (s *Search) barred(p *part, l plan.Level) (Ceiling, string) {
	switch {
	case !more(l, s.load()):
		return "", ""
	case s.room.Full != "":
		return s.room.Ceiling, s.room.Full
	}
	_, c, why := s.fit(p.phase, l)
	return c, why
}

// next are the stages of the rung that come now: one, and those that must follow
// it without a decision.
func (p *part) next() plan.Timeline {
	if len(p.left) == 0 {
		return nil
	}
	n := 1
	for n < len(p.left) && p.left[n].Chained {
		n++
	}
	stages := p.left[:n:n]
	p.left = p.left[n:]
	return stages
}

func (p *part) start(m move, r rung) plan.Timeline {
	p.move, p.rung, p.left = m, r, r.Timeline
	return p.next()
}

// trouble says why the load that runs now is not good, or "". An outcome that was
// corrected later can also be the reason.
func (s *Search) trouble(p *part) string {
	t := s.last()
	if t == nil {
		return ""
	}
	if t.watched() {
		return t.Name + " was ended early " + t.out.Why // or there would be the stage behind it
	}
	if !t.healthy() {
		return t.Name + ": " + t.out.Why
	}
	before := s.spoiler(t.reached(), true)
	if before == nil && p.move == growing {
		before = s.failure(p)
	}
	if before != nil && !(p.phase == plan.Combined && before == p.wall) {
		return "after all, " + before.Name + " was not healthy: " + before.out.Why
	}
	return ""
}

// once holds the lowest load of the plan once more if it was not healthy. There is
// nothing below it, and it has so few messages that two slow ones decide: those of
// a cold backend are slow at first. What has failed does not count then, and the
// phase gets the time back.
func (s *Search) once(p *part, why string) plan.Timeline {
	lowest, t, hold := s.table.row(1).Level, s.last(), s.table.settle
	if p.phase != plan.Rising || p.excuses == againMost || t.Ramp > 0 || !covers(lowest, t.reached()) || s.at+hold > s.end() {
		return nil
	}
	p.excuses++
	for _, x := range s.log {
		if x.shows() && covers(lowest, x.reached()) {
			x.excused = true
		}
	}
	p.left = nil
	s.save(p)
	s.lengthen(p, hold)
	s.note("once more: "+said(p.phase, lowest), "%s; there is no lower load, and a cold backend is slow at first (%d of %d)", why, p.excuses, againMost)
	return plan.Timeline{{
		Name: plan.StageName(p.phase, lowest, "_once_more"), Phase: p.phase, Purpose: "the lowest load once more, after a failure",
		Level: lowest, Hold: hold, Check: plan.CheckLate,
	}}
}

// absorb waits until the work is done that a burst, or a load that was too much, has
// left behind. Until then a load that was healthy before does not fail: with little
// power to spare, this takes longer than a hold. Behind a burst the load goes on for
// at most ten minutes, because its result says how long this takes. Then, and
// always behind a failure, there are fewer messages for a while. After that the
// load must be healthy. If something breaks, this is no matter of time.
func (s *Search) absorb(p *part, t *trial, why string) plan.Timeline {
	settle := s.table.settle
	stage := func(l plan.Level, what, purpose string, hold time.Duration) plan.Stage {
		return plan.Stage{Name: plan.StageName(p.phase, l, what), Phase: p.phase, Purpose: purpose, Level: l, Hold: hold, Check: plan.CheckLate}
	}
	ease := func(l plan.Level) plan.Timeline {
		return plan.Timeline{stage(l, "_ease", "fewer messages, until the waiting work is done", settle)}
	}
	next, stages := eased, plan.Timeline(nil)
	switch {
	case t.healthy() || t.ceiling() == Down:
		return nil
	case p.soak == eased:
		if !plan.Named(t.Name, "_ease") || p.eases == easesMost {
			return nil
		}
		stages = append(ease(t.Level), p.left...)
	case t.Chained || p.soak == held:
		if t.Chained {
			p.soaked = 0
		}
		p.soaked += t.Hold
		if hold := min(settle, settle*5/2-p.soaked); hold >= settle/2 {
			next, stages = held, plan.Timeline{stage(t.Level, "_recover", "the load behind the burst, until the waiting work is done", hold)}
		}
	case !plan.Named(t.Name, "_settle"):
		return nil
	}
	if stages == nil {
		less := t.Level
		less.Sends = max(rounded(less.Sends/2), plan.Probe)
		if less = staffed(less); !more(t.Level, less) {
			return nil
		}
		p.eases, p.waiting = 0, t.Level
		stages = append(ease(less), s.step(p.phase, less, t.Level, "the same load once more, now that no work waits").Timeline...)
	}
	if c, _ := s.barred(p, stages[0].Level); c != "" || s.at+stages.Length()+s.wayBack(p, stages[len(stages)-1].Level) > s.end() {
		return nil
	}
	t.excused = true
	s.lengthen(p, stages.Length())
	s.note("work can still wait, so the run goes on with "+said(p.phase, stages[0].Level), "%s", why)
	if next == eased {
		p.eases++
	}
	p.soak, p.left = next, stages
	s.save(p) // if this is interrupted, it comes again
	return p.next()
}

// forgive forgets a failure of the load tool. The run goes back, and then the step
// runs again. A second failure at this load ends the growth.
func (s *Search) forgive(p *part, t *trial) {
	if s.part() != p || !t.known || t.excused || t.out.Health != Invalid || t.Chained || p.long || !s.pardonable(t) {
		return
	}
	t.excused, t.pardoned = true, true
	s.lengthen(p, s.at-t.from+s.table.settle)
	s.note(t.Name+" will run again, once", "the load tool has failed, and that says nothing about the backend: %s", t.out.Why)
}

// sunk is true for an axis that is below the load with which it has begun, and not
// only on the way to it.
func (s *Search) sunk(p *part) bool {
	begins := len(p.todo) > 0 && equal(p.todo[0].level(), p.base)
	return p.axis() && !begins && !covers(s.load(), p.base)
}

// rise goes back to the best healthy load, or at least to the one with which an axis
// has begun. The run can be below it if something was broken, or if an outcome was
// corrected. As long as the plan has higher steps, they do the same; only a burst
// must begin at its own load.
func (s *Search) rise(p *part) plan.Timeline {
	if p.move == closing || !p.axis() && p.phase != plan.Rising {
		return nil
	}
	now, to := s.load(), p.base
	best, ok := s.best(p)
	burst := len(p.todo) > 0 && p.todo[0].burst()
	var r rung
	m := growing
	switch {
	case ok && (burst || s.failure(p) != nil) && bigger(best, now) && covers(best, p.base):
		m, to = settling, best
		r = s.step(p.phase, now, best, "the best healthy load, to which the run has not come back yet")
	case s.sunk(p):
		r = s.start(p)
	default:
		return nil
	}
	if s.room.Full != "" {
		return s.pause(p, now)
	}
	if c, _ := s.barred(p, to); c != "" || s.at+r.length()+s.wayBack(p, to) > s.latest(p) {
		return nil
	}
	s.lengthen(p, r.length())
	s.note("back to "+said(p.phase, to), "it is healthy after all")
	return p.start(m, r)
}

// fall goes back to the last healthy load at once. If that is not healthy any
// more, the next call goes to the one below it.
func (s *Search) fall(p *part, t *trial, why string) plan.Timeline {
	s.tellFailed(p, t)
	p.near = p.near || p.move == nearing
	if p.move != closing {
		p.move = settling
	}
	hold := min(s.table.settle, s.table.settle*5/2-p.settled)
	if p.settles == settleMost || hold < s.table.settle/2 {
		return s.giveUp(p, s.ceilingOf(p), fmt.Sprintf("no load was healthy again after %s", why))
	}
	l, ok := s.less(p, t)
	if !ok {
		from := *t
		if c, _ := s.barred(p, p.waiting); c == "" && plan.Named(t.Name, "_ease") {
			from.Level, from.before, from.out.Level = p.waiting, p.waiting, p.waiting // that is too much as well
		}
		l, ok = s.below(p, &from)
	}
	if !ok {
		return s.giveUp(p, s.ceilingOf(p), "there is no healthy load below the one that has failed: "+why)
	}
	if now := s.load(); s.running().excused && more(l, now) {
		l = now // a repair was at a lower load, and this is no time to grow
	}
	if p.axis() && s.at+hold+s.wayBack(p, l) > s.latest(p) && covers(l, p.base) && s.spoiler(p.base, true) == nil {
		l, p.move = p.base, closing
		p.short = "there was only time for the way back"
		s.note("no small steps and no longer hold", "there is only time for the way back")
	}
	if s.at+hold > s.end() {
		return s.giveUp(p, s.ceilingOf(p), "there is no time to look for a healthy load: "+why)
	}
	p.settles++
	p.settled += hold
	s.note("back to "+said(p.phase, l), "%s", why)
	return plan.Timeline{{
		Name: plan.StageName(p.phase, l, "_settle"), Phase: p.phase, Purpose: "the last healthy load, after a failure",
		Level: l, Hold: hold, Check: plan.CheckLate,
	}}
}

// less is the load for the second try of the long hold of a smaller crowd. After
// it, the hold itself comes as the confirmation.
func (s *Search) less(p *part, t *trial) (plan.Level, bool) {
	if !p.long || p.again || t.Phase != plan.Reference || t.Hold == 0 {
		return plan.Level{}, false
	}
	p.again, p.long, p.halved = true, false, halvesInWaves
	l := scaled(t.Level, fewer)
	return l, l.Users > 2 && s.spoiler(l, true) == nil
}

// redo puts the rung back that was not healthy: if its outcome is corrected later,
// the phase goes on with it. After a burst or on the way down, there is nothing to
// try again.
func (p *part) redo(t *trial) {
	down := t.Ramp > 0 && !more(t.Level, t.before)
	if p.rung.Timeline == nil || p.rung.burst() || t.healthy() || down {
		return
	}
	if len(p.todo) > 0 && equal(p.todo[0].level(), p.rung.level()) {
		return // since before a repair
	}
	p.todo = append([]rung{p.rung}, p.todo...)
}

// giveUp ends the phase and all that would come after it, but not the way back.
func (s *Search) giveUp(p *part, ceiling Ceiling, why string) plan.Timeline {
	p.lost = true
	p.end(ceiling, why)
	s.recovery(ceiling, why)
	return s.part().next()
}

// ceilingOf is what the failure of a phase says about its limit.
func (s *Search) ceilingOf(p *part) Ceiling {
	if t := s.failure(p); t != nil {
		return t.ceiling()
	}
	return Clock
}

// lose ends an axis that cannot go back to its first load. The next one begins with
// the load that is healthy now.
func (s *Search) lose(p *part, why string) {
	p.lost = true
	s.reference = s.load()
	s.note(title(p.phase)+" is over", "%s; the next part begins with %s", why, said(plan.Reference, s.reference))
}

// climb takes the next rung.
func (s *Search) climb(p *part) plan.Timeline {
	if p.move == closing || p.why != "" || s.failure(p) != nil {
		return nil
	}
	for len(p.todo) > 0 {
		r := p.todo[0]
		if now := s.load(); bigger(r.level(), now) && !r.burst() {
			p.from, p.aim = now, r.level()
		}
		r, wait := s.guard(p, r)
		if wait != nil {
			return wait
		}
		if p.why != "" && r.Timeline == nil {
			return nil // there is no more growth
		}
		p.todo = p.todo[min(1, len(p.todo)):]
		if r.Timeline != nil {
			return p.start(growing, r)
		}
	}
	if p.beyond != "" && p.why == "" {
		s.note("no more growth", "%s", p.beyondWhy)
	}
	p.end(p.beyond, p.beyondWhy)
	return nil
}

// guard asks whether a rung is possible now. It gives it back, maybe with less
// load, or nothing. The second result is a pause.
func (s *Search) guard(p *part, r rung) (rung, plan.Timeline) {
	now := s.load()
	if more(r.level(), now) && s.room.Full != "" {
		return rung{}, s.pause(p, now)
	}
	if r.burst() {
		return s.guardBurst(p, r, now), nil
	}
	if more(r.level(), now) {
		if r = s.guardLoad(p, r); r.Timeline == nil {
			return r, nil
		}
	}
	return s.guardTime(p, r, more(r.level(), now)), nil
}

// guardBurst lowers a burst to what the workers can write. It must be a burst: if
// the run had to go back before, it is not at the load that belongs to it.
func (s *Search) guardBurst(p *part, r rung, now plan.Level) rung {
	if after := r.Timeline[len(r.Timeline)-1].Level; !equal(after, now) {
		why := "the run is not at " + said(p.phase, after) + ", so there is no burst from there"
		s.note("no burst", "%s", why)
		p.drop(r, why)
		return rung{}
	}
	if most := s.room.Sends; most > 0 && r.level().Sends > most {
		if most < now.Sends*worthIt {
			why := fmt.Sprintf("the workers can only write %s messages/s, so there is no burst", number(most))
			s.note("no burst", "%s", why)
			p.drop(r, why)
			return rung{}
		}
		l := now
		l.Sends = roundedDown(most)
		p.drop(r, fmt.Sprintf("the workers can only write %s messages/s, so this burst is smaller", number(most)))
		first := r.at(staffed(l))
		first.Timeline = append(first.Timeline[:1:1], r.Timeline[1:]...)
		r = first
	}
	return s.guardTime(p, r, false)
}

// guardLoad lowers a rung to the room, or ends the growth.
func (s *Search) guardLoad(p *part, r rung) rung {
	l, ceiling, why := s.fit(p.phase, r.level())
	best := p.base
	if x, ok := s.best(p); ok {
		best = x
	}
	if ceiling != "" && growth(best, l) < worthIt && !p.long {
		s.note("no more growth", "%s", why)
		p.end(ceiling, why)
		return rung{}
	}
	if t := s.spoiler(l, true); t != nil {
		p.wall = t
		p.end("", fmt.Sprintf("%s has already failed: %s", said(plan.Reference, t.reached()), t.out.Why))
		s.note("no more growth", "%s", p.why)
		return rung{}
	}
	if !equal(l, r.level()) {
		s.note("less than planned: "+said(p.phase, l), "%s", why)
		p.drop(r, why)
		r = r.at(l)
	}
	if ceiling != "" {
		p.end(ceiling, why)
	}
	return r
}

// guardTime shortens the end of a rung if the run is a little late. If that is not
// enough, there is no rung.
func (s *Search) guardTime(p *part, r rung, grows bool) rung {
	late := s.at + r.length() + s.wayBack(p, r.level()) - p.until
	if late <= 0 {
		return r
	}
	late = time.Duration(math.Ceil(late.Seconds())) * time.Second
	t := r.Timeline.Clone()
	end := &t[len(t)-1]
	spare := time.Duration(trims * float64(end.Length()))
	if grows && end.Hold > s.table.settle {
		spare = max(spare, end.Hold-s.table.settle)
	}
	if late <= spare {
		if end.Hold > 0 {
			end.Hold -= late
		} else {
			end.Ramp -= late
		}
		return rung{t}
	}
	why := "there is no time for " + r.Timeline[0].Name
	if grows {
		p.end(Clock, why)
	} else {
		p.drop(r, why)
	}
	s.note("a step is left out", "%s", why)
	return rung{}
}

// pause holds the load, because nothing may grow now, and asks again after it: a
// number can be bad for a moment. What was not repaired stays so.
func (s *Search) pause(p *part, now plan.Level) plan.Timeline {
	p.pauses++
	if p.pauses > pausesMost || p.axis() && s.room.Ceiling == Down || s.at+s.table.settle+s.wayBack(p, now) > max(p.until, s.reserve(p)) {
		p.end(s.room.Ceiling, s.room.Full)
		return nil
	}
	s.lengthen(p, s.table.settle)
	s.note("nothing may grow now", "%s", s.room.Full)
	return plan.Timeline{{
		Name: plan.StageName(p.phase, now, "_wait"), Phase: p.phase, Purpose: "nothing may grow: " + s.room.Full,
		Level: now, Hold: s.table.settle, Check: plan.CheckLate,
	}}
}

// fit lowers a load to what the servers and the workers can take. The ceiling is
// empty if it fits. If only the calls of the last axis do not fit, there are just
// fewer of them: users and messages can still grow.
func (s *Search) fit(phase plan.Phase, l plan.Level) (plan.Level, Ceiling, string) {
	part, ceiling, why := 1.0, Ceiling(""), ""
	limit := func(want, most float64, c Ceiling, text string) {
		if most > 0 && want > most && most/want < part {
			part, ceiling, why = most/want, c, fmt.Sprintf(text, number(most))
		}
	}
	limit(float64(l.Users), float64(s.room.Users), Setting, "the servers and the workers take no more than %s connections")
	limit(l.Sends, s.room.Sends, Tool, "the workers can write no more than %s messages/s")
	calls := "the workers can hold no more than %s calls"
	if most := s.room.Calls; phase == plan.Combined && most > 0 && l.PairCalls > most {
		l.PairCalls = most
		if ceiling == "" {
			return l, "", fmt.Sprintf(calls, number(float64(most)))
		}
	}
	limit(float64(l.PairCalls), float64(s.room.Calls), Tool, calls)
	if ceiling == "" {
		return l, "", ""
	}
	switch phase {
	case plan.Throughput:
		if s.room.Sends > 0 {
			l.Sends = min(l.Sends, roundedDown(s.room.Sends))
		}
		return staffed(l), ceiling, why
	case plan.Connections:
		if s.room.Users > 0 {
			l.Users = min(l.Users, int(roundedDown(float64(s.room.Users))))
		}
		return l, ceiling, why
	case plan.Combined:
		if s.room.Users > 0 {
			l.Users = min(l.Users, int(roundedDown(float64(s.room.Users))))
		}
		if s.room.Sends > 0 {
			l.Sends = min(l.Sends, roundedDown(s.room.Sends))
		}
		return staffed(l), ceiling, why
	default:
		l.Users, l.Sends = int(roundedDown(float64(l.Users)*part)), max(roundedDown(l.Sends*part), plan.Probe)
		l.PairCalls, l.GroupRooms = int(float64(l.PairCalls)*part), int(float64(l.GroupRooms)*part)
		return staffed(l), ceiling, why
	}
}

// halve looks between the last healthy load and the first failed one, while
// everything grows together. An axis has small steps for that.
func (s *Search) halve(p *part) plan.Timeline {
	t := s.failure(p)
	if t == nil || t.out.Health == Invalid || p.move == closing || p.long || p.axis() || !limits(t.ceiling()) {
		return nil
	}
	low, high := s.load(), t.reached()
	middle := between(low, high)
	far := growth(low, high)
	pair := low.Users <= 2 && p.halves < halvesOfPair
	switch _, over, _ := s.fit(p.phase, middle); {
	case far <= closeTo, !pair && p.halved >= halvesInWaves, !bigger(middle, low), !bigger(high, middle), over != "":
		return nil
	case s.room.Full != "":
		return s.pause(p, low)
	}
	r := s.step(p.phase, low, middle, "between the last healthy load and the first failed one")
	if s.at+r.length()+s.wayBack(p, middle) > s.latest(p) {
		s.note("no closer look at the limit", "there is no time for it")
		return nil
	}
	if pair {
		p.halves++
	} else {
		p.halved++
	}
	s.note("a closer look: "+said(p.phase, middle), "%s was healthy, and %s was not", said(p.phase, low), said(p.phase, high))
	return p.start(halving, r)
}

// limits is true for a ceiling that has to do with the load.
func limits(c Ceiling) bool { return c == Goal || c == Down || c == Setting }

// ceiling of a failure.
func (t *trial) ceiling() Ceiling {
	switch {
	case t.out.Health == Invalid:
		return Tool
	case t.out.Ceiling == "":
		return Goal
	default:
		return t.out.Ceiling
	}
}

// step is a rung that the plan does not have, with the lengths of the phase.
func (s *Search) step(phase plan.Phase, from, to plan.Level, purpose string) rung {
	ramp, hold := s.table.row(joinRamp), s.table.row(waveHold)
	switch phase {
	case plan.Throughput:
		ramp, hold = s.table.row(fasterRamp), s.table.row(fasterHold)
	case plan.Connections:
		hold = s.table.row(joinHold)
	case plan.Combined:
		hold = s.table.row(togetherHold)
	}
	return rung{plan.Timeline{
		{Name: plan.StageName(phase, to, "_ramp"), Phase: phase, Level: to, Ramp: s.table.ramp(ramp.Ramp, from, to), Purpose: purpose},
		{Name: plan.StageName(phase, to, ""), Phase: phase, Level: to, Hold: hold.Hold, Purpose: purpose},
	}}
}

// confirm holds the best healthy load for longer, as long as there is time. A few
// minutes are only a first look.
func (s *Search) confirm(p *part) plan.Timeline {
	if p.move == closing || p.long || p.phase == plan.Rising || s.room.Full != "" && !p.axis() {
		return nil
	}
	now := s.load()
	if s.room.Full != "" {
		return s.pause(p, now)
	}
	best, ok := s.best(p)
	if !ok || !equal(best, now) || p.phase == plan.Reference && s.failure(p) == nil && p.why == "" {
		return nil
	}
	hold := min(s.table.long, s.latest(p)-s.at-s.wayBack(p, now)).Truncate(time.Second)
	_, held := s.stretch(p, now)
	if hold < s.table.settle && held < s.table.enough && s.limited(p) {
		p.short = "there was no time to hold it for longer"
	}
	if hold < s.table.settle || held >= hold {
		return nil
	}
	if hold < s.table.enough {
		p.short = "there was only time for " + spoken(hold) + " more"
	}
	p.move, p.long = closing, p.phase == plan.Reference
	stage := plan.Stage{Name: plan.StageName(p.phase, now, "_confirm"), Phase: p.phase, Level: now, Hold: hold, Purpose: "the best healthy load for longer"}
	if x := s.table.row(confirmPeople); x.Phase == p.phase && x.Hold == hold && equal(x.Level, now) {
		stage = x
	}
	s.note("hold "+said(p.phase, now)+" for "+spoken(hold), "it is the highest healthy load")
	return plan.Timeline{stage}
}

// back returns to the load with which an axis has begun.
func (s *Search) back(p *part) plan.Timeline {
	s.tellHeld(p)
	now := s.load()
	if !p.axis() || p.phase == plan.Combined || equal(now, p.base) && equal(s.last().reached(), p.base) {
		return nil // after a repair, it can be there without a look at this load
	}
	if c, why := s.barred(p, p.base); c != "" {
		s.lose(p, "the load cannot go back to the one with which it began: "+why)
		return nil
	}
	r := s.returning(p, now)
	if s.at+r.length() > s.end() {
		return nil // a repair has used the time for it; the run ends soon
	}
	return p.start(closing, r)
}

func (s *Search) returning(p *part, from plan.Level) rung {
	rows := []plan.Stage{s.table.row(leaveRamp)}
	if p.phase == plan.Throughput {
		rows = []plan.Stage{s.table.row(slowerRamp), s.table.row(slowerHold)}
	}
	var r rung
	for _, x := range rows {
		x = remade(x, p.base)
		if x.Ramp > 0 {
			x.Ramp = s.table.ramp(x.Ramp, from, p.base)
		}
		if x.Row == 0 {
			x.Name = plan.StageName(p.phase, p.base, map[bool]string{true: "_back", false: "_gate"}[x.Ramp > 0])
		}
		r.Timeline = append(r.Timeline, x)
	}
	return r
}

// wayBack is how long an axis needs from a load to the one with which it began.
func (s *Search) wayBack(p *part, from plan.Level) time.Duration {
	if !p.axis() || p.phase == plan.Combined || equal(from, p.base) {
		return 0
	}
	return s.returning(p, from).length()
}
