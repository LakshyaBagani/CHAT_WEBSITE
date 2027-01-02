package search

import (
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// ---- What the full crowd has shown ----

// counts is true for a stage that says something about a rate of the full crowd: no
// hold with few messages, no burst, and nothing that was broken on purpose.
func (s *Fixed) counts(t *trial) bool {
	switch t.Phase {
	case plan.Reference, plan.Throughput, plan.Confirmed:
		return t.Check == plan.CheckHold && t.Level.Users == s.top.Users
	}
	return false
}

// limitOf is the lowest rate that has failed in some stages, or nil. Of two failures
// at the same rate, it is the later one.
func (s *Fixed) limitOf(stages []*trial) (low *trial) {
	for _, t := range stages {
		if s.counts(t) && t.shows() && t.out.Health != Invalid && (low == nil || t.Level.Sends <= low.Level.Sends+tiny) {
			low = t
		}
	}
	return low
}

func (s *Fixed) limit() *trial { return s.limitOf(s.log) }

// passOf is the highest rate that was healthy in some stages and is below all that
// have failed, or 0.
func (s *Fixed) passOf(stages []*trial) (best float64) {
	low := s.limitOf(stages)
	for _, t := range stages {
		if s.counts(t) && t.held() && t.Level.Sends > best && (low == nil || t.Level.Sends < low.Level.Sends-tiny) {
			best = t.Level.Sends
		}
	}
	return best
}

func (s *Fixed) pass() float64 { return s.passOf(s.log) }

// held reports whether a rate was healthy, whatever else has happened at it.
func (s *Fixed) held(rate float64) bool {
	return slices.ContainsFunc(s.log, func(t *trial) bool {
		return s.counts(t) && t.held() && t.Level.Sends >= rate-tiny && t.Level.Sends <= rate+tiny
	})
}

// long is the last healthy long hold, or nil.
func (s *Fixed) long() *trial {
	low := s.limit()
	for _, t := range slices.Backward(s.log) {
		if t.Phase == plan.Confirmed && s.counts(t) && t.held() && (low == nil || t.Level.Sends < low.Level.Sends-tiny) {
			return t
		}
	}
	return nil
}

// best is the confirmed rate, or without one the highest healthy one.
func (s *Fixed) best() float64 {
	if t := s.long(); t != nil {
		return t.Level.Sends
	}
	return s.pass()
}

// ---- When nothing may grow ----

func (s *Fixed) mayWait() bool {
	return s.waits < waitsMost && s.room.Ceiling != Down && s.fits(s.settle)
}

// pause holds the load, because nothing may grow now, and then it is asked again.
func (s *Fixed) pause() plan.Timeline {
	s.waits++
	s.note("nothing may grow now", "%s", s.room.Full)
	return s.push(settling, plan.Timeline{s.extra(s.load(), "_wait", "nothing may grow: "+s.room.Full, s.settle)})
}

// ---- Repairs ----

// keep holds the load while something is repaired. The second result says that the
// run was left.
func (s *Fixed) keep() (plan.Timeline, bool) {
	if s.room.Hold == "" {
		if s.repair.on {
			s.repair.on = false
			s.note("the search goes on", "the repair is over after %s", spoken(s.at-s.repair.from))
		}
		return nil, false
	}
	if !s.repair.on {
		s.interrupt()
	}
	each := min(repairHold, max(s.settle, time.Minute))
	hold := min(each, s.repair.from+repairMost-s.at).Truncate(time.Second)
	why, ceiling := "", Down
	switch {
	case hold < each/2:
		why = "after " + spoken(repairMost) + " it is still not repaired: " + s.room.Hold
	case !s.fits(hold):
		why, ceiling = "there is no time to wait until this is repaired: "+s.room.Hold, Clock
	default:
		stages := s.push(settling, plan.Timeline{s.extra(s.repair.level, "_repair", "something is being repaired: "+s.room.Hold, hold)})
		s.running().excused = true
		return stages, false
	}
	s.stop(ceiling, why)
	if s.short == "" && s.long() == nil {
		s.short = why
	}
	return s.leave(why), true
}

// interrupt begins such a time. A step that did not come to a good end does not
// count, once: it runs again. If something breaks at this load once more, the load is
// the reason. In the part with the faults, a program that is away is no surprise.
func (s *Fixed) interrupt() {
	s.repair = repair{on: true, from: s.at, level: s.load()}
	t := s.hurt
	if t == nil {
		t = s.running()
	}
	switch {
	case t == nil || s.hurt == nil && t.whole() || s.state == Chaos:
		s.note("the load stays at "+said(plan.Reference, s.repair.level), "%s", s.room.Hold)
		return
	case s.pardonable(t):
		s.forget(t)
		s.hurt = nil
		s.note("interrupted: "+t.Name, "%s; this step does not count and will run again", s.room.Hold)
	default:
		if !s.failed(t) {
			t.out.Health, t.out.Ceiling, t.out.Why = Missed, Down, s.room.Hold
		}
		s.hurt = t
		s.note("interrupted: "+t.Name, "%s; it is the second time at this load, so the load is too much", s.room.Hold)
	}
	s.left = nil
	if s.base > 0 || s.state == Hold {
		s.repair.level = s.with(s.calmRate(t))
	} else {
		s.repair.level = s.calmer(t)
	}
}

// pardonable reports whether a failure may be forgotten: only the first one of a
// load, or the run would never end.
func (s *Fixed) pardonable(t *trial) bool {
	return !slices.ContainsFunc(s.log, func(x *trial) bool {
		return x.pardoned && x.Phase == t.Phase && equal(x.Level, t.Level)
	})
}

// forget says that a failure does not count. If it is in the step that runs, the step
// will run again.
func (s *Fixed) forget(t *trial) {
	t.pardoned, t.excused = true, true
	i := slices.Index(s.log, t)
	if i < s.first {
		return
	}
	for _, x := range s.log[s.first:] {
		x.excused = true
	}
	s.wave, s.next, s.confirms, s.left = s.saved.wave, s.saved.next, s.saved.confirms, nil
	if s.state != Settle && s.state != Recover {
		s.state = s.saved.state
	}
}

// pardon forgets a failure at a time in which something was broken: when it failed,
// nobody knew that yet.
func (s *Fixed) pardon(t *trial) bool {
	b := s.room.Broken
	if s.room.Hold != "" || b.To == 0 || t.out.From >= b.To || t.out.To <= b.From || s.state == Chaos || !s.pardonable(t) {
		return false
	}
	s.forget(t)
	s.note(t.Name+" does not count, and will run again", "something was broken then: %s", t.out.Why)
	return true
}
