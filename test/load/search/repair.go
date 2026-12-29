package search

import (
	"maps"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

const (
	repairMost = 10 * time.Minute // then the search gives up
	repairHold = 2 * time.Minute  // until it asks again; less if the settling is short
)

// repair is a time in which the load stays as it is, because something is being
// repaired.
type repair struct {
	on    bool
	from  time.Duration
	since time.Duration // when the step began that was interrupted
	level plan.Level
}

// keep holds a healthy load while something is repaired, or gives nothing if the
// search can go on. What the interrupted step and these holds show does not count.
func (s *Search) keep() plan.Timeline {
	p := s.part()
	if s.room.Hold == "" {
		s.resume(p)
		return nil
	}
	if p == nil {
		s.waves()
		p = s.part()
	}
	if p.phase == plan.Recovery {
		return nil // there is nothing better to do than to go back
	}
	if !s.repair.on {
		s.interrupt(p)
	}
	if s.room.Full != "" && (s.room.Ceiling == Money || s.room.Ceiling == Clock) {
		return nil
	}
	each := min(repairHold, max(s.table.settle, time.Minute))
	hold := min(each, s.repair.from+repairMost-s.at).Truncate(time.Second)
	why, ceiling := "", Down
	switch {
	case hold < each/2:
		why = "after " + spoken(repairMost) + " it is still not repaired: " + s.room.Hold
	case s.at+hold > s.end():
		why, ceiling = "there is no time to wait until this is repaired: "+s.room.Hold, Clock
	default:
		return plan.Timeline{{
			Name: plan.StageName(p.phase, s.repair.level, "_repair"), Phase: p.phase, Purpose: "something is being repaired: " + s.room.Hold,
			Level: s.repair.level, Hold: hold, Check: plan.CheckLate,
		}}
	}
	p.left = nil
	p.end(ceiling, why)
	s.recovery(ceiling, why)
	return nil
}

// interrupt begins such a time. A step that did not come to a good end is
// forgotten: it will run again from its start. If something breaks at this load once
// more, the load is the reason.
func (s *Search) interrupt(p *part) {
	s.repair = repair{on: true, from: s.at, since: s.at, level: s.load()}
	t := s.running()
	if t == nil || t.whole() {
		p.repaired = true
		s.note("the load stays at "+said(plan.Reference, s.repair.level), "%s", s.room.Hold)
		return
	}
	at := *t
	at.before = s.table.row(1).Level
	if p.first > 0 {
		at.before = s.log[p.first-1].reached()
	}
	s.repair.since = s.log[p.first].from
	again := s.pardonable(t)
	t.pardoned = true
	if again {
		s.undo(p)
	} else {
		p.left, p.repaired = nil, true
	}
	l, ok := s.below(p, &at)
	if !ok {
		l = s.table.row(1).Level
	}
	s.repair.level = l
	if !again {
		s.note("the load stays at "+said(plan.Reference, l), "%s; it is the second time at the load of %s, so that load is too much", s.room.Hold, t.Name)
		return
	}
	s.note("interrupted: "+t.Name+"; the load stays at "+said(plan.Reference, l), "%s; this step does not count and will run again", s.room.Hold)
}

// pardonable reports whether a failure may be forgotten: only the first one of a
// load, or the run would never end.
func (s *Search) pardonable(t *trial) bool {
	return !slices.ContainsFunc(s.log, func(x *trial) bool {
		return x != t && x.pardoned && x.Phase == t.Phase && equal(x.Level, t.Level)
	})
}

// pardon forgets a step that has failed while something was broken. When it failed,
// nobody knew that yet: it takes some seconds until a repair begins. Meanwhile the
// run has gone back, so it can be the step before the last one.
func (s *Search) pardon() {
	p, b := s.part(), s.room.Broken
	if p == nil || p.done || p.phase == plan.Recovery || p.saved == nil || b.To == 0 || s.repair.on {
		return
	}
	first := func(stages []*trial) *trial {
		i := slices.IndexFunc(stages, func(t *trial) bool {
			return t.shows() && t.out.From < b.To && t.out.To > b.From && s.pardonable(t)
		})
		if i < 0 {
			return nil
		}
		return stages[i]
	}
	if s.room.Hold == "" { // or the step is interrupted
		if t := first(s.log[p.first:]); t != nil {
			s.forget(p, t)
			from := s.log[p.first].from
			s.undo(p)
			s.lengthen(p, s.at-from)
			return
		}
	}
	if p.saved.saved == nil {
		return
	}
	now, before := p.first, p.saved.first
	t := first(s.log[before:now])
	if t == nil {
		return
	}
	s.forget(p, t)
	for _, x := range s.log[before:now] {
		x.excused = true
	}
	*p = *p.saved.saved
	since := s.at
	if s.room.Hold != "" && !s.running().whole() {
		since = s.log[now].from // the rest comes back after the repair
	}
	s.lengthen(p, since-s.log[before].from)
	s.save(p)
	p.first = now
}

func (s *Search) forget(p *part, t *trial) {
	t.pardoned = true
	s.note(t.Name+" does not count, and will run again", "something was broken then: %s", t.out.Why)
}

// lengthen gives a phase time back that it has lost, as far as there is extra time.
func (s *Search) lengthen(p *part, by time.Duration) {
	p.repaired = true
	p.until = max(p.until, min(p.until+by, s.reserve(p)))
}

// undo forgets the last step of a phase, and what it has shown.
func (s *Search) undo(p *part) {
	for _, x := range s.log[p.first:] {
		x.excused = true
	}
	*p = *p.saved
	p.repaired = true
}

// resume goes on after a repair. The phase gets back the time that it has lost,
// as far as there is extra time. If that is not enough for the rest of a step,
// the search decides anew.
func (s *Search) resume(p *part) {
	if !s.repair.on {
		return
	}
	s.repair.on = false
	if p.phase == plan.Recovery {
		return
	}
	s.lengthen(p, s.at-s.repair.since)
	s.note("the search goes on", "the repair is over after %s", spoken(s.at-s.repair.from))
	end := p.until
	if p.move != growing {
		end = s.latest(p)
	}
	if len(p.left) > 0 && s.at+p.left.Length()+s.wayBack(p, p.left[0].Level) > end {
		s.undo(p)
	}
}

// save keeps what a phase was before its next step, and before the last one.
func (s *Search) save(p *part) {
	old := *p
	if old.saved != nil {
		before := *old.saved
		before.saved = nil
		old.saved = &before
	}
	old.todo, old.dropped = slices.Clone(p.todo), maps.Clone(p.dropped)
	p.saved, p.first = &old, len(s.log)
}
