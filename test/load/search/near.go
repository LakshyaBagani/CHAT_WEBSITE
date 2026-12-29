package search

import (
	"fmt"
	"math"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// smaller is how many small steps make one of the plan.
const smaller = 10

// nearer goes from the last healthy load of an axis towards the first failed one,
// in small steps with the whole hold of the axis. Before the first of them, the
// healthy load is held once more, judged from its start.
func (s *Search) nearer(p *part) plan.Timeline {
	t := s.failure(p)
	if t == nil || !p.axis() || p.move == closing || p.near {
		return nil
	}
	p.near = true // if nothing speaks against another step, this is taken back
	now := s.load()
	if c := t.ceiling(); c != Goal && c != Down {
		s.note("no small steps", "%s is no limit of the backend: %s", c, t.out.Why)
		return nil
	}
	if s.room.Full != "" {
		stages := s.pause(p, now)
		p.near = stages == nil
		return stages
	}
	if p.move != nearing {
		p.small = s.smallStep(p)
	}
	next, ok := s.next(p, now, t.reached())
	if !ok {
		s.note("no more small steps", "%s was healthy, and the next small step would reach a load that has failed (%s) or that is not possible", said(p.phase, now), said(p.phase, t.reached()))
		return nil
	}
	if fits, c, why := s.fit(p.phase, next); c != "" {
		s.note("no more small steps", "%s", why)
		return nil
	} else if next = fits; !bigger(next, now) {
		return nil
	}
	r := s.step(p.phase, now, next, "a small step towards the first failed load")
	again := s.again(p, now)
	need := again.Length() + r.length() + s.table.settle + s.table.enough + s.wayBack(p, next)
	if s.at+need > s.latest(p) {
		s.note("no more small steps", "there is no time for %s, and after it for the way back and for holding the best load for %s", said(p.phase, next), spoken(s.table.enough))
		return nil
	}
	p.near = false
	if again != nil {
		p.move = settling
		s.note("hold "+said(p.phase, now)+" once more", "it is judged from its start; then small steps of %s follow", grown(p.phase, p.small))
		return again
	}
	s.note("a small step to "+said(p.phase, next), "%s was healthy, and %s was not", said(p.phase, now), said(p.phase, t.reached()))
	return p.start(nearing, r)
}

// again is one more hold of a load, or nothing if it has just had a whole one.
func (s *Search) again(p *part, now plan.Level) plan.Timeline {
	hold := s.step(p.phase, now, now, "the last healthy load once more, before the small steps").Timeline[1]
	if t := s.last(); t.Check == plan.CheckHold && t.Hold >= hold.Hold && equal(t.Level, now) {
		return nil
	}
	hold.Name = plan.StageName(p.phase, now, "_again")
	return plan.Timeline{hold}
}

// smallStep is a tenth of a step of the plan. With a smaller crowd it is less in
// proportion, and the steps to more users alone are those of its own ladder.
func (s *Search) smallStep(p *part) (l plan.Level) {
	planned := s.table.planned
	if p.phase != plan.Connections {
		more := s.table.row(fasterRamp).Level.Sends - planned.Sends
		l.Sends = rounded(more / smaller * p.base.Sends / planned.Sends)
	}
	switch {
	case p.phase == plan.Throughput:
		return l
	case p.phase == plan.Connections && p.base.Users != planned.Users:
		l.Users = p.aim.Users - p.from.Users
	default:
		l.Users = s.table.row(joinRamp).Level.Users - planned.Users
	}
	users := float64(l.Users) / smaller
	if p.phase == plan.Combined {
		users *= float64(p.base.Users) / float64(planned.Users)
	}
	l.Users = max(int(math.Round(rounded(users))), 1)
	return l
}

// next is one small step above a load. Each part of it stays below what has
// failed. If one part is already above that, because the failure was in another
// phase, it grows as far as in the next step of the plan. The second result is
// false if nothing can grow any more.
func (s *Search) next(p *part, now, failed plan.Level) (plan.Level, bool) {
	grow := func(now, by, failed, aim, most float64) float64 {
		to := math.Round(1000*(now+by)) / 1000
		switch {
		case now >= failed-tiny:
			to = min(to, aim)
		case to >= failed-tiny:
			return now
		}
		return max(min(to, most), now)
	}
	l := now
	l.Users = int(grow(float64(now.Users), float64(p.small.Users), float64(failed.Users), float64(p.aim.Users), float64(p.most.Users)))
	l.Sends = grow(now.Sends, p.small.Sends, failed.Sends, p.aim.Sends, p.most.Sends)
	switch p.phase {
	case plan.Throughput:
		l.Users = now.Users
	case plan.Connections:
		l.Sends, l.Active = now.Sends, now.Crowd()
	default:
		if all := failed.Users - now.Users; all > 0 && failed.PairCalls > now.PairCalls {
			l.PairCalls += (failed.PairCalls - now.PairCalls) * (l.Users - now.Users) / all
		}
	}
	if p.phase != plan.Connections {
		l = staffed(l)
	}
	return l, bigger(l, now) && s.spoiler(l, true) == nil
}

// canNear reports whether an axis can begin with small steps, although its first
// step of the plan has already failed in another phase.
func (s *Search) canNear(p *part, first plan.Level, t *trial) bool {
	if t.out.Health == Invalid || !limits(t.ceiling()) {
		return false
	}
	p.from, p.aim = p.base, first
	p.small = s.smallStep(p)
	_, ok := s.next(p, p.base, t.reached())
	p.small = plan.Level{}
	return ok
}

// limited reports whether something has ended the growth of a phase before the
// highest planned load.
func (s *Search) limited(p *part) bool { return p.why != "" || s.failure(p) != nil }

// latest is when a phase must be over. If the run is ahead of the plan, because
// something has failed early, this is when the phase ends in the plan. That time,
// and the extra time, is for a closer look at the limit and for longer holds, but
// not for more growth.
func (s *Search) latest(p *part) time.Duration {
	end := max(p.until, s.table.end(p.phase))
	if s.limited(p) {
		end = max(end, s.reserve(p))
	}
	return end
}

// reserve is when a phase must be over if it needs all of the extra time that it
// may have: half of it until the messages are done, and then what is left. Those
// that come later always keep the time of their own rows.
func (s *Search) reserve(p *part) time.Duration {
	extra := s.extra
	if joint(p.phase) || p.phase == plan.Throughput {
		extra /= 2
	}
	return min(s.table.end(p.phase), s.table.last) + extra.Truncate(time.Second)
}

// end is when the way back begins at the latest. If nothing went wrong, there is
// no reason to be later than in the plan.
func (s *Search) end() time.Duration {
	for _, p := range s.parts {
		if p.repaired || s.limited(p) {
			return s.table.last + s.extra.Truncate(time.Second)
		}
	}
	return s.table.last
}

// tellFailed notes a load of an axis that was too much.
func (s *Search) tellFailed(p *part, t *trial) {
	what := said(p.phase, t.reached())
	switch {
	case !p.axis() || !t.shows() || t.told:
	case t.out.Health == Invalid:
		s.note("the load tool has failed at "+what, "this says nothing about the backend: %s", t.out.Why)
	case p.move == growing:
		s.note("the first failure of this part: "+what, "%s", t.out.Why)
	case p.move == nearing:
		s.note("a small step has failed: "+what, "%s", t.out.Why)
	}
	t.told = true
	if p.move == closing && t.shows() && t.Hold > 0 {
		p.short = "it did not stay healthy when " + what + " was held for longer"
	}
}

// tellHeld notes whether the best load of an axis was held for long enough, once
// there is no more growth.
func (s *Search) tellHeld(p *part) {
	if p.told || !p.axis() || !s.limited(p) || !s.ran(p.phase) {
		return
	}
	p.told = true
	l, ok := s.result(p)
	if !ok {
		return
	}
	if why := s.incomplete(p); why != "" {
		s.note("confirmation incomplete: "+said(p.phase, l), "%s", why)
		return
	}
	stages, held := s.stretch(p, l)
	if s.log[stages[0]].Phase != p.phase {
		s.note("confirmed: "+said(p.phase, l), "it was already healthy for %s without a break before this part began", spoken(held))
		return
	}
	s.note("confirmed: "+said(p.phase, l), "it was healthy for %s without a break", spoken(held))
}

// incomplete says why the best load of an axis does not count as confirmed, or "".
func (s *Search) incomplete(p *part) string {
	l, ok := s.result(p)
	if !ok || !p.axis() || !s.limited(p) || !s.ran(p.phase) {
		return ""
	}
	_, held := s.stretch(p, l)
	if held >= s.table.enough {
		return ""
	}
	why := fmt.Sprintf("it was healthy for %s without a break, and not for %s", spoken(held), spoken(s.table.enough))
	if p.short != "" {
		why += ": " + p.short
	}
	return why
}

// grown is a small step in words.
func grown(phase plan.Phase, l plan.Level) string {
	if phase == plan.Combined {
		return number(float64(l.Users)) + " users and " + number(l.Sends) + " messages/s"
	}
	return said(phase, l)
}

func spoken(d time.Duration) string {
	if d%time.Minute == 0 && d > 0 {
		if d == time.Minute {
			return "1 minute"
		}
		return fmt.Sprintf("%d minutes", d/time.Minute)
	}
	if d > 2*time.Minute {
		return fmt.Sprintf("%.1f minutes", d.Minutes())
	}
	return fmt.Sprintf("%.0f seconds", d.Seconds())
}
