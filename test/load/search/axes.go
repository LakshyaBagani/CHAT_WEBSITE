package search

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// Axes is what the search has found so far. A row of the plan that did not run is
// among those that were skipped, as soon as its phase is over.
func (s *Search) Axes() []Axis {
	var list []Axis
	for _, phase := range []plan.Phase{plan.Rising, plan.Reference, plan.Throughput, plan.Connections, plan.Combined, plan.Recovery} {
		p := s.partOf(phase)
		if p == nil {
			continue
		}
		a := Axis{Phase: phase, Label: p.label}
		if p.done || s.over {
			a.Skipped = s.skipped(p)
		}
		if phase == plan.Recovery {
			if len(a.Skipped) > 0 {
				list = append(list, a) // only because of them
			}
			continue
		}
		s.found(p, &a)
		list = append(list, a)
	}
	return list
}

// found fills in the loads.
func (s *Search) found(p *part, a *Axis) {
	switch p.phase {
	case plan.Throughput, plan.Connections:
		a.Fixed = p.base
	}
	if p.done || p.why != "" || s.failure(p) != nil {
		a.Ceiling, _ = s.reason(p)
	}
	if !s.ran(p.phase) && p.wall == nil {
		return // the load with which it would have begun is no result of this phase
	}
	if l, ok := s.result(p); ok {
		a.Best = s.point(p, l)
		a.Best.Later = s.later(p, l)
	}
	a.Held = s.longest(p)
	a.Burst = s.burst(p)
	a.Coarse = s.coarse(p)
	if slices.ContainsFunc(s.log, func(t *trial) bool { return t.Phase == p.phase && t.move == nearing }) {
		a.Step = p.small
	}
	if p.done || p.told || s.over {
		a.Incomplete = s.incomplete(p)
	}
	t := s.failure(p)
	if w := s.partOf(plan.Rising); t == nil && p.phase == plan.Reference && p.label != "" {
		t = s.failure(w) // it is why the crowd is smaller
	}
	if t != nil {
		a.Failed = s.failed(t)
	}
}

func (s *Search) failed(t *trial) *Point {
	return &Point{Level: t.reached(), Stages: []int{s.index(t)}, Seconds: (t.out.To - t.out.From).Seconds(), Health: t.out.Health, Why: t.out.Why}
}

// coarse is the first load of an axis that was too much, before the small steps.
func (s *Search) coarse(p *part) *Point {
	for _, t := range s.log {
		if p.axis() && t.Phase == p.phase && t.move == growing && t.shows() && t.out.Health != Invalid && bigger(t.reached(), p.base) {
			return s.failed(t)
		}
	}
	return nil
}

// reason is what has ended the growth of a phase. A failure of the backend says
// more than anything else.
func (s *Search) reason(p *part) (Ceiling, string) {
	t := s.failure(p)
	switch {
	case t != nil && t.out.Health != Invalid:
		return t.ceiling(), t.Name + ": " + t.out.Why
	case p.why != "" && p.ceiling != "":
		return p.ceiling, p.why
	case t != nil:
		return t.ceiling(), t.Name + ": " + t.out.Why
	case p.phase == plan.Reference && p.label != "":
		return s.reason(s.partOf(plan.Rising))
	default:
		return Top, "the highest planned load was healthy"
	}
}

func (s *Search) index(t *trial) int {
	return slices.IndexFunc(s.log, func(x *trial) bool { return x == t })
}

func (s *Search) point(p *part, l plan.Level) *Point {
	stages, length := s.stretch(p, l)
	return &Point{Level: l, Stages: stages, Seconds: length.Seconds(), Health: Healthy}
}

// longest is the healthy load that was held for the longest time without a break.
// The load with which a phase begins counts only if there is nothing better: for an
// axis it was held for long before, and in the waves it is only the first two users.
func (s *Search) longest(p *part) (most *Point) {
	first := s.table.row(1).Level
	if p.axis() {
		first = p.base
	}
	best, _ := s.result(p)
	for _, t := range s.log {
		if t.Phase != p.phase || !t.held() || spoilerOf(s.upTo(p), t.Level, false) != nil || equal(t.Level, first) && bigger(best, first) {
			continue
		}
		if x := s.point(p, t.Level); most == nil || x.Seconds > most.Seconds || x.Seconds == most.Seconds && bigger(x.Level, most.Level) {
			most = x
		}
	}
	return most
}

// burst is the highest one that was healthy, together with the time after it, or
// else the lowest that was not.
func (s *Search) burst(p *part) *Point { return burstIn(s.log, p.phase) }

func burstIn(log []*trial, phase plan.Phase) (found *Point) {
	for i, t := range log {
		if t.Phase != phase || !t.watched() || !t.known || t.excused {
			continue
		}
		x := &Point{Level: t.reached(), Stages: []int{i}, Seconds: (t.out.To - t.out.From).Seconds(), Health: t.out.Health, Why: t.out.Why}
		if i+1 < len(log) && log[i+1].Chained && log[i+1].known {
			after := log[i+1]
			x.Stages = append(x.Stages, i+1)
			if !after.healthy() {
				x.Health, x.Why = after.out.Health, cmp.Or(x.Why, "after it: "+after.out.Why)
			}
		}
		good, before := x.Health == Healthy, found != nil && found.Health == Healthy
		if found == nil || good && !before || good == before && bigger(x.Level, found.Level) == good {
			found = x
		}
	}
	return found
}

// noteSkipped writes down the rows that did not run, once their phase is over.
func (s *Search) noteSkipped() {
	for _, p := range s.parts {
		if p.listed || !p.done && !s.over {
			continue
		}
		s.tellHeld(p)
		p.listed = true
		list := s.skipped(p)
		for len(list) > 0 {
			n := 1
			for n < len(list) && list[n].Why == list[0].Why && list[n].Row == list[0].Row+n {
				n++
			}
			what := fmt.Sprintf("row %d did not run", list[0].Row)
			if n > 1 {
				what = fmt.Sprintf("rows %d to %d did not run", list[0].Row, list[n-1].Row)
			}
			if !s.ran(p.phase) {
				what = title(p.phase) + " is left out: " + what
			}
			s.note(what, "%s", list[0].Why)
			list = list[n:]
		}
	}
}

func (s *Search) ran(phase plan.Phase) bool {
	return slices.ContainsFunc(s.log, func(t *trial) bool { return t.Phase == phase })
}

// skipped are the rows of a phase that did not run.
func (s *Search) skipped(p *part) (list []Skip) {
	_, ended := s.reason(p)
	if s.ran(p.phase) {
		ended = cmp.Or(p.instead, "the growth ended before it: "+ended)
	}
	for _, x := range s.table.phase(p.phase) {
		if slices.ContainsFunc(s.log, func(t *trial) bool { return t.Row == x.Row && t.known }) {
			continue
		}
		why := cmp.Or(p.dropped[x.Row], ended)
		if slices.ContainsFunc(s.log, func(t *trial) bool { return t.Row == x.Row }) {
			why = "the run ended before it"
		}
		list = append(list, Skip{Row: x.Row, Level: x.Level, Why: why})
	}
	return list
}
