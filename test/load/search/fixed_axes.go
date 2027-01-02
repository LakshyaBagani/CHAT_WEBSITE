package search

import (
	"cmp"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// Class says in one word what a search with a fixed crowd has found.
type Class string

// The classes. Only ServerLimit is a limit of the backend at this crowd.
const (
	ServerLimit    Class = "SERVER_LIMIT_REACHED"
	LowerBound     Class = "LOWER_BOUND_ONLY"        // all was healthy up to what may be tried
	GeneratorLimit Class = "INVALID_GENERATOR_LIMIT" // the workers did not write what they should
	BudgetStop     Class = "BUDGET_STOP"             // money or time
	SafetyStop     Class = "SAFETY_STOP"
	CriticalAbort  Class = "CRITICAL_ABORT"    // wrong data, or a danger
	NoCrowd        Class = "CROWD_NOT_HEALTHY" // no healthy load with everybody online
)

// Strategy decides what comes next: Search or Fixed.
type Strategy interface {
	Next(now time.Duration, outcomes []Outcome, room Room) Step
	Axes() []Axis
	trials() []*trial
}

// For is the search that belongs to a plan.
func For(t plan.Timeline, extra time.Duration) Strategy {
	if t.Fixed() {
		return NewFixed(t, extra)
	}
	return New(t, extra)
}

func (s *Search) trials() []*trial { return s.log }

// Class is what the search has found so far.
func (s *Fixed) Class() Class {
	switch {
	case s.danger() != "":
		return CriticalAbort
	case s.crowdWhy != "":
		switch s.crowdEnds {
		case Money, Clock:
			return BudgetStop
		case Tool:
			return GeneratorLimit
		}
		return NoCrowd
	case s.limit() != nil:
		return ServerLimit
	case s.lame:
		return GeneratorLimit
	}
	switch s.ceiling {
	case Money, Clock:
		return BudgetStop
	case Safety, Down:
		return SafetyStop
	}
	return LowerBound
}

// Axes is what the search has found so far, by phase.
func (s *Fixed) Axes() []Axis {
	var list []Axis
	for _, p := range []plan.Phase{plan.Rising, plan.Reference, plan.Throughput, plan.Confirmed, plan.Bursts, plan.Faults, plan.Recovery} {
		a := Axis{Phase: p}
		stages := s.of(p)
		a.Skipped = s.skipped(p)
		if p == plan.Recovery {
			if len(a.Skipped) > 0 {
				list = append(list, a)
			}
			continue
		}
		if len(stages) == 0 && len(a.Skipped) == 0 {
			continue // the plan does not have this phase, or nobody knows yet
		}
		if p != plan.Rising {
			a.Fixed = s.with(cmp.Or(s.base, s.hold.Level.Sends))
			a.Fixed.Sends, a.Fixed.Senders = 0, 0
		}
		s.found(&a, stages)
		list = append(list, a)
	}
	return list
}

func (s *Fixed) of(p plan.Phase) (list []*trial) {
	for _, t := range s.log {
		if t.Phase == p {
			list = append(list, t)
		}
	}
	return list
}

func (s *Fixed) found(a *Axis, stages []*trial) {
	var failed *trial
	for _, t := range stages {
		if t.shows() && t.out.Health != Invalid && t.Check == plan.CheckHold && (failed == nil || bigger(failed.Level, t.Level)) {
			failed = t
		}
		if t.held() && t.Check == plan.CheckHold {
			x := s.point(t)
			if a.Best == nil || bigger(t.Level, a.Best.Level) {
				a.Best = x
			}
			if a.Held == nil || x.Seconds >= a.Held.Seconds {
				a.Held = x
			}
		}
	}
	switch a.Phase {
	case plan.Rising:
		a.Ceiling = Top
		if s.crowdWhy != "" {
			a.Ceiling, a.Incomplete = s.crowdEnds, s.crowdWhy
		}
		if s.slow > 0 {
			a.Label = "from a failed wave on with only " + number(s.slow) + " messages/s, until everybody was online"
		}
	case plan.Reference:
		if a.Best = nil; s.base > 0 {
			a.Ceiling = Top
			for _, t := range stages {
				if t.held() && t.Level.Sends == s.base {
					a.Best = s.point(t)
				}
			}
		}
		if s.base > 0 && s.base < s.hold.Level.Sends-tiny {
			a.Label = "a lower rate than planned: " + number(s.base) + " messages/s instead of " + number(s.hold.Level.Sends)
		}
		if failed != nil {
			a.Ceiling = failed.ceiling()
		}
	case plan.Throughput:
		s.screened(a, stages)
		failed = nil
		if t := s.limitOf(append(s.of(plan.Reference), stages...)); t != nil {
			failed = t
		}
	case plan.Confirmed:
		if t := s.long(); t != nil {
			a.Best, a.Ceiling = s.point(t), Top
		} else {
			a.Best = nil
		}
		if failed = s.limitOf(stages); failed != nil {
			a.Ceiling = failed.ceiling()
		}
		a.Incomplete = s.short
		if a.Best == nil && a.Incomplete == "" {
			a.Incomplete = cmp.Or(s.why, "the run ended before it")
		}
	case plan.Bursts:
		a.Burst = burstIn(s.log, a.Phase)
	}
	if failed != nil {
		x := s.point(failed)
		x.Health, x.Why = failed.out.Health, failed.Name+": "+failed.out.Why
		a.Failed = x
	}
}

// screened is what the short holds have shown. That a rate did not stay healthy in
// the long one is told there.
func (s *Fixed) screened(a *Axis, stages []*trial) {
	all := append(s.of(plan.Reference), stages...)
	a.Best, a.Held = nil, nil
	best := s.passOf(all)
	for _, t := range all {
		if best > 0 && s.counts(t) && t.held() && t.Level.Sends == best {
			a.Best = s.point(t)
		}
		if a.Coarse == nil && s.counts(t) && t.move == growing && t.Phase == plan.Throughput && t.shows() && t.out.Health != Invalid {
			a.Coarse = s.point(t)
			a.Coarse.Health, a.Coarse.Why = t.out.Health, t.out.Why
		}
		if t.move == nearing {
			a.Step = plan.Level{Sends: s.fine()}
		}
	}
	if a.Best != nil {
		for _, t := range s.of(plan.Confirmed) {
			if s.counts(t) && t.shows() && t.out.Health != Invalid && t.Level.Sends <= best+tiny {
				a.Best.Later = t.Name + ": " + t.out.Why
			}
		}
	}
	a.Class = s.Class()
	a.Ceiling = cmp.Or(s.ceiling, Top)
	if t := s.limitOf(all); t != nil {
		a.Ceiling = t.ceiling()
	} else if s.limit() != nil {
		a.Ceiling = s.limit().ceiling()
	}
	if s.unsteady {
		a.Label = "not the same each time: a rate has failed once and was healthy once; the lower rate counts"
	}
}

func (s *Fixed) point(t *trial) *Point {
	return &Point{Level: t.Level, Stages: []int{slices.Index(s.log, t)}, Seconds: (t.out.To - t.out.From).Seconds(), Health: Healthy}
}

// skipped are the rows of a phase that did not run and will not run any more.
func (s *Fixed) skipped(p plan.Phase) (list []Skip) {
	order := []plan.Phase{plan.Rising, plan.Reference, plan.Throughput, plan.Confirmed, plan.Bursts, plan.Faults, plan.Recovery}
	past := slices.Index(order, s.phase()) > slices.Index(order, p) || s.state == Over || s.state == Drain && p != plan.Recovery
	for _, x := range s.Timeline {
		if x.Phase != p || slices.ContainsFunc(s.log, func(t *trial) bool { return t.Row == x.Row && t.known }) {
			continue
		}
		why, known := s.dropped[x.Row]
		if !known && !past {
			continue
		}
		if why == "" {
			why = s.whyNot(p)
		}
		list = append(list, Skip{Row: x.Row, Level: x.Level, Why: why})
	}
	return list
}

func (s *Fixed) whyNot(p plan.Phase) string {
	if p == plan.Throughput {
		if t := s.limit(); t != nil {
			return "a lower rate has failed: " + t.Name + ": " + t.out.Why
		}
	}
	return cmp.Or(s.crowdWhy, s.why, s.danger(), "the run ended before it")
}
