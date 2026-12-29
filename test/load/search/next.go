package search

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// Search goes through the phases of a run. It is not safe for concurrent use.
type Search struct {
	table table
	extra time.Duration
	log   []*trial // the stages that were given out
	asked int      // the first stage of the last step
	parts []*part  // the phases so far; the last one goes on

	at   time.Duration // when the next stage begins
	room Room          // now
	// reference is the load that the axes compare with. It is the planned one, or a
	// smaller one that was healthy.
	reference plan.Level
	repair    repair
	over      bool
	notes     []Note
}

// New starts a search. t is what happens if everything is healthy. It must have
// all rows of the agreed plan: their loads and lengths are also used for the
// stages that the search adds.
//
// extra is how much longer than the plan the load may last: for the small steps
// near a limit, and for holding what was healthy.
func New(t plan.Timeline, extra time.Duration) *Search {
	return &Search{table: newTable(t), extra: extra}
}

// Next says what comes after the outcomes, at a time since the start of the
// traffic: there the next stage begins. An outcome can come a second time, with
// more numbers: then the second one counts, also if a later stage already runs.
//
// The index of an outcome is the number of the stage among all that Next has
// returned. If a stage was ended early, those behind it in the same step are
// forgotten, and the next one gets the number after it.
func (s *Search) Next(now time.Duration, outcomes []Outcome, room Room) Step {
	s.notes = nil
	s.at, s.room = now, room
	s.hear(outcomes)
	s.weigh()
	if s.over {
		return Step{Notes: s.notes}
	}
	if len(s.log) == 0 && !s.table.complete() {
		s.over = true
		s.note("there is no search", "the plan does not have the %d rows of the agreed one", lastPair)
		return Step{Notes: s.notes}
	}
	if why, ceiling := s.danger(); why != "" {
		s.stop(why, ceiling)
		s.noteSkipped()
		return Step{Notes: s.notes}
	}
	s.pardon()
	kept := s.keep()
	stages := kept
	if len(kept) == 0 {
		stages = s.decide()
	}
	s.noteSkipped()
	stages = s.give(stages)
	if len(kept) > 0 {
		s.running().excused = true
	}
	return Step{Stages: stages, Notes: s.notes}
}

// hear keeps the outcomes.
func (s *Search) hear(outcomes []Outcome) {
	last := -1
	for _, o := range outcomes {
		if o.Index < 0 || o.Index >= len(s.log) {
			continue // not a stage of this search
		}
		t := s.log[o.Index]
		good, before := !t.known || t.healthy(), t.out.Health
		t.hear(o, s.table.settle, s.room.Full)
		t.late = t.late || before == Healthy && t.out.Health != Healthy
		if good && s.room.Hold != "" && o.Index < len(s.log)-1 && !t.watched() && !t.healthy() {
			t.excused = true // what is being repaired was already broken then
		}
		last = max(last, o.Index)
	}
	if len(s.log) == 0 || s.over {
		return
	}
	if last >= s.asked {
		s.log = s.log[:last+1] // it was ended early, and nothing behind it has happened
	}
	if t := s.running(); !t.known {
		t.hear(Outcome{Health: Invalid, Ceiling: cmp.Or(s.room.Ceiling, Tool), Why: "nobody knows how this stage went", From: t.from, To: s.at}, s.table.settle, "")
	}
}

// danger says why there must be no more load at all.
func (s *Search) danger() (string, Ceiling) {
	for _, t := range s.log {
		if t.known && t.out.Health == Critical {
			return t.Name + ": " + t.out.Why, t.out.Ceiling
		}
	}
	return "", ""
}

// decide goes on with the phase that runs, or with the next one.
func (s *Search) decide() plan.Timeline {
	for !s.over {
		p := s.part()
		if p == nil || p.done {
			s.begin()
			continue
		}
		if stages := s.goOn(p); len(stages) > 0 {
			return stages
		}
		p.done = true
	}
	return nil
}

// part is the phase that runs, or nil.
func (s *Search) part() *part {
	if len(s.parts) == 0 {
		return nil
	}
	return s.parts[len(s.parts)-1]
}

// begin opens the next phase. A phase that cannot begin is opened and done.
func (s *Search) begin() {
	if len(s.parts) == 0 {
		s.waves()
		return
	}
	switch s.part().phase {
	case plan.Rising:
		s.hold()
	case plan.Reference:
		s.messages()
	case plan.Throughput:
		s.connections()
	case plan.Connections:
		s.together()
	case plan.Combined:
		s.recovery("", "")
	default:
		s.over = true
		s.note("the end", "the first two users are alone again")
	}
}

// give notes the stages before they leave.
func (s *Search) give(stages plan.Timeline) plan.Timeline {
	from := s.at
	s.asked = len(s.log)
	stages = stages.Clone()
	for i := range stages {
		x := &stages[i]
		x.Name = s.unique(x.Name)
		before := x.Level
		if n := len(s.log); n > 0 {
			before = s.log[n-1].reached()
		}
		s.log = append(s.log, &trial{Stage: *x, before: before, from: from, move: s.part().move})
		from += x.Length()
	}
	return stages
}

func (s *Search) unique(name string) string {
	used := func(n string) bool { return slices.ContainsFunc(s.log, func(t *trial) bool { return t.Name == n }) }
	for i, n := 2, name; ; i++ {
		if !used(n) {
			return n
		}
		n = fmt.Sprintf("%s_%d", name, i)
	}
}

func (s *Search) note(what, why string, args ...any) {
	s.notes = append(s.notes, Note{What: what, Why: fmt.Sprintf(why, args...)})
}

// stop ends the run without a way back: the controller does the rest.
func (s *Search) stop(why string, ceiling Ceiling) {
	s.over = true
	s.note("the search is over: there must be no more load", "%s", why)
	if p := s.part(); p != nil && !p.done {
		p.done = true
		p.end(ceiling, why)
	}
	s.leaveOut(ceiling, why)
	if !s.opened(plan.Recovery) {
		s.skip(plan.Recovery, plan.Level{}, ceiling, "the load ends at once: "+why)
	}
}
