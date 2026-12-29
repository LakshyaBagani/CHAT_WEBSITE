package search

import (
	"fmt"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// move is what a phase does now.
type move int

const (
	growing  move = iota
	settling      // back at a healthy load after a failure
	halving       // between the last healthy load and the first failed one
	nearing       // the same in small steps
	closing       // the confirmation and the way back: there is no more growth
)

// soak is what a phase does about work that waits.
type soak int

const (
	dry   soak = iota
	held       // the load behind a burst goes on
	eased      // there are fewer messages, and then the load is looked at once more
)

// part is a phase of the run.
type part struct {
	phase plan.Phase
	began int           // how many phases there were before
	until time.Duration // it may last so long
	base  plan.Level    // an axis begins with it and goes back to it
	label string

	move   move
	todo   []rung        // from the lowest to the highest
	rung   rung          // the one that runs
	left   plan.Timeline // its stages that are still to come
	halved int
	halves int // from the first two users; they are not counted
	pauses int
	// How often and how long the run has looked for a healthy load since the last
	// failure.
	settles int
	settled time.Duration
	// Work that waits since a burst or since a load that was too much.
	soak   soak
	soaked time.Duration // how long the load behind the burst was held
	eases  int           // how often there were fewer messages
	// waiting is the load that must be healthy after that.
	waiting plan.Level

	wall    *trial  // a failure of another phase that already shows the limit of this one
	beyond  Ceiling // what ends the growth if all rungs are healthy: usually nothing
	ceiling Ceiling
	why     string // it does not grow any more, if there was no failure
	// beyondWhy belongs to beyond.
	beyondWhy string
	lost      bool // the load with which it began is not healthy any more
	long      bool // the reference of a smaller crowd is held
	again     bool // the second try of that, with less load
	done      bool
	told      bool // how long the best load was held is in the notes
	listed    bool // the rows that did not run are in the notes

	// For the small steps of an axis.
	from  plan.Level // the last step of the plan began here
	aim   plan.Level // and was to end here
	most  plan.Level // no part of the load may be higher
	small plan.Level // by how much the load grows; zero: there were no small steps
	near  bool       // there are no more small steps
	short string     // why the best load was not held for long

	saved    *part // what it was before its last step, and that has the one before it
	first    int   // the first stage of that step
	repaired bool  // or it has lost time for another reason: it may need the extra time
	excuses  int   // how often that was

	dropped map[int]string // rows that were left out one by one, and why
	instead string         // why there are other steps than in the plan
}

// rung is one step of growth: a ramp and a hold, or a burst and what follows it.
type rung struct{ plan.Timeline }

func (r rung) level() plan.Level { return r.Timeline[0].Level }

func (r rung) burst() bool { return r.Timeline[0].Check == plan.CheckNone }

func (r rung) length() time.Duration { return r.Timeline.Length() }

// at is the same rung with another load. It is not a row of the plan any more.
func (r rung) at(l plan.Level) rung {
	t := r.Timeline.Clone()
	for i := range t {
		t[i] = remade(t[i], l)
	}
	return rung{t}
}

// rungs cuts a list of rows. Each ramp begins a new one, and so does each burst.
func rungs(t plan.Timeline) (list []rung) {
	for i, s := range t {
		if hold := s.Ramp == 0 && s.Check != plan.CheckNone; i == 0 || !hold || t[i-1].Ramp == 0 && !s.Chained {
			list = append(list, rung{})
		}
		r := &list[len(list)-1]
		r.Timeline = append(r.Timeline, s)
	}
	return list
}

// remade is a row with another load. If it is the same load, it stays the row.
func remade(s plan.Stage, l plan.Level) plan.Stage {
	if equal(s.Level, l) {
		return s
	}
	s.Level, s.Row = l, 0
	what := ""
	switch {
	case s.Check == plan.CheckNone:
		what = "_burst"
	case s.Chained:
		what = "_recover"
	case s.Ramp > 0:
		what = "_ramp"
	}
	s.Name = plan.StageName(s.Phase, l, what)
	return s
}

// axis is false for the phases before the axes, and for the way back.
func (p *part) axis() bool {
	return p.phase == plan.Throughput || p.phase == plan.Connections || p.phase == plan.Combined
}

// end notes what has ended the growth. The first reason counts.
func (p *part) end(c Ceiling, why string) {
	if p.why == "" {
		p.ceiling, p.why = c, why
	}
	p.todo = nil
}

func (p *part) drop(r rung, why string) {
	for _, s := range r.Timeline {
		if s.Row > 0 {
			p.dropped[s.Row] = why
		}
	}
}

// open starts a phase. It has at most the time of its rows, also if it begins
// early, and the way back is never late.
func (s *Search) open(phase plan.Phase, base plan.Level) *part {
	p := &part{phase: phase, began: len(s.parts), base: base, most: s.table.peak, dropped: map[int]string{}}
	p.until = min(s.at+s.table.phase(phase).Length(), s.end())
	if p.axis() || phase == plan.Reference {
		p.label = s.smaller(base)
	}
	s.parts = append(s.parts, p)
	return p
}

// smaller names a crowd that is not the planned one.
func (s *Search) smaller(l plan.Level) string {
	if l.Users == 0 || l.Users == s.table.planned.Users {
		return ""
	}
	return fmt.Sprintf("a smaller crowd: %s users instead of %s", number(float64(l.Users)), number(float64(s.table.planned.Users)))
}

// skip opens a phase that does not run.
func (s *Search) skip(phase plan.Phase, base plan.Level, c Ceiling, why string) {
	p := s.open(phase, base)
	p.done = true
	p.end(c, why)
}

// leaveOut skips all phases that have not begun.
func (s *Search) leaveOut(c Ceiling, why string) {
	for _, phase := range []plan.Phase{plan.Rising, plan.Reference, plan.Throughput, plan.Connections, plan.Combined} {
		if !s.opened(phase) {
			s.skip(phase, plan.Level{}, c, why)
		}
	}
}

func (s *Search) opened(phase plan.Phase) bool { return s.partOf(phase) != nil }

func (s *Search) partOf(phase plan.Phase) *part {
	for _, p := range s.parts {
		if p.phase == phase {
			return p
		}
	}
	return nil
}

func title(p plan.Phase) string {
	switch p {
	case plan.Rising:
		return "the part with the waves"
	case plan.Reference:
		return "the reference load"
	case plan.Throughput:
		return "the search with more messages alone"
	case plan.Connections:
		return "the search with more connected users alone"
	case plan.Combined:
		return "the search with more of everything"
	default:
		return "the way back"
	}
}

// said is a load in words, as far as it matters in a phase.
func said(phase plan.Phase, l plan.Level) string {
	users, sends := number(float64(l.Users))+" users", number(l.Sends)+" messages/s"
	switch phase {
	case plan.Throughput:
		return sends
	case plan.Connections:
		return users
	default:
		return users + " with " + sends
	}
}

// number has a comma after each thousand.
func number(x float64) string {
	if x < 1000 {
		return fmt.Sprintf("%.4g", x)
	}
	n := int(x + 0.5)
	text := ""
	for ; n >= 1000; n /= 1000 {
		text = fmt.Sprintf(",%03d%s", n%1000, text)
	}
	return fmt.Sprintf("%d%s", n, text)
}
