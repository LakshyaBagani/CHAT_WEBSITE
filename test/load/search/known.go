package search

import (
	"math"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// trial is a stage that was given out, and what it has shown.
type trial struct {
	plan.Stage

	before plan.Level
	from   time.Duration
	out    Outcome
	known  bool
	move   move // of its phase
	// excused: something was repaired in this time, so it says nothing about the load.
	excused bool
	// pardoned: it has failed for a reason that was not its load, and its step runs
	// again. That happens once for each load.
	pardoned bool
	// late: it was healthy at first, and its failure was learned when the run had gone on.
	late     bool
	standing standing
	told     bool // that it was too much is in the notes
}

// standing is what the failure of a way up is worth.
type standing int

const (
	counts    standing = iota
	open               // until a hold has judged the load
	overruled          // by a healthy hold
)

const (
	unknown Health = ""

	holdEnough = 0.5 // of the planned length: a hold that says something
)

// hear keeps an outcome. A stage that was ended early for a reason of the room
// has not failed, but it was not healthy for long enough either. enough is how
// long a hold must be at the most to say something.
func (t *trial) hear(o Outcome, enough time.Duration, full string) {
	t.out, t.known = o, true
	if o.Health != Healthy || t.watched() {
		return
	}
	enough = min(enough, time.Duration(holdEnough*float64(t.Hold)))
	switch short := t.Ramp > 0 && !equal(t.reached(), t.Level) || t.Ramp == 0 && o.To-o.From < enough; {
	case short && full != "":
		t.out.Health, t.out.Why = unknown, "it was ended early: "+full
	case short:
		t.out.Health, t.out.Ceiling, t.out.Why = Invalid, Tool, "it was ended early, so it shows nothing"
	}
}

// reached is the load at its end.
func (t *trial) reached() plan.Level {
	if t.known && t.out.Level.Users > 0 {
		return t.out.Level
	}
	return t.Level
}

// watched is true for a burst: how it goes decides nothing.
func (t *trial) watched() bool { return t.Check == plan.CheckNone }

func (t *trial) healthy() bool { return t.known && !t.excused && t.out.Health == Healthy }

// whole is true for a stage that was healthy until its planned end.
func (t *trial) whole() bool {
	return t.healthy() && !t.watched() && t.out.To-t.out.From >= t.Length()
}

// held is true for a load that was healthy for a while, not only on the way.
func (t *trial) held() bool { return t.healthy() && t.Hold > 0 && !t.watched() }

// shows reports whether the outcome is a failure of its load. On the way down it
// is one of the load before.
func (t *trial) shows() bool {
	if !t.known || t.excused || t.standing != counts || t.out.Health == Healthy || t.out.Health == unknown || t.watched() {
		return false
	}
	return t.Hold > 0 || more(t.reached(), t.before)
}

// weigh looks at the failures that are only on the way up to a load. A hold decides,
// and not the seconds in which people come and calls begin: a hold of the load, or of
// a higher one in the same phase, that was healthy to its end. If a failure was
// learned while the run already went on, it is open until there is such a hold.
// It is another matter if something has ended or if data was wrong. An outcome can be
// corrected, so all of this is found out anew each time.
func (s *Search) weigh() {
	for i, t := range s.log {
		before := t.standing
		t.standing = counts
		if !t.shows() || t.Hold > 0 || t.ceiling() == Down || t.out.Health == Critical {
			continue
		}
		healthy, failed := judged(t, s.log[i+1:])
		switch {
		case healthy != nil:
			t.standing = overruled
		case t.late && !failed:
			t.standing = open
		}
		switch {
		case t.standing == before:
		case t.standing == overruled:
			s.note(t.Name+" does not count", "its load was healthy in %s, and a hold says more than the way up: %s", healthy.Name, t.out.Why)
		case t.standing == open:
			s.note(t.Name+" does not count yet", "a hold says more than the way up, and there was none of this load: %s", t.out.Why)
		default:
			s.note(t.Name+" counts after all", "its load was not healthy either: %s", t.out.Why)
		}
	}
}

// judged is what later stages of the same phase say about the load of a way up: the
// first whole healthy hold of it or of a higher one, or that a hold of it has failed.
func judged(up *trial, later []*trial) (healthy *trial, failed bool) {
	l := up.reached()
	for _, t := range later {
		switch {
		case t.Phase != up.Phase || t.Hold == 0:
		case t.whole() && covers(t.reached(), l) && !more(l, t.reached()):
			return t, false
		case t.shows() && equal(t.reached(), l):
			failed = true
		}
	}
	return nil, failed
}

// spoils reports whether the failure says that a load is too much. If a ramp has
// failed at its first step, the load below it is not to blame.
func (t *trial) spoils(l plan.Level) bool {
	if t.Hold == 0 && equal(l, t.reached()) {
		return false
	}
	return covers(l, t.reached())
}

const tiny = 1e-6

// covers reports whether a has at least as much of everything as b.
func covers(a, b plan.Level) bool {
	return a.Users >= b.Users && a.Crowd() >= b.Crowd() && a.Sends >= b.Sends-tiny
}

func equal(a, b plan.Level) bool {
	return a.Users == b.Users && a.Crowd() == b.Crowd() && math.Abs(a.Sends-b.Sends) <= tiny && a.PairCalls == b.PairCalls && a.GroupRooms == b.GroupRooms
}

// more reports whether a has more of something than b.
func more(a, b plan.Level) bool {
	people := func(l plan.Level) int { return 2*l.PairCalls + plan.GroupCallPeople*l.GroupRooms }
	return a.Users > b.Users || a.Sends > b.Sends+tiny || people(a) > people(b)
}

// bigger orders loads of one phase, in which nothing shrinks while something else
// grows.
func bigger(a, b plan.Level) bool {
	return a.Users > b.Users || a.Users == b.Users && a.Sends > b.Sends+tiny
}

// growth is how many times as much b is as a, in what has grown the most.
func growth(a, b plan.Level) float64 {
	return max(float64(b.Users)/float64(a.Users), b.Sends/a.Sends)
}

// running is the stage that runs now, or nil.
func (s *Search) running() *trial {
	if len(s.log) == 0 {
		return nil
	}
	return s.log[len(s.log)-1]
}

// last is the last stage that says something about its load, or nil. A burst says
// nothing if there is a stage behind it.
func (s *Search) last() *trial {
	for i, t := range slices.Backward(s.log) {
		if !t.excused && (!t.watched() || i == len(s.log)-1) {
			return t
		}
	}
	return nil
}

// load is what runs at the end of the last stage. Before the first one, there are
// only the first two users.
func (s *Search) load() plan.Level {
	if t := s.running(); t != nil {
		return t.reached()
	}
	return s.table.row(lastPair).Level
}

// spoiler is a failure that says that a load is too much, or nil. With tool, also
// one of the load tool: that load cannot be made again, but the backend may take
// it.
func (s *Search) spoiler(l plan.Level, tool bool) *trial { return spoilerOf(s.log, l, tool) }

func spoilerOf(stages []*trial, l plan.Level, tool bool) *trial {
	for _, t := range stages {
		if t.shows() && (tool || t.out.Health != Invalid) && t.spoils(l) {
			return t
		}
	}
	return nil
}

// failure is the lowest load of a phase that has failed, or nil. A failure of the
// load tool counts only if there is no other.
func (s *Search) failure(p *part) *trial {
	var low *trial
	for _, t := range s.log {
		if t.Phase != p.phase || !t.shows() {
			continue
		}
		if low != nil {
			tool, before := t.out.Health == Invalid, low.out.Health == Invalid
			if tool && !before || tool == before && !bigger(low.reached(), t.reached()) {
				continue
			}
		}
		low = t
	}
	if low == nil {
		return p.wall
	}
	return low
}

// best is the highest load of a phase that was held and is still thought to be
// healthy. The load with which an axis begins belongs to it.
func (s *Search) best(p *part) (plan.Level, bool) { return s.bestOf(p, s.log) }

// result is what best was at the end of a phase. What fails later takes nothing
// away from it.
func (s *Search) result(p *part) (plan.Level, bool) { return s.bestOf(p, s.upTo(p)) }

// later says where a load was not healthy any more after a phase, or "".
func (s *Search) later(p *part, l plan.Level) string {
	for _, t := range s.log[len(s.upTo(p)):] {
		if t.Phase != plan.Recovery && t.shows() && t.out.Health != Invalid && t.spoils(l) {
			return t.Name + ": " + t.out.Why
		}
	}
	return ""
}

// bestOf is best, with only the failures of some stages.
func (s *Search) bestOf(p *part, known []*trial) (l plan.Level, ok bool) {
	try := func(x plan.Level) {
		if (!ok || bigger(x, l)) && spoilerOf(known, x, false) == nil {
			l, ok = x, true
		}
	}
	for _, t := range s.upTo(p) {
		if t.held() && (t.Phase == p.phase || p.axis() && equal(t.Level, p.base)) {
			try(t.Level)
		}
	}
	return l, ok
}

// upTo are the stages until the end of a phase.
func (s *Search) upTo(p *part) []*trial {
	for i, t := range s.log {
		if s.partOf(t.Phase).began > p.began {
			return s.log[:i]
		}
	}
	return s.log
}

// stretch is the longest time in which a load was held without a break: the
// stages, and how long. It can be in an earlier phase, but not in a later one.
func (s *Search) stretch(p *part, l plan.Level) (stages []int, length time.Duration) {
	var now []int
	var sum time.Duration
	for i, t := range s.upTo(p) {
		if !t.held() || !equal(t.Level, l) {
			now, sum = nil, 0
			continue
		}
		now, sum = append(now, i), sum+t.out.To-t.out.From
		if sum > length {
			stages, length = append([]int(nil), now...), sum
		}
	}
	return stages, length
}

// below is the load to which the run goes back after a failure: the highest
// healthy one that is not above the load that was reached, or one that no hold has
// judged yet. First the phase itself is asked, then the loads at which everything has
// grown together.
func (s *Search) below(p *part, from *trial) (best plan.Level, ok bool) {
	if !from.watched() && !more(from.Level, from.before) && !equal(from.Level, from.before) && s.shown(from.Level) {
		return from.Level, true // on the way down: it is already there
	}
	find := func(fits func(*trial) bool) {
		for _, t := range s.log {
			l := t.reached()
			if (t.healthy() && !t.watched() || t.standing == open) && fits(t) && covers(from.reached(), l) && s.spoiler(l, true) == nil && (!ok || bigger(l, best)) {
				best, ok = l, true
			}
		}
	}
	find(func(t *trial) bool { return t.Phase == p.phase || p.axis() && equal(t.reached(), p.base) })
	if !ok {
		find(func(t *trial) bool { return joint(t.Phase) })
	}
	return best, ok
}

// shown reports whether a load, or one above it, was healthy.
func (s *Search) shown(l plan.Level) bool {
	for _, t := range s.log {
		if t.healthy() && !t.watched() && covers(t.reached(), l) && s.spoiler(t.reached(), true) == nil {
			return true
		}
	}
	return false
}

// joint phases let everything grow together.
func joint(p plan.Phase) bool { return p == plan.Rising || p == plan.Reference }
