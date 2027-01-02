package control

import (
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/calls"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// grade is how a stage of a search went.
type grade struct {
	StageResult

	health  search.Health // "" if it was stopped before it could show anything
	ceiling search.Ceiling
}

// judged is when the part of a stage begins that must meet the goals.
func judged(s plan.Stage) time.Duration {
	switch {
	case s.Check == plan.CheckNone:
		return 0
	case s.Check == plan.CheckLate && s.Hold == 0:
		return s.Ramp / 2
	case s.Check == plan.CheckLate:
		return s.Ramp + s.Hold/2
	case s.Hold == 0:
		return max(s.Ramp-time.Minute, 0)
	case s.Hold >= 3*stats.Width:
		return s.Ramp + stats.Width // for the last users to connect, and the last calls
	}
	return s.Ramp
}

// span are the first window of the part of a stage that is judged, and the one
// after its last. A very short stage has the window in its middle: want knows
// what else was planned in it.
func (r *run) span(s step) (first, last int) {
	begin, end := s.Start.Sub(r.start), s.until.Sub(r.start)
	from := begin + judged(s.Stage)
	if shortened(s) {
		from = max(end-time.Minute, begin) // the part that has shown why
	}
	first, last = int((from+stats.Width-1)/stats.Width), int(end/stats.Width)
	if first >= last {
		first = int((from + end) / 2 / stats.Width)
		last = first + 1
	}
	return first, last
}

// shortened reports whether a stage was ended early.
func shortened(s step) bool { return s.until.Before(s.Start.Add(s.Stage.Length())) }

// grade judges a stage with the windows that are there.
func (r *run) grade(s step) grade {
	begin, end := s.Start.Sub(r.start), s.until.Sub(r.start)
	g := grade{StageResult: StageResult{
		Name: s.Stage.Name, Index: s.Index, Phase: s.Stage.Phase, Row: s.Stage.Row, Level: s.level(s.until),
		From: begin.Seconds(), To: end.Seconds(), Verdict: Watched,
	}}
	since, cut := time.Duration(0), shortened(s)
	if s.Stage.Check == plan.CheckLate && !cut {
		since = begin + judged(s.Stage) // what was wrong before may go on for a while
	}
	marks := r.marks(s.Index, since)
	g.weigh(marks)
	if cut && g.Why == "" {
		g.Why = "the run was stopped in it"
		return g
	}
	first, last := r.span(s)
	windows := r.between(time.Duration(first)*stats.Width, time.Duration(last)*stats.Width)
	switch {
	case len(windows) > 0:
		g.Checks, g.Minutes = r.hold(s, windows, r.want(windows))
		g.settle(windows)
	case g.health == "" && g.ceiling == search.Money:
		g.health = search.Invalid
	case g.health == "" && s.Stage.Hold == 0:
		// The ramp is shorter than the way of its numbers. They come, and then this
		// is judged again.
		g.health, g.Why = search.Healthy, "nothing bad is known yet"
	case g.health == "":
		g.health, g.ceiling, g.Why = search.Invalid, search.Tool, "there are no numbers of it"
	}
	r.mu.Lock()
	unbroken := r.unbroken(s)
	r.mu.Unlock()
	g.weighStrike(unbroken)
	if i := slices.IndexFunc(marks, func(m mark) bool { return m.ceiling == search.Setting }); i >= 0 && g.ceiling == search.Goal && g.health == search.Missed {
		g.ceiling, g.Why = search.Setting, marks[i].why+": "+g.Why
	}
	switch {
	case len(windows) == 0 && g.health == search.Healthy: // nothing has shown it yet
	case s.Stage.Check != plan.CheckNone:
		g.Verdict = verdicts[g.health]
	case s.Stage.Phase != plan.Recovery:
		b := r.burst(s, windows)
		g.Burst = &b
	}
	return g
}

var verdicts = map[search.Health]string{search.Healthy: Met, search.Missed: Missed, search.Invalid: Useless, search.Critical: Missed}

// marks are those of a stage that were still there after a time. What ends the
// run always counts.
func (r *run) marks(stage int, from time.Duration) []mark {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(r.quest.marks[stage]), func(m mark) bool { return m.last < from && m.health != search.Critical })
}

// weigh takes over the worst mark.
func (g *grade) weigh(marks []mark) {
	for _, m := range marks {
		if m.ceiling != search.Setting && (g.Why == "" || rank(m.health, m.ceiling) > rank(g.health, g.ceiling)) {
			g.health, g.ceiling, g.Why = m.health, m.ceiling, m.why
		}
	}
}

// rank orders what can be wrong. The load tool comes before a missed goal: if it
// was too busy, the goals do not mean much. A program that has died is a fact.
func rank(h search.Health, c search.Ceiling) int {
	if h == search.Missed && c == search.Down {
		h = "down"
	}
	return slices.Index([]search.Health{"", search.Healthy, search.Missed, search.Invalid, "down", search.Critical}, h)
}

// settle adds what the goals say to what the marks say.
func (g *grade) settle(windows []stats.Window) {
	verdict, why := sumUp(g.Checks)
	seen, limit := search.Healthy, search.Ceiling("")
	switch verdict {
	case Useless:
		seen, limit = search.Invalid, search.Tool
	case Missed:
		seen, limit = search.Missed, ceiling(windows)
	}
	switch {
	case g.health == "" && g.ceiling == search.Money && seen == search.Healthy:
		g.health = search.Invalid // it was not wrong, but it was not finished either
	case rank(seen, limit) > rank(g.health, g.ceiling):
		g.health, g.ceiling, g.Why = seen, limit, why
	}
}

// want is what the plan asks for on average in some windows. A user needs a
// moment to connect, so the middle of a window counts, and not its end.
func (r *run) want(windows []stats.Window) gate.Want {
	n := len(windows)
	first, last := time.Duration(windows[0].Index)*stats.Width, time.Duration(windows[n-1].Index+1)*stats.Width
	w := gate.Want{Messages: r.planned(first, last), Cohorts: map[fleet.Cohort]int{}}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, x := range windows {
		middle := time.Duration(x.Index)*stats.Width + stats.Width/2
		l := r.stageAt(middle).level(r.start.Add(middle))
		w.Level.Users += l.Users
		for k, count := range fleet.Cohorts(l.PairCalls, l.GroupRooms, r.Site.Calls.Relay != calls.NoRelay, r.Site.Calls.Video) {
			w.Cohorts[k] += count
		}
	}
	w.Level.Users /= n
	for k := range w.Cohorts {
		w.Cohorts[k] /= n
	}
	return w
}

const recoverMost = 10 * time.Minute

// burst collects the numbers of a burst and of the time after it, until there is
// more load again.
func (r *run) burst(s step, windows []stats.Window) gate.Burst {
	begin, end := s.Start.Sub(r.start), s.until.Sub(r.start)
	r.mu.Lock()
	calm := end
	for _, x := range r.placed {
		if x.Index <= s.Index {
			continue
		}
		if x.Index > s.Index+1 && (x.Stage.Level.Sends > r.placed[s.Index+1].Stage.Level.Sends || x.Stage.Level.Users > s.Stage.Level.Users) {
			break
		}
		calm = min(x.until.Sub(r.start), end+recoverMost)
	}
	waiting := slices.Clone(r.quest.waiting)
	r.mu.Unlock()
	waiting = slices.DeleteFunc(waiting, func(w gate.Waiting) bool { return w.At > calm })
	return gate.NewBurst(windows, r.between(end, calm), waiting, s.Stage.Sent(s.Before, s.until.Sub(s.Start)), begin, end, r.Limits)
}

// FullMinutes is how many whole minutes of a hold are judged at least. Its first and last
// windows are seldom whole.
func FullMinutes(s plan.Stage) int {
	return int(max(s.Hold-stats.Width+1, 0) / time.Minute)
}
