package control

import (
	"fmt"
	"math"
	"slices"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// What a run says about the goal of 200,000 users and 10,000 messages a second.
const (
	GoalMet    = "met"
	GoalMissed = "missed"
	GoalNotRun = "not run" // never a pass: nothing was shown
)

// Goal is the answer to the one question of the P0 plan.
type Goal struct {
	Verdict string `json:"verdict"`
	Why     string `json:"why,omitempty"`
	// Held says that the hold met everything for as long as it is needed. In a run with a
	// part of the load it is the best that there can be, and never GoalMet.
	Held bool `json:"held"`
	// Part is the size of the run: 1, or what a laptop gets of it.
	Part float64 `json:"part"`
	// What follows is about the longest hold at the rate of the goal, if there was one.
	Stage     string  `json:"stage,omitempty"`
	Minutes   int     `json:"full_minutes"`
	Confirmed int64   `json:"confirmed"`
	PerSecond float64 `json:"confirmed_per_s"`
}

// fewest are the messages that a minute must have before it is looked at. With fewer, a
// single slow one would decide.
const fewest = 100

// EachOf is what every full minute of a stage of a plan must show. It is false where
// the load is not steady, where something is broken on purpose, and where almost nothing
// is written. With all users online, the plans for the goal ask for their 200,000.
func EachOf(profile string, s plan.Stage) (gate.Each, bool) {
	broken := s.Fault != "" || s.Drill != plan.NoDrill && s.Drill != plan.Skew
	if s.Hold == 0 || s.Wave > 0 || s.Check != plan.CheckHold || broken || s.Phase == plan.Bursts || s.Phase == plan.Faults || s.Phase == plan.Recovery {
		return gate.Each{}, false
	}
	each := gate.Each{Confirmed: s.Level.Sends * plan.GoalRate / plan.QualifyingRate}
	part, goal := plan.ForGoal(profile)
	if goal && (s.Phase == plan.Reference || s.Phase == plan.Throughput || s.Phase == plan.Confirmed) {
		users := plan.GoalUsers * part
		if part < 1 {
			users *= 0.97 // so few have no reserve for those who change their place
		}
		each.Users = int(users)
		return each, true
	}
	each.Present = float64(s.Level.Users) * gate.Goals.Reached
	return each, FullMinutes(s) > 0 && s.Level.Sends*60 >= fewest
}

// minutes are the full minutes of the hold of a stage. While the run goes on, they are
// those whose numbers have come. After it they are all: one without numbers is not known.
func (r *run) minutes(s step) []gate.Minute {
	begin, end := s.Start.Add(s.Stage.Ramp).Sub(r.start), s.until.Sub(r.start)
	h := gate.Hold{
		First: int((begin + stats.Width - 1) / stats.Width), Last: int(end / stats.Width),
		Connecting: s.Stage.Ramp > 0 && s.Before.Users < s.Stage.Level.Users, Planned: r.planned,
	}
	r.mu.Lock()
	if !r.closed {
		h.Last = min(h.Last, len(r.windows))
	}
	if r.quest != nil {
		h.Connected = slices.Clone(r.quest.connected)
	}
	windows := slices.Clone(r.windows[min(h.First, len(r.windows)):min(max(h.First, h.Last), len(r.windows))])
	r.mu.Unlock()
	return h.Minutes(windows)
}

// hold judges the steady part of a stage: as a whole, and each of its full minutes if
// they must meet something. The short steps of a plan for a laptop have none.
func (r *run) hold(s step, windows []stats.Window, want gate.Want) ([]gate.Check, []gate.Minute) {
	each, ok := EachOf(r.manifest.Profile, s.Stage)
	if !ok || shortened(s) || FullMinutes(s.Stage) == 0 {
		return gate.Judge(windows, want, r.Limits), nil
	}
	minutes := r.minutes(s)
	if each.Users > 0 {
		return gate.JudgeGoal(windows, want, minutes, each, r.Limits), minutes
	}
	return append(gate.Judge(windows, want, r.Limits), gate.JudgeMinutes(minutes, each, r.Limits)...), minutes
}

// strict reports whether a stage that was not good makes the whole run fail, also in a
// plan that looks for limits. In the plans for the goal each step must be good: none of
// them is above it.
func (r *run) strict(s step, verdict string) bool {
	_, goal := plan.ForGoal(r.manifest.Profile)
	_, each := EachOf(r.manifest.Profile, s.Stage)
	return goal && each && (verdict == Missed || verdict == Useless && !shortened(s))
}

// GoalOf answers whether a run has met the goal. Only an hour of it with everything that
// it asks for, in a run that is a PASS, does. It is nil for a plan without the goal.
func GoalOf(profile string, res *Result) *Goal {
	part, ok := plan.ForGoal(profile)
	if !ok {
		return nil
	}
	g := &Goal{Verdict: GoalNotRun, Part: part, Why: "no hold at the rate of the goal has run"}
	var held, failed *StageResult
	for i := range res.Stages {
		s := &res.Stages[i]
		if s.Verdict == Missed && s.Phase != plan.Rising && s.Phase != plan.Recovery && failed == nil {
			failed = s
		}
		if s.Phase == plan.Confirmed && math.Abs(s.Level.Sends-plan.QualifyingRate*part) < 1e-6 && (held == nil || len(s.Minutes) > len(held.Minutes)) {
			held = s
		}
	}
	if held != nil {
		g.Stage, g.Minutes = held.Name, len(held.Minutes)
		for _, m := range held.Minutes {
			g.Confirmed += m.Confirmed
		}
		if g.Minutes > 0 {
			g.PerSecond = float64(g.Confirmed) / float64(60*g.Minutes)
		}
	}
	needed := plan.GoalMinutes
	if part < 1 {
		needed = 5
	}
	switch {
	case held != nil && held.Verdict == Missed:
		g.Verdict, g.Why = GoalMissed, held.Name+": "+held.Why
	case held == nil && failed != nil:
		g.Verdict, g.Why = GoalMissed, "the backend did not get to the rate of the goal: "+failed.Name+": "+failed.Why
	case held == nil:
	case held.Verdict != Met:
		g.Why = held.Name + " shows nothing: " + held.Why
	case g.Minutes < needed:
		g.Why = fmt.Sprintf("%s had %d full minutes, and %d are needed", held.Name, g.Minutes, needed)
	case res.Verdict == audit.Fail:
		g.Verdict, g.Why = GoalMissed, "the hold was healthy, but the run was not"
	case res.Verdict != audit.Pass:
		g.Why = "the run is not valid"
	case part < 1:
		g.Held = true
		g.Why = fmt.Sprintf("this was %g of the load. At this size everything was met, and that says nothing about the full size", part)
	default:
		g.Verdict, g.Why, g.Held = GoalMet, "", true
	}
	return g
}
