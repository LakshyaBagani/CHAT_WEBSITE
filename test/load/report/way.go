package report

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

// step is what a stage was for on the way to a limit. The charts read it from
// stages.json, so each word is written only here.
type step string

const (
	growing      step = "growing" // on the way to the next load, which is judged after it
	wayUp        step = "the way up; the load itself was healthy"
	plannedStep  step = "planned step"
	firstFailure step = "first failure"
	goingBack    step = "back to a healthy load"
	smallStep    step = "small step"
	between      step = "load in between" // where there are no small steps
	nextFailure  step = "failure near the limit"
	longHold     step = "long hold"
	burstStep    step = "burst"
	afterBurst   step = "after a burst"
	easyStep     step = "fewer messages, until no work waits"
	waitingStep  step = "nothing may grow"
	repairStep   step = "kept low for a repair" // it shows nothing about its load
	notValid     step = "not valid"             // the load tool did not do its part
)

// above says whether a load is higher in what a phase makes bigger.
func above(phase plan.Phase, a, b plan.Level) bool {
	switch phase {
	case plan.Throughput, plan.Confirmed, plan.Bursts, plan.Faults:
		return a.Sends > b.Sends
	case plan.Connections:
		return a.Users > b.Users
	default:
		return a.Users > b.Users || a.Sends > b.Sends
	}
}

// coarse is the first load of the plan that failed.
func coarse(a *search.Axis) *search.Point {
	if a.Coarse != nil {
		return a.Coarse
	}
	return a.Failed // of a run that made no small steps
}

// steps names the stages of a phase, by their number.
func (r *Report) steps(phase plan.Phase) map[int]step {
	names := map[int]step{}
	a := r.axis(phase)
	if a == nil {
		return names
	}
	small := between
	if a.Step.Users > 0 || a.Step.Sends > 0 {
		small = smallStep
	}
	var mine []control.StageResult
	for _, s := range r.Result.Stages {
		if s.Phase == phase {
			mine = append(mine, s)
		}
	}
	first, best := coarse(a), a.Fixed
	failed := false
	for i, s := range mine {
		what := plannedStep
		if failed {
			what = small
		}
		switch higher := above(phase, s.Level, best); {
		case s.Verdict == control.Watched:
			what = burstStep
		case plan.Named(s.Name, "_repair"):
			what = repairStep
		case plan.Named(s.Name, "_recover"):
			what = afterBurst
		case plan.Named(s.Name, "_ease"):
			what = easyStep
		case s.Verdict == control.Useless:
			what = notValid
		case plan.Named(s.Name, "_wait"):
			what = waitingStep
		case first != nil && slices.Contains(first.Stages, s.Index):
			what, failed = firstFailure, true
		case r.ramp(s) && s.Verdict == control.Missed && !isFailed(a, s) && r.heldAfter(s, mine[i+1:]):
			what = wayUp
		case plan.Named(s.Name, "_confirm"), phase == plan.Confirmed && !r.ramp(s):
			what = longHold
		case failed && s.Verdict == control.Missed && higher:
			what = nextFailure
		case failed && !higher:
			what = goingBack
		case s.Verdict == control.Met && above(phase, best, s.Level) && same(s.Level, a.Fixed):
			what = goingBack // the axis is over
		case r.ramp(s) && i+1 < len(mine) && same(mine[i+1].Level, s.Level):
			what = growing
		case s.Verdict == control.Met && higher:
			best = s.Level
		}
		names[s.Index] = what
	}
	return names
}

// isFailed says whether a stage is the lowest failure of a phase.
func isFailed(a *search.Axis, s control.StageResult) bool {
	return a.Failed != nil && slices.Contains(a.Failed.Stages, s.Index)
}

// heldAfter says whether the load of a stage, or a higher one, was held and healthy
// later in its phase. Then the search does not count that the way up to it failed.
func (r *Report) heldAfter(s control.StageResult, later []control.StageResult) bool {
	return slices.ContainsFunc(later, func(x control.StageResult) bool {
		return x.Verdict == control.Met && !r.ramp(x) && !above(s.Phase, s.Level, x.Level)
	})
}

// ramp says whether a stage only grew.
func (r *Report) ramp(s control.StageResult) bool {
	p, ok := r.placed[s.Index]
	return ok && p.Stage.Hold == 0
}

// confirmed says for how long the best load was held in one piece, or why that
// does not count as confirmed. A few healthy minutes are not enough.
func (r *Report) confirmed(a *search.Axis) (seconds float64, missing string) {
	if a.Best == nil {
		return 0, "no load was healthy"
	}
	names := r.steps(a.Phase)
	tried := "it was not held for longer"
	good := false
	for _, s := range r.Result.Stages {
		if s.Phase != a.Phase || !same(s.Level, a.Best.Level) || names[s.Index] != longHold {
			continue
		}
		long := s.To - s.From
		p, known := r.placed[s.Index]
		switch {
		case s.Verdict != control.Met:
			good, tried = false, fmt.Sprintf("the long hold was %s after %s: %s", s.Verdict, lasted(long), cmp.Or(s.Why, "no reason was written down"))
		case known && long < 0.95*p.Stage.Length().Seconds():
			good, tried = false, fmt.Sprintf("the long hold ended after %s of %s", lasted(long), lasted(p.Stage.Length().Seconds()))
		default:
			good, seconds = true, long
		}
	}
	if held := a.Best.Seconds; !good && held >= longEnough.Seconds() && !slices.ContainsFunc(a.Best.Stages, func(i int) bool { return names[i] == longHold }) {
		good, seconds = true, held // the reference has its own long hold, a row of the plan
	}
	switch {
	case !good && r.Result.Stopped != "":
		return 0, tried + "; the run ended early: " + r.Result.Stopped
	case !good && slices.Contains([]search.Ceiling{search.Clock, search.Money, search.Safety, search.Tool}, a.Ceiling):
		return 0, tried + "; what ended the growth: " + ceilings[a.Ceiling]
	case !good:
		return 0, tried
	case r.Result.Audit == nil:
		return 0, fmt.Sprintf("it was healthy for %s, but there is no audit, so nobody knows whether every message arrived", lasted(seconds))
	case r.later(a.Best) != "":
		return 0, "it was fast enough, but " + strings.ReplaceAll(r.later(a.Best), "**", "")
	case r.Result.Verdict == audit.Invalid:
		return 0, "the load tool did not do all of its part, so the run is INVALID"
	}
	return seconds, ""
}

// confirmation says it in one sentence.
func (r *Report) confirmation(a *search.Axis) string {
	seconds, missing := r.confirmed(a)
	switch {
	case a.Phase == plan.Rising:
		return "the waves only look for it, and the reference holds it for longer"
	case a.Phase == plan.Throughput && r.fixedCrowd():
		return "only a short look: the row for the long hold says what is confirmed"
	case missing != "":
		return "**confirmation incomplete**: " + missing
	case a.Incomplete != "": // the search itself was not sure
		return "**confirmation incomplete**: " + a.Incomplete
	case seconds < longEnough.Seconds():
		return fmt.Sprintf("held once more in one piece for %s: a short plan, so still a *screen*", lasted(seconds))
	default:
		return fmt.Sprintf("**confirmed**: healthy for %s in one piece", lasted(seconds))
	}
}

// ways tells how each limit was found.
func (r *Report) ways(line func(string, ...any)) {
	if !slices.ContainsFunc(r.Result.Axes, func(a search.Axis) bool { return ran(&a) && a.Phase != plan.Reference }) {
		return
	}
	line("\n### The way to each limit\n")
	if r.fixedCrowd() {
		line("All users stay online. After the first rate that failed, the run goes down until the backend is well, holds the last healthy rate once more, and grows again in small steps. Then the highest healthy rate is held for longer; if it fails there, a lower one is tried. Loads are planned; times and p99 are measured.")
	} else {
		line("After the first load that failed, the run goes back to the last healthy one, holds it once more, and grows again in small steps until it fails a second time or would reach the load that has failed already. Then the best one is held for longer. Loads are planned; times and p99 are measured.")
	}
	for _, p := range r.parts() {
		a := r.axis(p.phase)
		if !ran(a) || p.phase == plan.Reference || p.phase == plan.Bursts || p.phase == plan.Faults {
			continue
		}
		line("\n**%s.** %s\n", p.name, r.story(a))
		r.wayTable(line, p.phase)
	}
}

func (r *Report) story(a *search.Axis) string {
	var parts []string
	say := func(format string, args ...any) { parts = append(parts, fmt.Sprintf(format, args...)) }
	names := r.steps(a.Phase)
	small, second := 0, (*control.StageResult)(nil)
	for i, s := range r.Result.Stages {
		if s.Phase != a.Phase {
			continue
		}
		switch names[s.Index] {
		case smallStep, between:
			small++
		case nextFailure:
			if second == nil {
				second = &r.Result.Stages[i]
			}
		}
	}
	first := coarse(a)
	switch {
	case first == nil:
		say("No load failed.")
	default:
		say("The first load that failed: %s (%s).", load(a.Phase, first.Level), cmp.Or(first.Why, string(first.Health)))
	}
	switch stepped := a.Step.Users > 0 || a.Step.Sends > 0; {
	case stepped && small+btoi(second != nil) > 0:
		say("Then small steps of %s; %d of them were healthy.", stepOf(a), small)
	case stepped:
		say("Small steps of %s were planned, but none was run.", stepOf(a))
	case first != nil && small > 0:
		say("There were no small steps. Healthy loads in between: %d.", small)
	case first != nil:
		say("There were no small steps.")
	}
	switch {
	case second != nil:
		say("The second failure: %s (%s).", load(a.Phase, second.Level), cmp.Or(second.Why, second.Verdict))
	case small > 0:
		say("None of them failed, so the limit is between the best one and the first that failed.")
	}
	if a.Best != nil {
		say("The best healthy load: %s; %s.", load(a.Phase, a.Best.Level), r.confirmation(a))
	} else {
		say("No load was healthy.")
	}
	return strings.ReplaceAll(strings.Join(parts, " "), "\n", " ")
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func stepOf(a *search.Axis) string {
	switch a.Phase {
	case plan.Throughput, plan.Confirmed, plan.Bursts, plan.Faults:
		return some(a.Step.Sends) + " messages/s"
	case plan.Connections:
		return whole(float64(a.Step.Users)) + " users"
	default:
		return fmt.Sprintf("%s users and %s messages/s", whole(float64(a.Step.Users)), some(a.Step.Sends))
	}
}

func (r *Report) wayTable(line func(string, ...any), phase plan.Phase) {
	names := r.steps(phase)
	line("| After | What | Load (planned) | Lasted | Result | Single tick p99 (measured) | Why |\n|---:|---|---|---:|---|---:|---|")
	for i, s := range r.Result.Stages {
		if s.Phase != phase || names[s.Index] == growing {
			continue
		}
		line("| %s | %s | %s | %s | %s | %s | %s |", clock(s.From), names[s.Index], load(phase, s.Level), lasted(s.To-s.From), s.Verdict, r.tick99(i), cell(s.Why))
	}
}

func (r *Report) tick99(row int) string {
	if r.Rows[row].Windows == 0 {
		return "–"
	}
	return millis(r.Rows[row].Tick99)
}

// faults tells what was broken on purpose, and how the backend took it.
func (r *Report) faults(line func(string, ...any)) {
	if !slices.ContainsFunc(r.Result.Stages, func(s control.StageResult) bool { return s.Phase == plan.Faults }) {
		return
	}
	line("\n### What was broken on purpose\n")
	line("The first two minutes after a fault are not judged; then all goals must be met again. *%s* means that nobody knows whether the fault was there, so it shows nothing.\n", control.Useless)
	line("| After | Stage | Load (planned) | Result | Single tick p99 (measured) | Why |\n|---:|---|---|---|---:|---|")
	for i, s := range r.Result.Stages {
		if s.Phase == plan.Faults && !r.ramp(s) {
			line("| %s | %s | %s | %s | %s | %s |", clock(s.From), cell(s.Name), load(s.Phase, s.Level), s.Verdict, r.tick99(i), cell(s.Why))
		}
	}
}
