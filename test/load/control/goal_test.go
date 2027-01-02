package control

import (
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// theHour is the hold at the rate of the goal, with this many full minutes.
func theHour(part float64, minutes int, verdict, why string) StageResult {
	s := StageResult{Name: "throughput_10100_confirm", Phase: plan.Confirmed, Level: plan.Level{Users: 201_000, Sends: plan.QualifyingRate * part}, Verdict: verdict, Why: why}
	for range minutes {
		s.Minutes = append(s.Minutes, gate.Minute{Confirmed: int64(606_000 * part)})
	}
	return s
}

// Only an hour in which everything was met, in a run without any other fault and at full
// size, is the goal. Whatever did not run is never a pass.
func TestTheGoalIsMetOnlyByTheWholeHour(t *testing.T) {
	slow := StageResult{Name: "throughput_8000", Phase: plan.Throughput, Verdict: Missed, Why: "the single tick is slow", Level: plan.Level{Sends: 8000}}
	for name, c := range map[string]struct {
		profile string
		stages  []StageResult
		run     audit.Verdict
		want    string
		why     string
		minutes int
	}{
		"the whole hour":             {plan.BK300, []StageResult{theHour(1, 60, Met, "")}, audit.Pass, GoalMet, "", 60},
		"in the smaller fleet":       {plan.BK200, []StageResult{theHour(1, 60, Met, "")}, audit.Pass, GoalMet, "", 60},
		"a minute is missing":        {plan.BK300, []StageResult{theHour(1, 59, Met, "")}, audit.Pass, GoalNotRun, "59 full minutes", 59},
		"the hour was missed":        {plan.BK300, []StageResult{theHour(1, 60, Missed, "the worst minute")}, audit.Pass, GoalMissed, "the worst minute", 60},
		"the tool failed":            {plan.BK300, []StageResult{theHour(1, 60, Useless, "a worker was away")}, audit.Invalid, GoalNotRun, "a worker was away", 60},
		"messages were lost":         {plan.BK300, []StageResult{theHour(1, 60, Met, "")}, audit.Fail, GoalMissed, "the run was not", 60},
		"the run is not valid":       {plan.BK300, []StageResult{theHour(1, 60, Met, "")}, audit.Invalid, GoalNotRun, "not valid", 60},
		"nothing has run":            {plan.BK300, nil, audit.Invalid, GoalNotRun, "has run", 0},
		"a lower step was the limit": {plan.BK300, []StageResult{slow}, audit.Fail, GoalMissed, "throughput_8000: the single tick is slow", 0},
		"a laptop never meets it":    {plan.BKSmall, []StageResult{theHour(0.001, 60, Met, "")}, audit.Pass, GoalNotRun, "says nothing about the full size", 60},
		"another plan has no goal":   {plan.FixedSmall, []StageResult{theHour(1, 60, Met, "")}, audit.Pass, "", "", 0},
	} {
		g := GoalOf(c.profile, &Result{Verdict: c.run, Stages: c.stages})
		if c.want == "" {
			if g != nil {
				t.Errorf("%s: %+v", name, g)
			}
			continue
		}
		if g == nil || g.Verdict != c.want || !strings.Contains(g.Why, c.why) || (g.Why == "") != (c.want == GoalMet) || g.Held != (c.want == GoalMet || name == "a laptop never meets it") || g.Minutes != c.minutes {
			t.Errorf("%s: %+v", name, g)
		}
	}
	if g := GoalOf(plan.BK300, &Result{Verdict: audit.Pass, Stages: []StageResult{theHour(1, 60, Met, "")}}); g.PerSecond != 10_100 || g.Confirmed != 36_360_000 {
		t.Errorf("%+v", g)
	}
}
