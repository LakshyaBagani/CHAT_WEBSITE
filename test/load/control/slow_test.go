package control

import (
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

// A thousandth of the goal, against a backend that is well and against one whose answers
// take three seconds. Both get the same messages, and both confirm enough in the minute.
// Only the time since the plan shows that the second one is not good, and then the whole run
// is not good either.
func TestASlowBackendDoesNotReachTheGoal(t *testing.T) {
	t.Parallel()
	crowd := plan.Level{Users: 201, Senders: 201, Sends: plan.QualifyingRate / 1000}
	up := plan.Stage{Name: "up", Phase: plan.Rising, Ramp: 10 * time.Second, Hold: 20 * time.Second, Level: crowd}
	hold := plan.Stage{Name: "confirm", Phase: plan.Confirmed, Hold: 80 * time.Second, Level: crowd}
	for name, c := range map[string]struct {
		slow    time.Duration
		verdict string
		goal    string
		why     string
	}{
		// One full minute is not enough for the goal, so this run is not good either.
		"well": {0, Met, GoalNotRun, "1 full minutes, and 5 are needed"},
		"slow": {3 * time.Second, Missed, GoalMissed, hold.Name + ": "},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := &script{}
			st := newSearch(t, s)
			users := monitor.Value(crowd.Users)
			st.options.Watch = &seer{state: monitor.State{Connected: &users}}
			st.options.Site.Profile = plan.BKSmall
			st.options.timeline[0].Level = crowd
			st.options.Limits.FirstTry = 0.98 // a busy machine must not decide this test
			s.next = func(n int, _ []search.Outcome, _ search.Room) []plan.Stage {
				switch n {
				case 0:
					return []plan.Stage{up}
				case 1: // it is asked some seconds before
					time.AfterFunc(decideAhead, func() { st.backend.Break(fake.Faults{Slow: c.slow}) })
					return []plan.Stage{hold}
				}
				return nil
			}
			res, err := Run(t.Context(), st.options)
			if err != nil {
				t.Fatal(err)
			}
			var held *StageResult
			for i := range res.Stages {
				if res.Stages[i].Name == hold.Name {
					held = &res.Stages[i]
				}
			}
			if held == nil || len(held.Minutes) != 1 {
				t.Fatalf("no full minute: %+v", res.Stages)
			}
			m := held.Minutes[0]
			if math.Abs(float64(m.Due)-m.Planned) > 2 || float64(m.Sent) < 0.99*m.Planned {
				t.Errorf("planned %.0f, but written %d and sent %d", m.Planned, m.Due, m.Sent)
			}
			if held.Verdict != c.verdict {
				t.Errorf("the hold is %s: %s", held.Verdict, held.Why)
			}
			g := res.Goal
			if g == nil || g.Verdict != c.goal || g.Held || !strings.Contains(g.Why, c.why) {
				t.Errorf("the goal: %+v", g)
			}
			if res.Verdict != audit.Fail || !has(res.Why, "the goal was "+c.goal) {
				t.Errorf("the run is %s: %v", res.Verdict, res.Why)
			}
			late := slices.ContainsFunc(gate.Failed(held.Checks), func(x gate.Check) bool { return strings.Contains(x.Name, "within two seconds after the plan") })
			if want := int64(math.Round(m.Planned)); late != (c.slow > 0) || late && m.InTime > want/10 {
				t.Errorf("%d of %d were in time, and the gates that failed are %v", m.InTime, want, gate.Failed(held.Checks))
			}
			if res.Audit == nil || res.Audit.Verdict != audit.Pass {
				t.Errorf("the audit: %+v", res.Audit)
			}
		})
	}
}
