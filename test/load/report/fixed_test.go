package report

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

// supposed writes the files of a run that nobody has made: the way that the search
// goes if the backend takes only so much.
func supposed(t *testing.T, m search.Model) (run string) {
	t.Helper()
	timeline, err := plan.New(plan.Fixed200, plan.Options{Faults: true})
	if err != nil {
		t.Fatal(err)
	}
	m.Notice, m.Extra, m.Waits = 130*time.Second, 2*time.Hour, m.Sends > 0
	way := m.Try(timeline)
	run = t.TempDir()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var stages []control.StageResult
	var placed []control.Placed
	verdicts := map[search.Health]string{search.Healthy: control.Met, search.Missed: control.Missed, search.Invalid: control.Useless, search.Critical: control.Missed}
	for i, x := range way.Ran {
		s := control.StageResult{Name: x.Stage.Name, Index: i, Phase: x.Stage.Phase, Row: x.Stage.Row, Level: x.Level, From: x.From.Seconds(), To: x.To.Seconds(), Verdict: verdicts[x.Health], Why: x.Why}
		if x.Stage.Check == plan.CheckNone {
			s.Verdict = control.Watched
		}
		stages = append(stages, s)
		placed = append(placed, control.Placed{Command: worker.Command{Index: i, Stage: x.Stage, Start: start.Add(x.From)}, From: x.From.Seconds()})
	}
	write(t, run, control.ManifestFile, control.Manifest{RunID: "INVENTED", Profile: plan.Fixed200, Start: start, Timeline: timeline})
	write(t, run, control.ResultFile, control.Result{RunID: "INVENTED", Verdict: audit.Fail, Stages: stages, Axes: way.Axes, Audit: &audit.Report{}, Seconds: stages[len(stages)-1].To})
	many(t, filepath.Join(run, control.StagesFile), placed)
	return run
}

func TestReportOfAFixedCrowd(t *testing.T) {
	for name, c := range map[string]struct {
		model search.Model
		want  []string
		not   []string
	}{
		"a limit": {search.Model{Sends: 11_200}, []string{
			"**SERVER_LIMIT_REACHED**: with these users, the backend has reached its limit",
			"| Messages, held for long | 200,000 users, 1,000 calls | 11,000 messages/s",
			"**confirmed**: healthy for 30 min in one piece", "small steps of 500 messages/s",
			"### What was broken on purpose", "faults_bookie |",
		}, []string{"Connections alone", "Everything together", "confirmation incomplete"}},
		"no limit": {search.Model{}, []string{"**LOWER_BOUND_ONLY**", "the limit of the backend is higher and not known"}, []string{"SERVER_LIMIT"}},
		"a crowd that is too large": {search.Model{Users: 160_000}, []string{
			"**CROWD_NOT_HEALTHY**", "A smaller crowd is never given as one",
		}, []string{"**confirmed**", "What was broken on purpose"}},
	} {
		r, err := Make(supposed(t, c.model), "")
		if err != nil {
			t.Fatal(err)
		}
		text := r.Markdown()
		for _, w := range c.want {
			if !strings.Contains(text, w) {
				t.Errorf("%s: %q is missing", name, w)
			}
		}
		for _, w := range c.not {
			if strings.Contains(text, w) {
				t.Errorf("%s: %q is there", name, w)
			}
		}
		if t.Failed() {
			t.Log(text)
		}
	}
}
