package report

import (
	"encoding/csv"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

func folder(t *testing.T) string {
	t.Helper()
	if dir := os.Getenv(SampleDir); dir != "" {
		return dir
	}
	return t.TempDir()
}

// table reads stages.csv: the values by the name of the stage and of the column.
func table(t *testing.T, run string) map[string]map[string]string {
	t.Helper()
	f, err := os.Open(filepath.Join(run, StagesCSV))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	list, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	all := map[string]map[string]string{}
	for _, x := range list[1:] {
		one := map[string]string{}
		for i, name := range list[0] {
			one[name] = x[i]
		}
		all[one["stage"]] = one
	}
	return all
}

func TestSearchedRun(t *testing.T) {
	run, watched := searchedRun(t, folder(t))
	r, err := Make(run, watched)
	if err != nil {
		t.Fatal(err)
	}
	text := r.Markdown()
	if os.Getenv(SampleDir) != "" {
		if err := os.WriteFile(filepath.Join(run, "report.md"), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{
		"| Reference | nothing: users, messages and calls grew together (a smaller crowd: 34,000 users) | 34,000 users, 1,360 messages/s, 170 calls; 20 min |",
		"| Messages alone | 34,000 users, 170 calls (a smaller crowd) | 2,380 messages/s; 20 min |", "3,400 messages/s; missed; slow, but healthy again after it", "2,448 messages/s; missed; single tick p99",
		"| Connections alone | 1,360 messages/s, written and read by 34,000 users; 170 calls", "114,000 users; 12 min", "*setting*: a configured limit, not what the backend could do",
		"| Everything together |", "34,000 users, 1,360 messages/s, 170 calls; 4 min, a screen", "38,080 users, 1,940 messages/s, 190 calls; 9 min |",
		"while it grew", "- rows 27 to 74: the crowd is smaller than planned", "10 of the 77 rows of the plan were run, and the search has added 38 stages",
		"- added by the search, 171,000 users, 1,360 messages/s, 170 calls: the Connection servers take no more", "a calculation from prices of 2027-01-01, not the bill",
		"after the burst (messages alone, 3,400 messages/s)", "| Missing copies; shown twice; wrong order; wrong person | 0; 0; 0; 0 |", "back to the last healthy load",
		"messages/s confirmed (measured for 20 min); **confirmed**: healthy for 20 min in one piece",
		"The first load that failed: 2,720 messages/s", "Then small steps of 68 messages/s; 5 of them were healthy. The second failure: 2,448 messages/s",
		"**confirmation incomplete**: the long hold ended after 6 min of 15 min; what ended the growth: the time", "No load failed. The best healthy load: 114,000 users",
		"| failure near the limit | 2,448 messages/s |", "The mix is our own assumption. Nobody has measured it at a messenger",
		"| photo | 50% |", "| quick | 1 to 64 | 35% |", "| first reaction | 4 | 3.9 |", "copies, 9.4%; the plan wants 10% |", "| Not ready in time: the message went out as a text |",
		"this is no test of AWS", "| chat on app-3 (stopped) | a program has ended |", "diagnose, after", "done after 30 s", "| 4.33 min | yes, with",
		"| Upload of a GIF as a GIF | **UNSUPPORTED** |", "| Sticker | **UNSUPPORTED** |",
		"at most 160.00 USD with tax", "| Note at 100 USD, which stops nothing (calculated) | the forecast was above it after", "Growth had to stop before a forecast of 150",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("%q is missing in\n%s", want, text[:strings.Index(text, "## Stage by stage")])
		}
	}
	for _, not := range []string{"(MISSING)", "%!", "Highest load with all goals met", "Not complete", "e+0", "NaN", "- after 1m0s, row_1: met"} {
		if strings.Contains(text, not) {
			t.Errorf("%q is in the report", not)
		}
	}
	if strings.Index(text, "What the run was looking for") > strings.Index(text, "Stage by stage") {
		t.Error("the summary is not at the top")
	}

	if err := r.WriteStages(run); err != nil {
		t.Fatal(err)
	}
	stages := table(t, run)
	if len(stages) != 48 {
		t.Errorf("%d stages", len(stages))
	}
	for stage, want := range map[string]map[string]string{
		"throughput_2380":    {"row": "", "phase": "throughput", "step": "small step", "verdict": "met", "planned_messages_per_s_at_end": "2380", "planned_ramp_s": "0", "planned_hold_s": "240", "refused": "0", "audit_missing_copies": "0", "planned_calls": "170", "calls": "170", "calls_of_first_two": "1"},
		"connections_114000": {"step": "planned step", "planned_users": "114000", "users": "114000", "planned_users_who_write_or_read": "34000"},
		"row_7":              {"step": "first failure", "row": "7", "verdict": "missed", "planned_users": "47500", "planned_ramp_s": "300", "measured_s": "270"},
	} {
		for name, v := range want {
			if stages[stage][name] != v {
				t.Errorf("%s: %s is %q, want %q", stage, name, stages[stage][name], v)
			}
		}
	}
	raw, err := os.ReadFile(filepath.Join(run, StagesJSON))
	if err != nil {
		t.Fatal(err)
	}
	var list []map[string]any
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatal(err)
	}
	if len(list) != 48 || list[8]["row"] != nil || list[8]["stage"] != "between_1" || list[8]["offered_per_s"].(float64) < 1000 {
		t.Errorf("%d stages, the ninth is %v", len(list), list[8])
	}
}

// What was not measured or not run must never look like a result.
func TestSearchedRunWithoutNumbers(t *testing.T) {
	all := t.TempDir()
	searchedRun(t, all)
	for name, c := range map[string]struct {
		change func(t *testing.T, run, watched string) string // the folder of the monitor
		want   []string
		empty  []string // columns of stages.csv
	}{
		"no numbers of the phones": {func(t *testing.T, run, watched string) string {
			remove(t, run, control.WindowsFile)
			return watched
		}, []string{"| Reference | best: 34,000 users, 1,360 messages/s, 170 calls | not measured |", "| Repeats and refusals | not measured |"},
			[]string{"users", "calls", "offered_per_s", "tick_p99_ms", "refused", "repeats", "dropped_calls", "delivered_copies_per_s"}},
		"no monitor": {func(*testing.T, string, string) string { return "" },
			[]string{"| Work that waited | not measured |"}, []string{"heavy_writes_per_message", "waiting_tasks_highest", "oldest_waiting_work_s"}},
		"no signals": {func(t *testing.T, _, watched string) string {
			write(t, watched, monitor.ReadingsFile, monitor.Reading{Time: rowStart, Values: map[string]map[string]monitor.Value{"kafka_oldest": {"{}": monitor.Value(math.NaN())}}})
			return watched
		}, []string{"| Work that waited | not measured |"}, []string{"heavy_writes_per_message", "waiting_tasks_highest", "oldest_waiting_work_s"}},
		"no plan of the stages": {func(t *testing.T, run, watched string) string {
			remove(t, run, control.StagesFile)
			return watched
		}, []string{"When the stages were planned is not known"}, []string{"planned_ramp_s", "planned_messages_per_s", "planned_copies_per_s"}},
		"no prices": {func(t *testing.T, run, watched string) string {
			remove(t, run, control.PricesFile)
			return watched
		}, []string{"| Cost | not known"}, nil},
		"ended before the axes": {func(t *testing.T, run, watched string) string {
			var result control.Result
			if err := read(filepath.Join(run, control.ResultFile), &result); err != nil {
				t.Fatal(err)
			}
			result.Stages, result.Axes, result.Audit, result.Stopped = result.Stages[:8], result.Axes[:1], nil, "somebody has stopped it"
			write(t, run, control.ResultFile, result)
			return watched
		}, []string{
			"| Reference | **not run**: the run ended before: somebody has stopped it |", "| Messages alone | **not run**", "| Connections alone | **not run**", "| Everything together | **not run**",
			"| Back to the first two users | **not run**", "**not known: there is no audit**", "- rows 27 to 77: the run ended early: somebody has stopped it",
		}, []string{"audit_missing_copies"}},
		"the search has left no result": {func(t *testing.T, run, watched string) string {
			var result control.Result
			if err := read(filepath.Join(run, control.ResultFile), &result); err != nil {
				t.Fatal(err)
			}
			result.Axes = nil
			write(t, run, control.ResultFile, result)
			return watched
		}, []string{"| Reference | **no result**: it was started"}, nil},
		"no result": {func(t *testing.T, run, watched string) string {
			remove(t, run, control.ResultFile)
			return watched
		}, []string{"The run is INVALID", "| Reference | **not run**: no reason was written down", "0 of the 77 rows"}, nil},
		"copies are missing in the best stage": {func(t *testing.T, run, watched string) string {
			var result control.Result
			if err := read(filepath.Join(run, control.ResultFile), &result); err != nil {
				t.Fatal(err)
			}
			result.Audit.Stages[result.Axes[1].Best.Stages[0]].Missing = 3
			write(t, run, control.ResultFile, result)
			return watched
		}, []string{"170 calls; 20 min; **the audit found 3 missing, 0 doubled and 0 wrongly ordered copies in it**"}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if err := os.CopyFS(dir, os.DirFS(all)); err != nil {
				t.Fatal(err)
			}
			run, watched := filepath.Join(dir, "run"), filepath.Join(dir, "monitor")
			r, err := Make(run, c.change(t, run, watched))
			if err != nil {
				t.Fatal(err)
			}
			text := r.Markdown()
			for _, want := range c.want {
				if !strings.Contains(text, want) {
					t.Errorf("%q is missing in\n%s", want, text[:strings.Index(text, "## Stage by stage")])
				}
			}
			if err := r.WriteStages(run); err != nil {
				t.Fatal(err)
			}
			for stage, x := range table(t, run) {
				for _, column := range c.empty {
					if v, ok := x[column]; !ok || v != "" {
						t.Errorf("%s of %s is %q, but nothing was measured", column, stage, v)
					}
				}
			}
		})
	}
}

func remove(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.Remove(filepath.Join(dir, name)); err != nil {
		t.Fatal(err)
	}
}

func TestCalm(t *testing.T) {
	ages := func(list ...float64) (all []wait) {
		for i, age := range list {
			all = append(all, wait{10 * float64(i), age})
		}
		return all
	}
	for _, c := range []struct {
		name   string
		waited []wait
		want   float64 // after 10 s; below zero: not seen
	}{
		{"never busy", ages(0, 0, 0, 0, 0, 0), 0},
		{"calm after a while", ages(9, 9, 9, 1, 1, 1, 1), 20},
		{"busy again", ages(9, 9, 1, 9, 1, 1, 1, 1), 30},
		{"not calm for long enough", ages(9, 9, 1, 1), -1},
		{"nothing measured", nil, -1},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := calm(c.waited, 10)
			if c.want < 0 != math.IsNaN(got) || c.want >= 0 && got != c.want {
				t.Errorf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestCeilingsAreExplained(t *testing.T) {
	for _, c := range []search.Ceiling{search.Goal, search.Down, search.Setting, search.Tool, search.Money, search.Clock, search.Safety, search.Top} {
		if ceilings[c] == "" {
			t.Errorf("%q has no explanation", c)
		}
	}
}

func TestSmallNumbersOfTheReport(t *testing.T) {
	for _, c := range []struct{ got, want string }{
		{whole(1234567), "1,234,567"}, {whole(999), "999"}, {whole(-1000), "-1,000"}, {whole(math.NaN()), "–"}, {some(0.2), "0.2"}, {some(1360), "1,360"},
		{digits(12345.6, 4), "12346"}, {digits(1.23456, 4), "1.235"}, {lasted(480), "8 min"}, {lasted(40), "40 s"},
		{held(240), "4 min, a screen"}, {held(480), "8 min"},
		{load(plan.Combined, plan.Level{Users: 10, Sends: 1, PairCalls: 2, GroupRooms: 1}), "10 users, 1 messages/s, 2 calls, 1 group calls"},
	} {
		if c.got != c.want {
			t.Errorf("got %q, want %q", c.got, c.want)
		}
	}
}

// A worker counts what goes wrong with files only when it does.
func TestNothingWentWrongWithFiles(t *testing.T) {
	r := &Report{windows: []stats.Window{{Counts: map[string]int64{filesDue: 3}}}}
	if a, b := r.count(filesFailed), r.count("refused"); a != "0" || b != "not counted" {
		t.Errorf("%q, %q", a, b)
	}
	if r.windows = []stats.Window{{Counts: map[string]int64{"sent": 3}}}; r.count(filesFailed) != "not counted" {
		t.Error("this run had no files")
	}
}
