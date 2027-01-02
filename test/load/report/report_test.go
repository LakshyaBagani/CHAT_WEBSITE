package report

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

func write(t *testing.T, dir, name string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, name), append(raw, '\n'), 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// folders are those of a run with two stages, and of its monitor.
func folders(t *testing.T) (run, watched string) {
	t.Helper()
	dir := t.TempDir()
	run, watched = filepath.Join(dir, "run"), filepath.Join(dir, "monitor")
	for _, d := range []string{run, watched} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Date(2026, 12, 26, 1, 0, 0, 0, time.UTC)
	level := func(users int, sends float64) plan.Level { return plan.Level{Users: users, Sends: sends} }
	stages := []control.StageResult{
		{Name: "users_100", Level: level(100, 10), From: 0, To: 30, Verdict: control.Met},
		{Name: "users_200", Index: 1, Level: level(200, 20), From: 30, To: 60, Verdict: control.Missed, Why: "single tick p99 is 900 ms, want at most 250"},
	}
	write(t, run, control.ManifestFile, control.Manifest{RunID: "r1", Profile: "small", KeepHistory: true, Start: start})
	write(t, run, control.ResultFile, control.Result{
		RunID: "r1", Verdict: audit.Fail, Why: []string{"users_200: single tick"}, Best: &stages[0], Stages: stages, Seconds: 60,
		Audit: &audit.Report{Verdict: audit.Pass, Planned: 900, Expected: 1000, Arrived: 1000, Stages: map[int]*audit.Stage{0: {Planned: 300}, 1: {Planned: 600, Missing: 7}}},
		Signs: []control.Sign{{Elapsed: 41, What: "a disk is full"}, {Elapsed: 50, Tool: true, What: "worker a is too busy"}},
		Whole: []gate.Check{{Name: "messages refused", Most: true, OK: true}, {Name: "pair_audio calls that were good", Limit: 1}},
	})
	r := stats.NewRecorder(start)
	for s := range 60 {
		at := start.Add(time.Duration(s) * time.Second)
		n, tick := 10, 20*time.Millisecond
		if s >= 30 {
			n, tick = 20, 900*time.Millisecond
		}
		for range n {
			r.Count(at, phone.Due, 1)
			r.Count(at, phone.Sent, 1)
			r.Count(at, phone.Copies, 3)
			r.Count(at, phone.FirstTry, 1)
			r.Count(at, phone.Confirmed, 1)
			r.Time(phone.TwoTicks, at, at.Add(30*time.Millisecond))
			r.Time(phone.Tick, at, at.Add(tick))
		}
		r.Count(at, "call_active_ms_direct_audio", 5000)
	}
	r.End(func() map[string]int64 { return map[string]int64{"online": 200} })
	f, err := os.Create(filepath.Join(run, control.WindowsFile))
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range r.Since(0) {
		if err := json.NewEncoder(f).Encode(w); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	write(t, watched, monitor.SummaryFile, monitor.Summary{
		Incidents: []monitor.Incident{
			{Rule: "old", Text: "before the run", From: start.Add(-time.Hour), To: start.Add(-time.Minute)},
			{Rule: "busy_machine", Text: "a machine is busy", From: start.Add(35 * time.Second), Peak: 0.97},
		},
		From: start.Add(-time.Hour), To: start.Add(time.Hour),
		Problems: []monitor.Problem{
			{Service: "user", Level: logs.Error, Kind: "an old problem", Count: 99, First: start.Add(-time.Hour), Last: start.Add(-time.Minute)},
			{Service: "chat", Level: logs.Error, Kind: "append | failed", Count: 7, First: start.Add(40 * time.Second), Last: start.Add(50 * time.Second), Hosts: []string{"app-1"}},
		},
		Lines:  map[string]map[logs.Level]int64{"chat": {logs.Error: 7, logs.Info: 93}},
		Silent: map[string]time.Time{"app-2": start.Add(20 * time.Second), "app-3": {}}, Broken: 3,
	})
	write(t, watched, monitor.ReadingsFile, monitor.Reading{Time: start.Add(40 * time.Second), Values: map[string]map[string]monitor.Value{
		"store_work":      {`{kind="entries"}`: 22, `{kind="changes"}`: 60, `{kind="bytes"}`: 24000},
		"kafka_oldest":    {`{topic="chat.fanout"}`: 1.5},
		"host_cpu":        {`{cluster="app",host="app-1"}`: 0.4, `{cluster="app",host="app-2"}`: 0.6, `{cluster="bookie",host="bookie-1"}`: 0.3},
		"host_memory":     {`{cluster="app",host="app-1"}`: 0.5},
		"host_network_in": {`{cluster="app",host="app-1"}`: 2e6},
	}})
	return run, watched
}

func TestReport(t *testing.T) {
	run, watched := folders(t)
	r, err := Make(run, watched)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Rows) != 2 {
		t.Fatalf("%d rows", len(r.Rows))
	}
	first, second := r.Rows[0], r.Rows[1]
	if first.Sends != 10 || first.Copies != 30 || first.Calls != 5 || second.Sends != 20 || first.Tick99 > 25 || second.Tick99 < 800 || second.Users != 200 {
		t.Errorf("rows: %+v, %+v", first, second)
	}
	text := r.Markdown()
	for _, want := range []string{
		"# Load test r1: FAIL", "The messages were in BookKeeper. They stay for 30 days: true.", "100 users online and 10 messages/s (`users_100`)", "| users_200 | missed | 200 | 20 | 60 |", "- `users_200`: single tick p99 is 900 ms",
		"| **Missing copies** | 0 |", "- after 35s, until the end: a machine is busy (worst value 0.97)", `| chat | error | 7 | 40s | 1 | append \| failed |`, "100 lines were collected from 1 programs, 7 of them are errors",
		"| users_200 | 20 | 20 | – / – / – | – / – / – | 3", " | 7 | 0 | 0 |", "| users_200 | 1.10 | 3.00 | 1200 | 1.5 s | 60%, 50%, –, 2/– | 30%, –, –, –/– |",
		"- after 41s: a disk is full", "- after 50s (the load tool, not the backend): worker a is too busy",
		"- ✓ messages refused is 0, want at most 0", "- ✕ pair_audio calls that were good is 0, want at least 1", "3 lines could not be read", "app-2 (after 20s), app-3 (all of them)",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("%q is missing in\n%s", want, text)
		}
	}
	if strings.Contains(text, "before the run") || strings.Contains(text, "an old problem") || strings.Contains(text, "Not complete") {
		t.Errorf("the report has something from before the run, or misses something:\n%s", text)
	}

	dir := filepath.Dir(run)
	t.Chdir(dir)
	if err := WriteExport(dir, r, "run", watched); err != nil { // both kinds of paths
		t.Fatal(err)
	}
	var e Export
	if err := read(filepath.Join(dir, ExportFile), &e); err != nil {
		t.Fatal(err)
	}
	if len(e.Files) != 5 || e.Verdict != "FAIL" || e.Files[0].Path != "run/manifest.json" || len(e.Files[0].SHA256) != 64 || e.Files[0].Bytes == 0 {
		t.Errorf("export: %+v", e)
	}
	from, to, err := Period(run, "users_200")
	if err != nil || from != 30*time.Second || to != time.Minute {
		t.Errorf("period %v to %v, %v", from, to, err)
	}
	if _, _, err := Period(run, "nothing"); err == nil || !strings.Contains(err.Error(), "users_100") {
		t.Errorf("got %v", err)
	}
}

// After a crash, the report has what is there.
func TestReportOfHalfARun(t *testing.T) {
	start := time.Date(2026, 12, 26, 1, 0, 0, 0, time.UTC)
	watch := func(from, to time.Duration) func(t *testing.T, run, watched string) {
		return func(t *testing.T, _, watched string) {
			write(t, watched, monitor.SummaryFile, monitor.Summary{From: start.Add(from), To: start.Add(to)})
		}
	}
	remove := func(name string) func(t *testing.T, run, watched string) {
		return func(t *testing.T, run, watched string) {
			dir := run
			if name == monitor.SummaryFile || name == monitor.ReadingsFile {
				dir = watched
			}
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, c := range map[string]struct {
		change func(t *testing.T, run, watched string)
		want   string // in the report, or in the error
		rows   int
		fails  bool
	}{
		"no monitor":  {remove(monitor.SummaryFile), "What the monitor has seen is missing", 2, false},
		"no numbers":  {remove(control.WindowsFile), "Numbers of the run are missing", 2, false},
		"no readings": {remove(monitor.ReadingsFile), "Numbers of the servers are missing", 2, false},
		"no result":   {remove(control.ResultFile), "How the run ended is not known", 0, false},
		"no manifest": {remove(control.ManifestFile), "manifest.json", 0, true},
		"half a line at the end": {func(t *testing.T, run, _ string) {
			path := filepath.Join(run, control.WindowsFile)
			raw, err := os.ReadFile(path)
			if err == nil {
				err = os.WriteFile(path, raw[:len(raw)-100], 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
		}, "Numbers of the run are missing", 2, false},
		"watched from the middle":  {watch(20*time.Second, time.Hour), "The monitor began 20s after the run", 2, false},
		"watched until the middle": {watch(-time.Hour, 40*time.Second), "The monitor ended 20s before the run", 2, false},
		"watched a later run":      {watch(time.Hour, 2*time.Hour), "has watched another run", 0, true},
		"watched an earlier run":   {watch(-2*time.Hour, -time.Hour), "has watched another run", 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			run, watched := folders(t)
			c.change(t, run, watched)
			r, err := Make(run, watched)
			if c.fails {
				if err == nil || !strings.Contains(err.Error(), c.want) {
					t.Errorf("got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if text := r.Markdown(); len(r.Rows) != c.rows || !strings.Contains(text, "**Not complete.** "+c.want) {
				t.Errorf("%d rows in\n%s", len(r.Rows), text)
			}
		})
	}
}

func TestMonitorThatEndedTooEarly(t *testing.T) {
	for _, c := range []struct {
		name  string
		early time.Duration
		say   bool
	}{
		{"at the end", 0, false},
		{"within the last window", stats.Width - time.Second, false},
		{"a window before", stats.Width, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			run, watched := folders(t) // the run takes a minute
			start := time.Date(2026, 12, 26, 1, 0, 0, 0, time.UTC)
			write(t, watched, monitor.SummaryFile, monitor.Summary{From: start.Add(-time.Hour), To: start.Add(time.Minute - c.early)})
			r, err := Make(run, watched)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(strings.Join(r.Missing, " "), "The monitor ended"); got != c.say {
				t.Errorf("said so: %v, want %v: %q", got, c.say, r.Missing)
			}
		})
	}
}
