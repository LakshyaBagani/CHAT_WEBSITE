// Package report puts together what a run has shown: how the backend did at
// each level of load, what the audit says, and what became too slow first.
package report

import (
	"bufio"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// Row is what the users have seen in a stage.
type Row struct {
	Stage   string       `json:"stage"`
	Verdict string       `json:"verdict"`
	Why     string       `json:"why,omitempty"`
	From    float64      `json:"from_s"`
	To      float64      `json:"to_s"`
	Users   int64        `json:"users"` // online at the end
	Writers int64        `json:"writers"`
	Sends   float64      `json:"sends_per_s"`
	Copies  float64      `json:"copies_per_s"`
	Calls   float64      `json:"calls"`
	InRooms float64      `json:"people_in_group_calls"`
	Tick50  stats.Number `json:"tick_p50_ms"`
	Tick95  stats.Number `json:"tick_p95_ms"`
	Tick99  stats.Number `json:"tick_p99_ms"`
	Direct  stats.Number `json:"direct_p99_ms"`
	Group   stats.Number `json:"group_p99_ms"`
	Missed  float64      `json:"missed_pct"` // not confirmed on the first try
	Lost    int64        `json:"lost_connections"`
	Dropped int64        `json:"dropped_calls"`
}

// Report is everything about a run.
type Report struct {
	Manifest control.Manifest `json:"manifest"`
	Result   control.Result   `json:"result"`
	Rows     []Row            `json:"rows"`
	Monitor  *monitor.Summary `json:"monitor,omitempty"`
	Missing  []string         `json:"missing,omitempty"` // what is not known, and why
}

func read(path string, v any) error {
	raw, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(raw, v)
	}
	if err != nil {
		return fmt.Errorf("report: %s: %w", filepath.Base(path), err)
	}
	return nil
}

// lines reads a file up to its end or its first broken line.
func lines[T any](path string) (list []T, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("report: %w", err)
	}
	defer func() { _ = f.Close() }()
	scan := bufio.NewScanner(f)
	scan.Buffer(nil, 64<<20)
	for scan.Scan() {
		var v T
		if err := json.Unmarshal(scan.Bytes(), &v); err != nil {
			return list, fmt.Errorf("report: %s: %w", filepath.Base(path), err)
		}
		list = append(list, v)
	}
	return list, scan.Err()
}

// Make reads the folder of a run and that of the monitor. The second may be
// empty. After a crash, parts are missing. Then the report says so: what is there
// can be all that shows the reason.
func Make(run, watched string) (*Report, error) {
	r := &Report{}
	if err := read(filepath.Join(run, control.ManifestFile), &r.Manifest); err != nil {
		return nil, err
	}
	if err := read(filepath.Join(run, control.ResultFile), &r.Result); err != nil {
		r.miss("How the run ended is not known. After a crash of the controller, \"load audit -fetch\" brings what the workers have", err)
		r.Result = control.Result{RunID: r.Manifest.RunID, Verdict: audit.Invalid, Why: []string{"the run has no result"}}
	}
	windows, err := lines[stats.Window](filepath.Join(run, control.WindowsFile))
	if err != nil {
		r.miss("Numbers of the run are missing", err)
	}
	for _, s := range r.Result.Stages {
		r.Rows = append(r.Rows, row(s, within(windows, s.From, s.To)))
	}
	length := time.Duration(r.Result.Seconds * float64(time.Second))
	if n := len(windows); n > 0 {
		length = max(length, time.Duration(windows[n-1].Index+1)*stats.Width)
	}
	if watched == "" {
		return r, nil
	}
	start, end := r.Manifest.Start, r.Manifest.Start.Add(length)
	var seen monitor.Summary
	switch err := read(filepath.Join(watched, monitor.SummaryFile), &seen); {
	case err != nil:
		r.miss("What the monitor has seen is missing", err)
		return r, nil
	case seen.From.After(end) || seen.To.Before(start):
		return nil, fmt.Errorf("report: the monitor of %s has watched another run, from %s to %s", watched, seen.From.Format(time.DateTime), seen.To.Format(time.DateTime))
	case seen.From.After(start):
		r.miss(fmt.Sprintf("The monitor began %v after the run", seen.From.Sub(start).Round(time.Second)), nil)
	case end.Sub(seen.To) >= stats.Width: // the last window is seldom full, so end can be a little late
		r.miss(fmt.Sprintf("The monitor ended %v before the run", end.Sub(seen.To).Round(time.Second)), nil)
	}
	r.Monitor = &seen
	return r, nil
}

func (r *Report) miss(what string, err error) {
	if err != nil {
		what += " (" + err.Error() + ")"
	}
	r.Missing = append(r.Missing, what+".")
}

// within are the windows that lie in a part of the run.
func within(windows []stats.Window, from, to float64) []stats.Window {
	width := stats.Width.Seconds()
	return slices.DeleteFunc(slices.Clone(windows), func(w stats.Window) bool {
		return float64(w.Index)*width < from-width/2 || float64(w.Index+1)*width > to+width/2
	})
}

func row(s control.StageResult, windows []stats.Window) Row {
	r := Row{Stage: s.Name, Verdict: s.Verdict, Why: s.Why, From: s.From, To: s.To}
	if len(windows) == 0 {
		return r
	}
	seconds := float64(len(windows)) * stats.Width.Seconds()
	active := func(kinds ...fleet.Cohort) (n float64) {
		for _, k := range kinds {
			n += float64(gate.Sum(windows, "call_active_ms_"+string(k)))
		}
		return n / 1000 / seconds
	}
	last := windows[len(windows)-1].Gauges
	sent := gate.Sum(windows, phone.Sent)
	r.Users, r.Writers = last["online"], last["senders"]
	r.Sends, r.Copies = float64(sent)/seconds, float64(gate.Sum(windows, phone.Copies))/seconds
	r.Calls = active(fleet.DirectAudio, fleet.DirectVideo, fleet.RelayAudio, fleet.RelayVideo, fleet.PairAudio, fleet.PairVideo)
	r.InRooms = active(fleet.GroupAudio, fleet.GroupVideo)
	tick := gate.Times(windows, phone.Tick)
	r.Tick50, r.Tick95, r.Tick99 = stats.Number(tick.Millis(0.5)), stats.Number(tick.Millis(0.95)), stats.Number(tick.Millis(0.99))
	direct, group := gate.Times(windows, phone.Direct), gate.Times(windows, phone.InGroup)
	r.Direct, r.Group = stats.Number(direct.Millis(0.99)), stats.Number(group.Millis(0.99))
	missed, _ := gate.Missed(windows)
	r.Missed = 100 * missed
	r.Lost = gate.Sum(windows, phone.Lost)
	for _, k := range fleet.AllCohorts {
		r.Dropped += gate.Sum(windows, "call_dropped_"+string(k))
	}
	return r
}

func ms(n stats.Number) string {
	if math.IsNaN(float64(n)) { // there was nothing to measure
		return "–"
	}
	return fmt.Sprintf("%.0f", float64(n))
}

// Markdown is the report for people.
func (r *Report) Markdown() string {
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	m := r.Manifest
	line("# Load test %s: %s\n", m.RunID, r.Result.Verdict)
	line("Profile `%s`, %s, %.0f minutes, code `%s`.\n", m.Profile, m.Start.UTC().Format("2006-01-02 15:04 MST"), r.Result.Seconds/60, m.Version)
	for _, why := range r.Result.Why {
		line("- %s", why)
	}
	if r.Result.Stopped != "" {
		line("- The run ended early: %s", r.Result.Stopped)
	}
	for _, what := range r.Missing {
		line("- **Not complete.** %s", what)
	}
	if best := r.Result.Best; best != nil {
		line("\n**Highest load with all goals met:** %d users online and %.4g messages/s (`%s`).", best.Level.Users, best.Level.Sends, best.Name)
	} else {
		line("\n**No level of load met all goals.**")
	}
	if broke := r.Result.Broke; broke != nil {
		line("**It broke** at %d users and %.4g messages/s (`%s`): %s.", broke.Level.Users, broke.Level.Sends, broke.Name, broke.Why)
	}

	line("\n## Stage by stage\n")
	line("Times are in milliseconds. *Tick* is the time until the sender sees a message as sent, *direct* and *group* until the other side shows it.\n")
	line("| Stage | Result | Users | Messages/s | Copies/s | Calls | Tick p50 | Tick p95 | Tick p99 | Direct p99 | Group p99 | Missed first try |")
	line("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, x := range r.Rows {
		line("| %s | %s | %d | %.4g | %.4g | %.3g | %s | %s | %s | %s | %s | %.2f%% |", x.Stage, x.Verdict, x.Users, x.Sends, x.Copies, x.Calls+x.InRooms, ms(x.Tick50), ms(x.Tick95), ms(x.Tick99), ms(x.Direct), ms(x.Group), x.Missed)
	}
	missed := false
	for _, x := range r.Rows {
		if x.Why != "" {
			if !missed {
				line("\nWhat was missed:\n")
				missed = true
			}
			line("- `%s`: %s", x.Stage, x.Why)
		}
	}

	if len(r.Result.Whole) > 0 {
		line("\n## The run as a whole\n")
		for _, c := range r.Result.Whole {
			mark := "✓"
			if !c.OK {
				mark = "✕"
			}
			line("- %s %s", mark, c)
		}
	}

	if a := r.Result.Audit; a != nil {
		line("\n## Did every message arrive?\n")
		line("The audit compares what every phone has written down: **%s**.\n", a.Verdict)
		line("| | |\n|---|---:|")
		for _, x := range []struct {
			name string
			n    int64
		}{
			{"Messages written", a.Planned}, {"Confirmed by the server", a.Confirmed}, {"Refused", a.Refused}, {"Without an answer until the end", a.Unsent},
			{"Copies that had to arrive", a.Expected}, {"Copies that arrived", a.Arrived}, {"Of them after being offline", a.ArrivedLate},
			{"Of them only at the next connection, although the phone was connected", a.Overdue},
			{"**Missing copies**", a.Missing}, {"**Shown twice**", a.Duplicates}, {"**Shown in the wrong order**", a.OutOfOrder}, {"**Seen by the wrong person**", a.Wrong}, {"**Written by nobody**", a.Unknown},
		} {
			line("| %s | %d |", x.name, x.n)
		}
	}
	if r.Monitor != nil {
		r.watched(line)
	}
	return b.String()
}

const (
	mostIncidents = 25
	mostProblems  = 25
)

func (r *Report) watched(line func(string, ...any)) {
	start := r.Manifest.Start
	since := func(t time.Time) string { return t.Sub(start).Round(time.Second).String() }
	line("\n## What became too slow or full, in order\n")
	n := 0
	for _, i := range r.Monitor.Incidents {
		if i.From.Before(start) && !i.To.IsZero() && i.To.Before(start) {
			continue // before the run
		}
		if n++; n > mostIncidents {
			line("- … and more: see `incidents.jsonl`")
			break
		}
		end := "until the end"
		if !i.To.IsZero() {
			end = "for " + i.To.Sub(i.From).Round(time.Second).String()
		}
		line("- after %s, %s: %s (worst value %.4g)", since(i.From), end, i.String(), i.Peak)
	}
	if n == 0 {
		line("Nothing.")
	}
	line("\n## Errors and warnings in the logs\n")
	line("| Service | Level | Times | First | Machines | What |\n|---|---|---:|---|---:|---|")
	n = 0
	for _, p := range r.Monitor.Problems {
		if p.Last.Before(start) {
			continue // the same
		}
		if n++; n > mostProblems {
			line("| … | | | | | see `monitor.json` |")
			break
		}
		line("| %s | %s | %d | %s | %d | %s |", p.Service, p.Level, p.Count, since(p.First), len(p.Hosts), strings.ReplaceAll(p.Kind, "|", `\|`))
	}
	var total, bad int64
	for _, levels := range r.Monitor.Lines {
		for level, n := range levels {
			total += n
			if level == logs.Error {
				bad += n
			}
		}
	}
	line("\n%d lines were collected from %d programs, %d of them are errors.", total, len(r.Monitor.Lines), bad)
	if r.Monitor.Broken > 0 {
		line("\n%d lines could not be read.", r.Monitor.Broken)
	}
	if hosts := slices.Sorted(maps.Keys(r.Monitor.Silent)); len(hosts) > 0 {
		for i, h := range hosts {
			if at := r.Monitor.Silent[h]; at.IsZero() {
				hosts[i] += " (all of them)"
			} else {
				hosts[i] += fmt.Sprintf(" (after %s)", since(at))
			}
		}
		line("\n**Lines of these machines are missing:** %s.", strings.Join(hosts, ", "))
	}
	if r.Monitor.Holes > 0 {
		line("\n%d times Prometheus did not give all values for the charts.", r.Monitor.Holes)
	}
	if len(r.Monitor.NoValues) > 0 {
		line("\nThese signals never had a value, so nothing is known about them: %s.", strings.Join(r.Monitor.NoValues, ", "))
	}
	if len(r.Monitor.Clocks) > 0 {
		line("\nClocks that were off: %v ms. Compare times between these machines with care.", r.Monitor.Clocks)
	}
}

// Period is when a stage began and ended, since the start of the run.
func Period(run, stage string) (from, to time.Duration, err error) {
	var result control.Result
	if err := read(filepath.Join(run, control.ResultFile), &result); err != nil {
		return 0, 0, err
	}
	var names []string
	for _, s := range result.Stages {
		if s.Name == stage {
			return time.Duration(s.From * float64(time.Second)), time.Duration(s.To * float64(time.Second)), nil
		}
		names = append(names, s.Name)
	}
	return 0, 0, fmt.Errorf("report: the run had no stage %q, only %s", stage, strings.Join(names, ", "))
}
