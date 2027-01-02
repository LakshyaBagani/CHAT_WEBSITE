// Package report puts together what a run has shown: how the backend did at
// each level of load, what the audit says, and what became too slow first.
package report

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// Row is what the users have seen in a stage.
type Row struct {
	Stage   string       `json:"stage"`
	Verdict string       `json:"verdict"`
	Why     string       `json:"why,omitempty"`
	Windows int          `json:"windows"` // that were found; without any, the numbers are not known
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

	Planned    float64      `json:"planned_per_s"`
	Confirmed  float64      `json:"confirmed_per_s"`
	Direct50   stats.Number `json:"direct_p50_ms"`
	Direct95   stats.Number `json:"direct_p95_ms"`
	Group50    stats.Number `json:"group_p50_ms"`
	Group95    stats.Number `json:"group_p95_ms"`
	TwoTicks50 stats.Number `json:"two_ticks_p50_ms"`
	TwoTicks95 stats.Number `json:"two_ticks_p95_ms"`
	TwoTicks99 stats.Number `json:"two_ticks_p99_ms"`
	Audit      *audit.Stage `json:"audit,omitempty"` // of the messages that were written in it
}

// Report is everything about a run.
type Report struct {
	Manifest control.Manifest `json:"manifest"`
	Result   control.Result   `json:"result"`
	Rows     []Row            `json:"rows"`
	Servers  []Servers        `json:"servers,omitempty"`
	Monitor  *monitor.Summary `json:"monitor,omitempty"`
	Families []Family         `json:"families,omitempty"` // of a run that imitates a day
	Goal     *Goal            `json:"goal,omitempty"`     // of a plan for the goal
	Missing  []string         `json:"missing,omitempty"`  // what is not known, and why

	windows   []stats.Window
	placed    map[int]control.Placed // by the number of the stage
	decisions []control.Decision
	prices    *budget.Prices
	talk      *talk.Profile // nil: the texts were of one size
	repaired  []repairEvent
	waited    []wait // how old the oldest work was, in the order of time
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
	err = scan(path, func(v T) { list = append(list, v) })
	return list, err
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
	r.windows = windows
	placed, err := lines[control.Placed](filepath.Join(run, control.StagesFile))
	r.placed = map[int]control.Placed{}
	for _, p := range placed {
		r.placed[p.Index] = p // the last one counts: the others were replaced before they began
	}
	if r.searched() {
		if err != nil {
			r.miss("When the stages were planned is not known for all of them", err)
		}
		r.search(run)
	}
	r.people(run)
	r.repairs(run)
	for i, s := range r.Result.Stages {
		x := row(s, within(windows, s.From, s.To))
		next := s.Index + 1 // a wave has several numbers
		if i+1 < len(r.Result.Stages) {
			next = r.Result.Stages[i+1].Index
		}
		x.Audit = audited(r.Result.Audit, s.Index, next)
		r.Rows = append(r.Rows, x)
	}
	length := time.Duration(r.Result.Seconds * float64(time.Second))
	if n := len(windows); n > 0 {
		length = max(length, time.Duration(windows[n-1].Index+1)*stats.Width)
	}
	if watched == "" {
		r.goal("")
		return r, nil
	}
	start, end := r.Manifest.Start, r.Manifest.Start.Add(length)
	var seen monitor.Summary
	switch err := read(filepath.Join(watched, monitor.SummaryFile), &seen); {
	case err != nil:
		r.miss("What the monitor has seen is missing", err)
		r.goal("")
		return r, nil
	case seen.From.After(end) || seen.To.Before(start):
		return nil, fmt.Errorf("report: the monitor of %s has watched another run, from %s to %s", watched, seen.From.Format(time.DateTime), seen.To.Format(time.DateTime))
	case seen.From.After(start):
		r.miss(fmt.Sprintf("The monitor began %v after the run", seen.From.Sub(start).Round(time.Second)), nil)
	case end.Sub(seen.To) >= stats.Width: // the last window is seldom full, so end can be a little late
		r.miss(fmt.Sprintf("The monitor ended %v before the run", end.Sub(seen.To).Round(time.Second)), nil)
	}
	r.Monitor = &seen
	if r.Servers, r.waited, err = servers(filepath.Join(watched, monitor.ReadingsFile), start, r.Rows); err != nil {
		r.miss("Numbers of the servers are missing", err)
	}
	r.goal(filepath.Join(watched, monitor.ReadingsFile))
	return r, nil
}

// audited adds up what the audit says about the stages from one number to
// another.
func audited(a *audit.Report, from, to int) *audit.Stage {
	if a == nil || a.Stages == nil {
		return nil
	}
	sum := &audit.Stage{}
	for i := from; i < to; i++ {
		if s := a.Stages[i]; s != nil {
			sum.Planned += s.Planned
			sum.Confirmed += s.Confirmed
			sum.Missing += s.Missing
			sum.Duplicates += s.Duplicates
			sum.OutOfOrder += s.OutOfOrder
		}
	}
	return sum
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
	r := Row{Stage: s.Name, Verdict: s.Verdict, Why: s.Why, Windows: len(windows), From: s.From, To: s.To}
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
	both := gate.Times(windows, phone.TwoTicks)
	r.Direct50, r.Direct95 = stats.Number(direct.Millis(0.5)), stats.Number(direct.Millis(0.95))
	r.Group50, r.Group95 = stats.Number(group.Millis(0.5)), stats.Number(group.Millis(0.95))
	r.TwoTicks50, r.TwoTicks95, r.TwoTicks99 = stats.Number(both.Millis(0.5)), stats.Number(both.Millis(0.95)), stats.Number(both.Millis(0.99))
	missed, due := gate.Missed(windows)
	r.Missed = 100 * missed
	r.Planned, r.Confirmed = float64(due)/seconds, float64(gate.Sum(windows, phone.Confirmed))/seconds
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

// digits writes a number with so many digits, and never as a power of ten.
func digits(f float64, n int) string {
	if f >= math.Pow10(n-1) {
		return fmt.Sprintf("%.0f", f)
	}
	return fmt.Sprintf("%.*g", n, f)
}

// Markdown is the report for people.
func (r *Report) Markdown() string {
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	m := r.Manifest
	line("# Load test %s: %s\n", m.RunID, r.Result.Verdict)
	line("Profile `%s`, %s, %.0f minutes, code `%s`.\n", m.Profile, m.Start.UTC().Format("2006-01-02 15:04 MST"), r.Result.Seconds/60, m.Version)
	line("The messages were in BookKeeper. They stay for 30 days: %v.\n", m.KeepHistory)
	for _, why := range r.Result.Why {
		line("- %s", why)
	}
	if r.Result.Stopped != "" {
		line("- The run ended early: %s", r.Result.Stopped)
	}
	for _, what := range r.Missing {
		line("- **Not complete.** %s", what)
	}
	r.aboutTheGoal(line)
	if r.searched() {
		r.axes(line)
		return r.details(&b)
	}
	if best := r.Result.Best; best != nil {
		line("\n**Highest load with all goals met:** %d users online and %s messages/s (`%s`).", best.Level.Users, digits(best.Level.Sends, 4), best.Name)
	} else {
		line("\n**No level of load met all goals.**")
	}
	if broke := r.Result.Broke; broke != nil {
		line("**It broke** at %d users and %s messages/s (`%s`): %s.", broke.Level.Users, digits(broke.Level.Sends, 4), broke.Name, broke.Why)
	}
	return r.details(&b)
}

// details follow the summary and are the same for all profiles.
func (r *Report) details(b *strings.Builder) string {
	line := func(format string, args ...any) { fmt.Fprintf(b, format+"\n", args...) }
	r.repairTable(line)
	r.day(line)
	r.features(line)
	line("\n## Stage by stage\n")
	line("All numbers are measured. Times are in milliseconds. *Tick* is the time until the sender sees a message as sent, *direct* and *group* until the other side shows it.\n")
	line("| Stage | Result | Users | Messages/s | Copies/s | Calls | Tick p50 | Tick p95 | Tick p99 | Direct p99 | Group p99 | Missed first try |")
	line("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, x := range r.Rows {
		if x.Windows == 0 {
			line("| %s | %s |%s", x.Stage, x.Verdict, strings.Repeat(" – |", 10))
			continue
		}
		line("| %s | %s | %d | %s | %s | %s | %s | %s | %s | %s | %s | %.2f%% |", x.Stage, x.Verdict, x.Users, digits(x.Sends, 4), digits(x.Copies, 4), digits(x.Calls+x.InRooms, 3), ms(x.Tick50), ms(x.Tick95), ms(x.Tick99), ms(x.Direct), ms(x.Group), x.Missed)
	}
	line("\nPlanned and confirmed messages, and times as p50 / p95 / p99. *Two ticks* is the time until the sender sees that the message has arrived. The last three columns are copies of the messages that were written in the stage, as the audit has found them at the end.\n")
	line("| Stage | Planned/s | Confirmed/s | Direct | Group | Two ticks | Missing | Twice | Wrong order |")
	line("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, x := range r.Rows {
		found := "– | – | –"
		if a := x.Audit; a != nil {
			found = fmt.Sprintf("%d | %d | %d", a.Missing, a.Duplicates, a.OutOfOrder)
		}
		if x.Windows == 0 {
			line("| %s |%s %s |", x.Stage, strings.Repeat(" – |", 5), found)
			continue
		}
		line("| %s | %s | %s | %s / %s / %s | %s / %s / %s | %s / %s / %s | %s |", x.Stage, digits(x.Planned, 4), digits(x.Confirmed, 4),
			ms(x.Direct50), ms(x.Direct95), ms(x.Direct), ms(x.Group50), ms(x.Group95), ms(x.Group), ms(x.TwoTicks50), ms(x.TwoTicks95), ms(x.TwoTicks99), found)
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
	r.eachMinute(line)

	if len(r.Result.Signs) > 0 {
		line("\n## What went wrong while the run went on, in order\n")
		for _, s := range r.Result.Signs {
			who := ""
			if s.Tool {
				who = " (the load tool, not the backend)"
			}
			line("- after %s%s: %s", time.Duration(s.Elapsed*float64(time.Second)).Round(time.Second), who, s.What)
		}
	}
	r.machines(line)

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
			{"**Missing copies**", a.Missing}, {"Copies for people who could not connect at the end: not judged", a.Unfetched}, {"**Shown twice**", a.Duplicates}, {"**Shown in the wrong order**", a.OutOfOrder}, {"**Seen by the wrong person**", a.Wrong}, {"**Written by nobody**", a.Unknown},
			{"Chats of two people with ticks", a.Ticks}, {"**Ticks for messages that did not arrive**", a.FalseTicks}, {"**Chats without a tick for a message that arrived**", a.MissingTicks},
		} {
			line("| %s | %d |", x.name, x.n)
		}
	}
	if r.Monitor != nil {
		r.watched(line)
	}
	return public(b.String())
}

// secrets are what a report for everybody must not show: addresses of machines, of
// databases and of people, and the numbers that AWS gives to machines and accounts.
var secrets = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}\b(?::\d+)?|[\w.-]+\.amazonaws\.com\b|\bi-[0-9a-f]{8,17}\b|\b\d{12}\b|\bip(?:-\d{1,3}){4}\b|[\w.+-]+@[\w-]+\.[\w.]+`)

func public(text string) string { return secrets.ReplaceAllString(text, "[hidden]") }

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
