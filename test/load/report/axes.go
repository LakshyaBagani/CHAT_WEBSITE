package report

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

const (
	// A healthy load that was held for a shorter time is a screen: it was tried,
	// but it does not show what the backend can do for long.
	longEnough = 8 * time.Minute
	// Work that waits for less time than this is normal. The rule late_copies of
	// the monitor has the same limit.
	calmAge = 5.0 // seconds
	calmFor = 30.0

	mostDecisions = 80
)

// part is a row of the summary.
type part struct {
	phase plan.Phase
	name  string
}

// fixedParts are those of a search with a fixed crowd, in the order in which they
// run.
var fixedParts = []part{
	{plan.Rising, "Waves"},
	{plan.Reference, "Reference"},
	{plan.Throughput, "Messages, short looks"},
	{plan.Confirmed, "Messages, held for long"},
	{plan.Bursts, "Bursts"},
	{plan.Faults, "Broken on purpose"},
}

// classes says what each of them means.
var classes = map[search.Class]string{
	search.ServerLimit:    "with these users, the backend has reached its limit",
	search.LowerBound:     "everything that was tried was healthy, so the limit of the backend is higher and not known",
	search.GeneratorLimit: "the load tool did not write what it should. This says nothing about the limit of the backend",
	search.BudgetStop:     "the money or the time was over before a limit was found",
	search.SafetyStop:     "the run did not go on for safety. This is no limit of the messages",
	search.CriticalAbort:  "the run was ended at once, because of wrong data or a danger",
	search.NoCrowd:        "no rate was healthy with all users online, so there is no result. A smaller crowd is never given as one",
}

func (r *Report) fixedCrowd() bool { return r.Manifest.Timeline.Fixed() }

// parts are the rows of the summary, in the order in which they run.
func (r *Report) parts() []part {
	if r.fixedCrowd() {
		return fixedParts
	}
	return allParts
}

var allParts = []part{
	{plan.Rising, "Waves"},
	{plan.Reference, "Reference"},
	{plan.Throughput, "Messages alone"},
	{plan.Connections, "Connections alone"},
	{plan.Combined, "Everything together"},
}

// ceilings says what each of them means.
var ceilings = map[search.Ceiling]string{
	search.Goal:    "a goal was missed; the backend still worked. A limit of the backend",
	search.Down:    "a part of the backend did not work any more. A limit of the backend",
	search.Setting: "a configured limit, not what the backend could do",
	search.Tool:    "the load tool could do no more; the backend may take more",
	search.Money:   "the money; the backend may take more",
	search.Clock:   "the time; the backend may take more",
	search.Safety:  "stopped for safety: disk space, waiting work or old numbers",
	search.Top:     "none: the highest planned load was healthy, so the limit is higher",
}

// searched says whether the run looked for more than one limit.
func (r *Report) searched() bool {
	return len(r.Result.Axes) > 0 ||
		slices.ContainsFunc(r.Manifest.Timeline, func(s plan.Stage) bool { return s.Phase != plan.NoPhase }) ||
		slices.ContainsFunc(r.Result.Stages, func(s control.StageResult) bool { return s.Phase != plan.NoPhase })
}

// search reads what only the report of such a run needs.
func (r *Report) search(run string) {
	var err error
	if r.decisions, err = lines[control.Decision](filepath.Join(run, control.DecisionsFile)); err != nil {
		r.miss("Decisions of the search are missing", err)
	}
	r.money(run)
}

// whole writes a number with a comma between the thousands.
func whole(n float64) string {
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return "–"
	}
	s := fmt.Sprintf("%.0f", math.Abs(n))
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	if n < 0 {
		return "-" + s
	}
	return s
}

// some is for numbers that can be small.
func some(n float64) string {
	if math.Abs(n) < 100 {
		return fmt.Sprintf("%.3g", n)
	}
	return whole(n)
}

func lasted(seconds float64) string {
	if seconds < 60 {
		return fmt.Sprintf("%.0f s", seconds)
	}
	return fmt.Sprintf("%.3g min", seconds/60)
}

func clock(seconds float64) string {
	return time.Duration(seconds * float64(time.Second)).Round(time.Second).String()
}

// cell makes text safe for a table.
func cell(s string) string {
	return strings.NewReplacer("|", `\|`, "\n", " ").Replace(s)
}

// load names the parts of a level that the phase has changed.
func load(phase plan.Phase, l plan.Level) string {
	switch phase {
	case plan.Throughput, plan.Confirmed, plan.Bursts, plan.Faults:
		return some(l.Sends) + " messages/s"
	case plan.Connections:
		return whole(float64(l.Users)) + " users"
	default:
		text := fmt.Sprintf("%s users, %s messages/s, %s calls", whole(float64(l.Users)), some(l.Sends), whole(float64(l.PairCalls)))
		if l.GroupRooms > 0 {
			text += fmt.Sprintf(", %d group calls", l.GroupRooms)
		}
		return text
	}
}

func fixed(a search.Axis) string {
	l := a.Fixed
	var text string
	switch a.Phase {
	case plan.Throughput, plan.Confirmed, plan.Bursts, plan.Faults:
		text = fmt.Sprintf("%s users, %s calls", whole(float64(l.Users)), whole(float64(l.PairCalls)))
	case plan.Connections:
		text = fmt.Sprintf("%s messages/s, written and read by %s users; %s calls", some(l.Sends), whole(float64(l.Crowd())), whole(float64(l.PairCalls)))
	default:
		text = "nothing: users, messages and calls grew together"
	}
	if a.Label != "" {
		text += " (" + a.Label + ")"
	}
	return text
}

// later says what the audit has found in the stages of a point. A stage is
// judged while the run goes on, and the audit comes at the end.
func (r *Report) later(p *search.Point) string {
	if r.Result.Audit == nil {
		return ""
	}
	sum := audit.Stage{}
	for _, i := range p.Stages {
		if s := r.Result.Audit.Stages[i]; s != nil {
			sum.Missing += s.Missing
			sum.Duplicates += s.Duplicates
			sum.OutOfOrder += s.OutOfOrder
		}
	}
	if sum.Missing+sum.Duplicates+sum.OutOfOrder == 0 {
		return ""
	}
	return fmt.Sprintf("**the audit found %d missing, %d doubled and %d wrongly ordered copies in it**", sum.Missing, sum.Duplicates, sum.OutOfOrder)
}

func held(seconds float64) string {
	if seconds < longEnough.Seconds() {
		return lasted(seconds) + ", a screen"
	}
	return lasted(seconds)
}

// point is one cell about a load and how it went.
func (r *Report) point(phase plan.Phase, p *search.Point, more ...string) string {
	if p == nil {
		return "–"
	}
	parts := append([]string{load(phase, p.Level)}, more...)
	if s := r.later(p); s != "" {
		parts = append(parts, s)
	}
	return cell(strings.Join(slices.DeleteFunc(parts, func(s string) bool { return s == "" }), "; "))
}

func (r *Report) axis(phase plan.Phase) *search.Axis {
	for i := range r.Result.Axes {
		if r.Result.Axes[i].Phase == phase {
			return &r.Result.Axes[i]
		}
	}
	return nil
}

func ran(a *search.Axis) bool {
	return a != nil && (a.Best != nil || a.Held != nil || a.Burst != nil || a.Failed != nil)
}

// notRun says why a part of the search has no result.
func (r *Report) notRun(phase plan.Phase, a *search.Axis) string {
	if slices.ContainsFunc(r.Result.Stages, func(s control.StageResult) bool { return s.Phase == phase }) {
		return "**no result**: it was started, but the search has not written down what it found"
	}
	why := "no reason was written down"
	switch {
	case a != nil && len(a.Skipped) > 0 && a.Skipped[0].Why != "":
		why = a.Skipped[0].Why
	case a != nil && a.Ceiling != "":
		why = ceilings[a.Ceiling]
	case r.Result.Stopped != "":
		why = "the run ended before: " + r.Result.Stopped
	}
	return "**not run**: " + why
}

func (r *Report) axes(line func(string, ...any)) {
	line("\n## What the run was looking for\n")
	if r.Result.Verdict == audit.Invalid {
		line("**The run is INVALID: the load tool did not do all of its part. Read these results as hints.**\n")
	}
	if a := r.axis(plan.Throughput); a != nil && a.Class != "" {
		line("**%s**: %s.\n", a.Class, cmp.Or(classes[a.Class], "not explained"))
	}
	r.headline(line)
	line("The loads in this table are steps of the search. What was measured in them is in the next table. A load that was healthy for less than %.0f minutes is called a *screen*: it is not shown that the backend can take it for long.\n", longEnough.Minutes())
	line("| Part | Fixed (planned) | Best healthy load (planned) | Healthy for the longest time | Burst (planned) | Lowest failed load (planned) | What ended the growth |")
	line("|---|---|---|---|---|---|---|")
	for _, p := range r.parts() {
		a := r.axis(p.phase)
		if !ran(a) {
			if p.phase != plan.Rising || a != nil { // the waves can be told together with the reference
				line("| %s | %s | – | – | – | – | – |", p.name, cell(r.notRun(p.phase, a)))
			}
			continue
		}
		best, long, burst, failed := "none", "–", "–", "none"
		if a.Best != nil {
			best = r.point(p.phase, a.Best, held(a.Best.Seconds))
			if a.Best.Later != "" {
				best += "; not any more later, in " + cell(a.Best.Later)
			}
		}
		switch {
		case a.Held != nil && a.Best != nil && slices.Equal(a.Held.Stages, a.Best.Stages):
			long = "the same"
		case a.Held != nil:
			long = r.point(p.phase, a.Held, held(a.Held.Seconds))
		}
		if a.Burst != nil {
			burst = r.point(p.phase, a.Burst, string(a.Burst.Health), a.Burst.Why)
		}
		if a.Failed != nil {
			failed = r.point(p.phase, a.Failed, string(a.Failed.Health), a.Failed.Why)
		}
		end := "–"
		if a.Ceiling != "" {
			end = fmt.Sprintf("*%s*: %s", a.Ceiling, cmp.Or(ceilings[a.Ceiling], "not explained"))
		}
		line("| %s | %s | %s | %s | %s | %s | %s |", p.name, cell(fixed(*a)), best, long, burst, failed, end)
	}
	r.measuredPoints(line)
	r.ways(line)
	r.faults(line)
	r.recovery(line)
	r.cost(line)
	r.unrun(line)
	r.decided(line)
}

// measuredPoints shows the four different loads of each point: what the plan
// offered, what the phones sent, what the server confirmed, and what arrived.
func (r *Report) measuredPoints(line func(string, ...any)) {
	if !slices.ContainsFunc(r.Result.Axes, func(a search.Axis) bool { return ran(&a) }) {
		return
	}
	line("\n### What was measured at these loads\n")
	line("*Offered* are the messages that the plan wanted, *sent* those that a phone has written, without repeats, *confirmed* those with a single tick, *delivered* the copies that connected phones have shown; one message has several copies. Rates are averages without the ramps, times are p99 in milliseconds.\n")
	line("| Part | Load | Measured for | Users | Offered/s | Sent/s | Confirmed/s | Delivered/s | Single tick | Direct | Group | Two ticks |")
	line("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	shown := map[string]bool{} // the waves and the reference can end at the same load
	for _, p := range r.parts() {
		a := r.axis(p.phase)
		if a == nil {
			continue
		}
		points := []struct {
			name  string
			point *search.Point
		}{{"best", a.Best}, {"longest", a.Held}, {"burst", a.Burst}, {"failed", a.Failed}}
		for _, x := range points {
			if x.point == nil || shown[fmt.Sprint(x.point.Stages)] {
				continue
			}
			shown[fmt.Sprint(x.point.Stages)] = true
			name := fmt.Sprintf("%s: %s", x.name, load(p.phase, x.point.Level))
			windows, growing := r.at(x.point)
			if len(windows) == 0 {
				line("| %s | %s | not measured |%s", p.name, name, strings.Repeat(" – |", 9))
				continue
			}
			seconds := float64(len(windows)) * stats.Width.Seconds()
			long := lasted(seconds)
			if growing {
				long += ", while it grew"
			}
			rate := func(name string) string { return some(float64(gate.Sum(windows, name)) / seconds) }
			p99 := func(name string) string { return ms(stats.Number(gate.Times(windows, name).Millis(0.99))) }
			line("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |", p.name, name, long, whole(float64(windows[len(windows)-1].Gauges["online"])),
				rate(phone.Due), rate(phone.Sent), rate(phone.Confirmed), rate(phone.Copies), p99(phone.Tick), p99(phone.Direct), p99(phone.InGroup), p99(phone.TwoTicks))
		}
	}
}

// at are the windows in which the load of a point was held. Its stages can also
// have ramps, and other loads, such as the one after a burst. If it failed while
// it still grew, growing is true and they are all there is.
func (r *Report) at(p *search.Point) (all []stats.Window, growing bool) {
	var ramps []stats.Window
	for _, s := range r.Result.Stages {
		if !slices.Contains(p.Stages, s.Index) || !same(s.Level, p.Level) {
			continue
		}
		from := s.From
		if placed, ok := r.placed[s.Index]; ok {
			from += placed.Stage.Ramp.Seconds()
		}
		all = append(all, within(r.windows, from, s.To)...)
		ramps = append(ramps, within(r.windows, s.From, s.To)...)
	}
	if len(all) == 0 {
		return ramps, true
	}
	return all, false
}

// same compares what makes a load, not who writes.
func same(a, b plan.Level) bool { return a.Users == b.Users && a.Sends == b.Sends }

// calm is how long it took from a moment until no work waited for long any more,
// and stayed so for a while. It is not a number if that was not seen.
func calm(waited []wait, from float64) float64 {
	since := math.NaN()
	for _, w := range waited {
		switch {
		case w.at < from:
		case w.age > calmAge:
			since = math.NaN()
		case math.IsNaN(since):
			since = w.at
		case w.at-since >= calmFor:
			return since - from
		}
	}
	return math.NaN()
}

func (r *Report) recovery(line func(string, ...any)) {
	line("\n### Recovery and what it cost\n")
	line("Measured, if nothing else is said.\n")
	line("| | |\n|---|---|")
	r.finalLoad(line)
	if len(r.waited) == 0 {
		line("| Work that waited | not measured |")
	} else {
		worst := slices.MaxFunc(r.waited, func(a, b wait) int { return cmp.Compare(a.age, b.age) })
		text := fmt.Sprintf("the oldest was %.3g s old, after %s", worst.age, clock(worst.at))
		most := nothing
		for _, s := range r.Servers {
			if n := float64(s.Tasks); !math.IsNaN(n) {
				raise(&most, n)
			}
		}
		if n := float64(most); !math.IsNaN(n) {
			text += fmt.Sprintf("; at most %s tasks of Chat waited", whole(n))
		}
		line("| Work that waited | %s |", text)
		for _, s := range r.moments() {
			line("| Until no work was older than %.0f s, after %s | %s |", calmAge, cell(s.name), s.text(r.waited))
		}
	}
	if len(r.windows) == 0 {
		line("| Repeats and refusals | not measured |")
	} else {
		sent := gate.Sum(r.windows, phone.Sent)
		share := func(n int64) string {
			if sent == 0 {
				return whole(float64(n))
			}
			return fmt.Sprintf("%s (%.2g%% of the first tries)", whole(float64(n)), 100*float64(n)/float64(sent))
		}
		line("| Repeats | %s |", share(gate.Sum(r.windows, phone.Retried)))
		line("| Refused | %s |", share(gate.Sum(r.windows, phone.Refused)))
	}
	if a := r.Result.Audit; a == nil {
		line("| Messages lost, doubled or in the wrong order | **not known: there is no audit** |")
	} else {
		line("| Copies that had to arrive, and arrived | %s, %s |", whole(float64(a.Expected)), whole(float64(a.Arrived)))
		line("| Missing copies; shown twice; wrong order; wrong person | %d; %d; %d; %d |", a.Missing, a.Duplicates, a.OutOfOrder, a.Wrong)
		line("| Not judged: copies for people who could not connect at the end | %d |", a.Unfetched)
		line("| Chats with a false tick; without a tick that was due | %d; %d |", a.FalseTicks, a.MissingTicks)
	}
}

func (r *Report) finalLoad(line func(string, ...any)) {
	var last *control.StageResult
	for i, s := range r.Result.Stages {
		if s.Phase == plan.Recovery {
			last = &r.Result.Stages[i]
		}
	}
	if last == nil {
		line("| Back to the first two users | %s |", cell(r.notRun(plan.Recovery, r.axis(plan.Recovery))))
		return
	}
	text := last.Verdict
	if last.Why != "" {
		text += ": " + last.Why
	}
	line("| Last stage, %s | %s |", cell(load(plan.Recovery, last.Level)), cell(text))
}

// moment is the end of a load that was too much, or meant to be.
type moment struct {
	name     string
	from, to float64
}

func (m moment) text(waited []wait) string {
	seen, worst := false, 0.0
	for _, w := range waited {
		if w.at >= m.from && w.at <= m.to {
			seen, worst = true, max(worst, w.age)
		}
	}
	after := calm(waited, m.to)
	switch {
	case !seen:
		return "not measured"
	case math.IsNaN(after):
		return "that was not seen"
	case worst <= calmAge && after < calmFor:
		return "at once: nothing was older"
	default:
		return lasted(after)
	}
}

// moments are the ends of all bursts and failed loads.
func (r *Report) moments() (list []moment) {
	for _, p := range r.parts() {
		a := r.axis(p.phase)
		if a == nil {
			continue
		}
		for _, x := range []struct {
			name  string
			point *search.Point
		}{{"the burst", a.Burst}, {"the failed load", a.Failed}} {
			if x.point == nil {
				continue
			}
			for _, s := range r.Result.Stages {
				if slices.Contains(x.point.Stages, s.Index) && same(s.Level, x.point.Level) {
					if slices.ContainsFunc(list, func(m moment) bool { return m.from == s.From }) {
						break // the waves and the reference can end at the same load
					}
					list = append(list, moment{fmt.Sprintf("%s (%s, %s)", x.name, strings.ToLower(p.name), load(p.phase, s.Level)), s.From, s.To})
					break
				}
			}
		}
	}
	return list
}

func (r *Report) cost(line func(string, ...any)) {
	machines := map[string]int{}
	for _, a := range r.Manifest.Agents {
		machines[a.Cluster]++
	}
	var fleet []string
	for _, name := range slices.Sorted(maps.Keys(machines)) {
		fleet = append(fleet, fmt.Sprintf("%d %s", machines[name], name))
	}
	if len(fleet) > 0 {
		line("| Machines that were watched | %s |", cell(strings.Join(fleet, ", ")))
	}
	healthy, seconds := 0, 0.0
	for i, s := range r.Result.Stages {
		if s.Verdict == control.Met && r.Rows[i].Windows > 0 {
			healthy++
			seconds += float64(r.Rows[i].Windows) * stats.Width.Seconds()
		}
	}
	line("| Length of the traffic | %s |", lasted(r.Result.Seconds))
	line("| Healthy stages | %d of %d, with %s of numbers |", healthy, len(r.Result.Stages), lasted(seconds))
	r.paid(line)
}

// unrun lists the rows of the plan that were not run, and why.
func (r *Report) unrun(line func(string, ...any)) {
	run, added := map[int]bool{}, 0
	for _, s := range r.Result.Stages {
		if s.Row > 0 {
			run[s.Row] = true
		} else {
			added++
		}
	}
	why, others := map[int]string{}, []string{}
	for _, a := range r.Result.Axes {
		for _, s := range a.Skipped {
			if s.Row > 0 {
				why[s.Row] = s.Why
			} else {
				others = append(others, fmt.Sprintf("- added by the search, %s: %s", load(plan.Combined, s.Level), s.Why))
			}
		}
	}
	type block struct {
		first, last, n int
		why            string
	}
	var blocks []block
	planned := 0
	for _, s := range r.Manifest.Timeline {
		if s.Row == 0 {
			continue
		}
		planned++
		if run[s.Row] {
			continue
		}
		reason := why[s.Row]
		if reason == "" && r.Result.Stopped != "" {
			reason = "the run ended early: " + r.Result.Stopped
		}
		reason = cmp.Or(reason, "no reason was written down")
		if n := len(blocks); n > 0 && blocks[n-1].last == s.Row-1 && blocks[n-1].why == reason {
			blocks[n-1].last, blocks[n-1].n = s.Row, blocks[n-1].n+1
			continue
		}
		blocks = append(blocks, block{s.Row, s.Row, 1, reason})
	}
	line("\n### Rows of the plan that were not run\n")
	line("%d of the %d rows of the plan were run, and the search has added %d stages.\n", len(run), planned, added)
	for _, b := range blocks {
		if b.n == 1 {
			line("- row %d: %s", b.first, b.why)
		} else {
			line("- rows %d to %d: %s", b.first, b.last, b.why)
		}
	}
	for _, s := range others {
		line("%s", s)
	}
}

// decided is what the search has done, without the many lines for new stages.
func (r *Report) decided(line func(string, ...any)) {
	judged := map[string]bool{} // the verdicts are in the table of the stages
	for _, s := range r.Result.Stages {
		for _, v := range []string{s.Verdict, string(search.Healthy), string(search.Missed), string(search.Invalid)} {
			judged[s.Name+": "+v] = true
		}
	}
	list := slices.DeleteFunc(slices.Clone(r.decisions), func(d control.Decision) bool { return strings.HasPrefix(d.What, "stage ") || judged[d.What] })
	if len(list) == 0 {
		return
	}
	line("\n### What was decided, and why\n")
	for i, d := range list {
		if i == mostDecisions {
			line("- … and more: see `%s`", control.DecisionsFile)
			break
		}
		text := d.What
		if d.Why != "" {
			text += ": " + d.Why
		}
		line("- after %s, %s", clock(d.Elapsed), strings.ReplaceAll(text, "\n", " "))
	}
}
