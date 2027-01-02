// Package gate decides whether the backend meets its goals. It sees only merged
// numbers, so each decision can be repeated later from the saved windows.
package gate

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/calls"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// Limits are the goals.
type Limits struct {
	Reached   float64       `json:"reached"`    // share of the planned users, messages and calls
	FirstTry  float64       `json:"first_try"`  // share that is confirmed within two seconds, without a repeat
	Tick      time.Duration `json:"tick"`       // p99 of the single tick
	Direct    time.Duration `json:"direct"`     // p99 until a message is shown
	Group     time.Duration `json:"group"`      // the same in a group
	CallsOK   float64       `json:"calls_ok"`   // share with sound on both sides within five seconds
	CallSetup time.Duration `json:"call_setup"` // p95
	CallDrops float64       `json:"call_drops"` // share, at most
	Loss      float64       `json:"loss"`       // p95 of the share of lost packets
	Jitter    time.Duration `json:"jitter"`     // p95
	Lag       time.Duration `json:"lag"`        // p99 from the plan until a message is written, and until it is sent
	// TwoTicks is the p99 until the sender sees that a message has arrived. Zero:
	// there is no such goal.
	TwoTicks time.Duration `json:"two_ticks,omitempty"`
}

// TwoTicks is the goal for the double tick in a run that looks for more than one
// limit.
const TwoTicks = 2 * time.Second

// Goals are the limits of the agreed plan.
var Goals = Limits{
	Reached: 0.99, FirstTry: 0.999, Tick: 250 * time.Millisecond, Direct: 500 * time.Millisecond, Group: time.Second,
	CallsOK: 0.995, CallSetup: 2 * time.Second, CallDrops: 0.005, Loss: 0.01, Jitter: 30 * time.Millisecond, Lag: 200 * time.Millisecond,
}

// Want is what the plan asks for in a part of a stage.
type Want struct {
	Level    plan.Level
	Messages float64 // planned for these windows
	Cohorts  map[fleet.Cohort]int
}

// Check is one comparison.
type Check struct {
	Name  string       `json:"name"`
	Value stats.Number `json:"value"`
	Limit stats.Number `json:"limit"`
	Unit  string       `json:"unit,omitempty"`
	Most  bool         `json:"most"` // the limit is the highest good value, not the lowest
	OK    bool         `json:"ok"`
	Tool  bool         `json:"tool,omitempty"` // it says something about the load tool, not the backend
}

func (c Check) String() string {
	sign := "at least"
	if c.Most {
		sign = "at most"
	}
	return fmt.Sprintf("%s is %s%s, want %s %s", c.Name, digits(float64(c.Value)), c.Unit, sign, digits(float64(c.Limit)))
}

// digits writes a large number out: 199,000 of 200,000 users must not both be 2e+05.
func digits(v float64) string {
	if math.Abs(v) < 1000 || math.IsInf(v, 0) || math.IsNaN(v) {
		return fmt.Sprintf("%.4g", v)
	}
	return strconv.FormatFloat(math.Round(v*10)/10, 'f', -1, 64)
}

// Failed lists what is not good.
func Failed(checks []Check) []Check {
	return slices.DeleteFunc(slices.Clone(checks), func(c Check) bool { return c.OK })
}

// Sum adds up a counter.
func Sum(windows []stats.Window, name string) (n int64) {
	for _, w := range windows {
		n += w.Counts[name]
	}
	return n
}

// Times merges a distribution.
func Times(windows []stats.Window, name string) (d stats.Dist) {
	for _, w := range windows {
		d.Merge(w.Times[name])
	}
	return d
}

func most(name string, value, limit float64, unit string) Check {
	return Check{Name: name, Value: stats.Number(value), Limit: stats.Number(limit), Unit: unit, Most: true, OK: value <= limit}
}

func least(name string, value, limit float64, unit string) Check {
	return Check{Name: name, Value: stats.Number(value), Limit: stats.Number(limit), Unit: unit, OK: value >= limit}
}

// slow checks a time. With few values, the highest one alone would decide: then
// nine in ten must be good.
func slow(name string, d stats.Dist, q float64, limit time.Duration) Check {
	if d.N() < 100 {
		q = 0.90
	}
	return most(fmt.Sprintf("%s p%.0f", name, q*100), d.Millis(q), float64(limit)/1e6, " ms")
}

const (
	percent      = 100
	onTime       = 0.999 // the share of the plan that the tool itself must do
	mediaArrives = 0.9   // of what the other side sends, while a call is held
	mostOverdue  = 0.001 // of all copies
	fewCalls     = 200   // with fewer, a single one is more than the goals allow
)

// Judge compares the windows of a hold with the goals.
func Judge(windows []stats.Window, want Want, l Limits) []Check {
	if len(windows) == 0 {
		return []Check{{Name: "windows", Value: 0, Limit: 1, Tool: true}}
	}
	var checks []Check
	tool := func(c Check) {
		c.Tool = true
		checks = append(checks, c)
	}
	add := func(c Check) { checks = append(checks, c) }

	// First the tool: if it has not done its part, nothing else means much.
	due, sent := Sum(windows, phone.Due), Sum(windows, phone.Sent)
	tool(least("messages written by the plan", ratio(float64(due)+1, want.Messages), onTime*percent, "%"))
	tool(most("messages left out by the tool", float64(Sum(windows, "skipped")), 0, ""))
	if behind := Times(windows, phone.Behind); behind.N() > 0 {
		tool(slow("delay of the tool itself", behind, 0.99, l.Lag))
	}
	if lag := Times(windows, phone.Lag); lag.N() > 0 {
		add(slow("wait before sending", lag, 0.99, l.Lag))
	}

	online := 0.0
	for _, w := range windows {
		online += float64(present(w)) / float64(len(windows))
	}
	add(least("users online", ratio(online, float64(want.Level.Users)), l.Reached*percent, "%"))
	add(least("messages sent", ratio(float64(sent)+1, want.Messages), l.Reached*percent, "%"))

	checks = append(checks, judgeMessages(windows, l)...)
	for _, name := range []string{phone.Gaps, phone.Unknown, phone.Problems, phone.Refused, phone.LoggedOut} {
		add(most(name, float64(Sum(windows, name)), 0, ""))
	}

	kinds := make([]fleet.Cohort, 0, len(want.Cohorts))
	for k, n := range want.Cohorts {
		if n > 0 {
			kinds = append(kinds, k)
		}
	}
	slices.Sort(kinds)
	for _, k := range kinds {
		checks = append(checks, judgeCalls(windows, k, want.Cohorts[k], l)...)
	}
	return checks
}

// judgeMessages looks at the messages that were sent: at their first tries and at
// their times.
func judgeMessages(windows []stats.Window, l Limits) []Check {
	sent := Sum(windows, phone.Sent)
	missed := float64(sent - Sum(windows, phone.FirstTry))
	if missed <= 1 && sent < 1000 { // one of few says nothing
		missed = 0
	}
	checks := []Check{least("confirmed on the first try", percent*(1-missed/max(float64(sent), 1)), l.FirstTry*percent, "%")}
	for _, t := range []struct {
		name, key string
		limit     time.Duration
	}{
		{"single tick", phone.Tick, l.Tick}, {"direct message", phone.Direct, l.Direct},
		{"group message", phone.InGroup, l.Group}, {"message in a huge group", phone.InHuge, l.Group},
		{"double tick", phone.TwoTicks, l.TwoTicks},
	} {
		if d := Times(windows, t.key); t.limit > 0 && d.N() > 0 {
			checks = append(checks, slow(t.name, d, 0.99, t.limit))
		}
	}
	return checks
}

// present is how many phones are where the plan wants them: online, or away for a
// few seconds because the tool itself has cut them off or changes a guest.
func present(w stats.Window) int64 { return w.Gauges["online"] + w.Gauges[phone.Resting] }

func ratio(value, want float64) float64 {
	if want <= 0 {
		return percent
	}
	return min(percent*value/want, percent)
}

// judgeCalls looks at one kind of calls alone. Good calls of another kind must
// never hide it.
func judgeCalls(windows []stats.Window, k fleet.Cohort, want int, l Limits) []Check {
	name := func(what string) string { return fmt.Sprintf("%s %s", k, what) }
	key := func(what string) string { return what + "_" + string(k) }
	talked := Sum(windows, key("call_active_ms"))
	held := talked + Sum(windows, key("call_change_ms"))
	length := time.Duration(len(windows)) * stats.Width
	active := float64(held) / float64(length.Milliseconds())
	// The way to the next call counts when that has sound. At the end of the windows
	// one can still be on this way, as long as the goals allow it.
	reached := min(l.Reached, 1-float64(calls.Pause+l.CallSetup)/float64(time.Duration(want)*length))
	ok, failed, dropped := Sum(windows, key("call_ok")), Sum(windows, key("call_failed")), Sum(windows, key("call_dropped"))
	if ok+failed < fewCalls { // one of few says nothing
		failed, dropped = max(failed-1, 0), max(dropped-1, 0)
	}
	checks := []Check{least(name("calls active"), ratio(active, float64(want)), reached*percent, "%")}
	if ok+failed > 0 {
		checks = append(checks, least(name("calls set up"), percent*float64(ok)/float64(ok+failed), l.CallsOK*percent, "%"))
	}
	checks = append(checks, most(name("calls dropped"), percent*float64(dropped)/math.Max(math.Max(active, float64(ok)), 1), l.CallDrops*percent, "%"))
	if d := Times(windows, key("call_setup")); d.N() > 0 {
		checks = append(checks, slow(name("setup"), d, 0.95, l.CallSetup))
	}
	if talked > 0 {
		rate := 8 * float64(Sum(windows, key("media_bytes"))) / float64(talked) // bits in a millisecond
		checks = append(checks, least(name("media that arrives"), ratio(rate, calls.Rate(k)), mediaArrives*percent, "%"))
	}
	loss, jitter := Times(windows, key("loss")), Times(windows, key("jitter"))
	if loss.N() == 0 {
		return append(checks, Check{Name: name("measured streams"), Value: 0, Limit: 1})
	}
	return append(checks,
		most(name("lost packets p95"), percent*loss.Quantile(0.95)/calls.LossUnit, l.Loss*percent, "%"),
		most(name("jitter p95"), jitter.Millis(0.95), float64(l.Jitter)/1e6, " ms"))
}

// Run is what there is to say about a whole run.
type Run struct {
	All   []stats.Window
	Usual []stats.Window // without waves, bursts and drills
	Pair  []fleet.Cohort // the kinds of calls for which the first two users had time
	Waves bool           // the plan has overloaded the backend on purpose
	// Unsent are the messages without an answer until the end.
	Unsent int64
}

// Whole judges what no hold can show: what happens rarely, or only at the end.
func Whole(r Run) []Check {
	checks := []Check{
		most("messages refused", float64(Sum(r.All, phone.Refused)), 0, ""),
		most("messages without an answer until the end", float64(r.Unsent), 0, ""),
	}
	for _, k := range r.Pair {
		sum := func(what string) float64 { return float64(Sum(r.Usual, what+"_"+string(k))) }
		good, wrong := sum("call_ok"), sum("call_failed")+sum("call_dropped")
		if all := good + wrong; all >= fewCalls && wrong <= all*(1-Goals.CallsOK+Goals.CallDrops) {
			wrong = 0 // the goals allow it, and each hold was judged alone
		}
		checks = append(checks,
			least(string(k)+" calls that were good", good, 1, ""),
			most(string(k)+" calls that went wrong", wrong, 0, ""))
	}
	if copies := Sum(r.All, phone.Copies); copies > 0 && !r.Waves {
		// Nobody waits for these copies, so no hold is worse for them.
		share := percent * float64(Sum(r.All, phone.Overdue)) / float64(copies)
		checks = append(checks, most("copies that a connected phone got only at its next connection", share, mostOverdue*percent, "%"))
	}
	return checks
}

// Missed is the share of the planned messages that were not confirmed on the
// first try. Phones without a connection have not even sent theirs.
func Missed(windows []stats.Window) (share float64, due int64) {
	if due = Sum(windows, phone.Due); due == 0 {
		return 0, 0
	}
	return max(1-float64(Sum(windows, phone.FirstTry))/float64(due), 0), due
}

// The emergency limits: beyond them, the backend is not just slow.
const (
	WorstMissed = 0.01
	WorstTick   = time.Second
)

// Trouble says why the last minute was bad, or "". One bad minute can pass; the
// caller ends the run after the second.
func Trouble(minute []stats.Window) string {
	share, due := Missed(minute)
	if due < 20 {
		return ""
	}
	if share > WorstMissed {
		return fmt.Sprintf("%.1f%% of the messages were not confirmed on the first try", share*percent)
	}
	if tick := Times(minute, phone.Tick).Millis(0.99); tick > float64(WorstTick.Milliseconds()) {
		return fmt.Sprintf("the single tick took %.0f ms (p99)", tick)
	}
	return ""
}

// Works reports whether the backend has confirmed at least half of the messages
// of a minute, no matter how late.
func Works(minute []stats.Window) bool {
	due := Sum(minute, phone.Due)
	return due < 20 || 2*Sum(minute, phone.Confirmed) >= due
}

// Breach says what must never happen, not even once, or "".
func Breach(windows []stats.Window) string {
	if n := Sum(windows, phone.Gaps); n > 0 {
		return fmt.Sprintf("messages are missing for more than 15 seconds (%d)", n)
	}
	return Wrong(windows)
}

// Wrong is Breach without the messages that are missing: those can still come,
// and only the audit knows whether they did.
func Wrong(windows []stats.Window) string {
	for _, c := range []struct{ name, text string }{
		{phone.Unknown, "messages arrived that nobody has written"},
		{phone.Problems, "answers of the backend break the contract"},
		{phone.LoggedOut, "users were logged out"},
	} {
		if n := Sum(windows, c.name); n > 0 {
			return fmt.Sprintf("%s (%d)", c.text, n)
		}
	}
	return ""
}

// Verdict is how the backend came through a wave.
type Verdict string

// The verdicts for waves.
const (
	Fine   Verdict = "fine"   // it met the goals also in the wave
	Slowed Verdict = "slowed" // it missed them, but recovered in the calm
	Broken Verdict = "broken" // it did not recover
)

// Wave judges a wave with up to peak users, and the calm after it. calm holds
// only the last part of the calm, in which there should be so many users.
func Wave(wave, calm []stats.Window, peak, users int, l Limits) (Verdict, string) {
	if why := Breach(append(slices.Clone(wave), calm...)); why != "" {
		return Broken, why
	}
	if why := Trouble(calm); why != "" {
		return Broken, "it has not recovered in the calm: " + why
	}
	if n := len(calm); n > 0 {
		if online := present(calm[n-1]); float64(online) < 0.95*float64(users) {
			return Broken, fmt.Sprintf("it has not recovered in the calm: %d of %d users are online", online, users)
		}
	}
	share, _ := Missed(wave)
	online := int64(0)
	for _, w := range wave {
		online = max(online, present(w))
	}
	tick := Times(wave, phone.Tick).Millis(0.99)
	switch {
	case share > 0.5:
		return Broken, fmt.Sprintf("%.0f%% of the messages in the wave were not confirmed on the first try", share*percent)
	case share > 1-l.FirstTry:
		return Slowed, fmt.Sprintf("%.1f%% of the messages were not confirmed on the first try", share*percent)
	case float64(online) < 0.95*float64(peak):
		return Slowed, fmt.Sprintf("only %d of %d users were online", online, peak)
	case tick > float64(l.Tick)/1e6:
		return Slowed, fmt.Sprintf("the single tick took %.0f ms (p99)", tick)
	}
	return Fine, ""
}
