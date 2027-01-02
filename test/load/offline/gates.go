package offline

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// need is something that the goal asks for. name is how the gate for it begins, and
// spoil changes invented numbers so that only this is wrong.
type need struct {
	what  string
	name  string
	spoil func(h *hold)
}

const (
	perMinute = int(time.Minute / stats.Width)
	spoiled   = perMinute + 1 // a window in the second minute
)

// needs are the gates of the brief, and those that the load test had before.
var needs = []need{
	{"connected users in every minute, as the servers count them", "worst minute: connections that Connection counts", func(h *hold) { h.connected[spoiled].N = float64(h.each.Users - 1) }},
	{"connected users in every minute, as the phones count them", "worst minute: users connected at every moment", func(h *hold) { h.windows[spoiled].Gauges["online"] = int64(h.each.Users - 1) }},
	{"confirmed messages in every minute", "worst minute: messages confirmed", func(h *hold) {
		h.windows[spoiled].Counts[phone.OfStage] -= int64(perMinute)*h.n - int64(h.each.Confirmed*60) + 1
	}},
	{"99% of the plan is sent in every minute", "worst minute: messages sent", func(h *hold) { h.windows[spoiled].Counts[phone.Sent] -= h.n / 5 }},
	{"99.9% are confirmed within two seconds in every minute", "worst minute: confirmed within two seconds", func(h *hold) { h.windows[spoiled].Times[phone.SincePlan] = times(h.n-h.n/20, 42) }},
	{"single tick in 250 ms (p99) since the plan, in every minute", "worst minute: single tick since the plan p99", func(h *hold) { h.windows[spoiled].Times[phone.SincePlan] = some(h.n, 42, 300) }},
	{"each full minute is good, and not only all of them together", "full minutes that missed a goal", func(h *hold) { h.windows[spoiled].Times[phone.SincePlan] = some(h.n, 42, 300) }},
	{"single tick in 250 ms (p99) since it was sent", "single tick p99", slower(phone.Tick, 40, 300)},
	{"direct message in 500 ms (p99)", "direct message p99", slower(phone.Direct, 60, 600)},
	{"group message in 1 s (p99)", "group message p99", slower(phone.InGroup, 80, 1200)},
	{"double tick in 2 s (p99)", "double tick p99", slower(phone.TwoTicks, 100, 2400)},
	{"confirmed on the first try", "confirmed on the first try", func(h *hold) { h.windows[spoiled].Counts[phone.FirstTry] /= 2 }},
	{"all users of the plan are there", "users online", func(h *hold) {
		for _, w := range h.windows {
			w.Gauges["online"] = w.Gauges["online"] * 9 / 10
		}
	}},
	{"nothing is refused", phone.Refused, one(phone.Refused)},
	{"nothing is missing in a chat", phone.Gaps, one(phone.Gaps)},
	{"nothing arrives that nobody has written", phone.Unknown, one(phone.Unknown)},
	{"no answer breaks the contract", phone.Problems, one(phone.Problems)},
	{"nobody is logged out", phone.LoggedOut, one(phone.LoggedOut)},
	{"the tool writes all of the plan", "messages written by the plan", func(h *hold) { h.windows[spoiled].Counts[phone.Due] /= 2 }},
	{"the tool leaves nothing out", "messages left out by the tool", one("skipped")},
	{"the tool is in time", "delay of the tool itself p99", slower(phone.Behind, 1, 900)},
	{"messages do not wait for the one before", "wait before sending p99", slower(phone.Lag, 2, 900)},
}

// hold are invented numbers of a few minutes at the rate of the goal. They test the
// gates and say nothing about the backend.
type hold struct {
	windows   []stats.Window
	connected []gate.Waiting
	want      gate.Want
	each      gate.Each
	limits    gate.Limits
	n         int64 // messages in each window
	length    int   // in windows, also if some of them are missing
}

// times are n equal times.
func times(n int64, millis int64) stats.Dist {
	var h stats.Histogram
	h.Add(millis * 1000)
	d := h.Dist()
	for i := range d.Counts {
		d.Counts[i] = uint32(n)
	}
	d.Sum *= n
	return d
}

// some are n times, of which one in five is slow.
func some(n int64, fast, slow int64) stats.Dist {
	d := times(n-n/5, fast)
	d.Merge(times(n/5, slow))
	return d
}

func slower(kind string, fast, slow int64) func(h *hold) {
	return func(h *hold) {
		for _, w := range h.windows {
			w.Times[kind] = some(h.n, fast, slow)
		}
	}
}

func one(kind string) func(h *hold) {
	return func(h *hold) { h.windows[spoiled].Counts[kind] = 1 }
}

// invent makes a hold in which all is well.
func invent(profile string, s plan.Stage, minutes int) *hold {
	h := &hold{n: int64(s.Level.Sends * stats.Width.Seconds()), limits: gate.Goals, length: minutes * perMinute}
	h.limits.TwoTicks = gate.TwoTicks
	h.each, _ = control.EachOf(profile, s)
	h.want = gate.Want{Level: s.Level, Messages: s.Level.Sends * 60 * float64(minutes)}
	for i := range minutes * perMinute {
		w := stats.Window{
			Index:  i,
			Counts: map[string]int64{phone.Due: h.n, phone.Sent: h.n, phone.FirstTry: h.n, phone.Confirmed: h.n, phone.OfStage: h.n},
			Gauges: map[string]int64{"online": int64(s.Level.Users)},
			Times: map[string]stats.Dist{
				phone.Behind: times(h.n, 1), phone.Lag: times(h.n, 2), phone.Tick: times(h.n, 40), phone.SincePlan: times(h.n, 42),
				phone.Direct: times(h.n, 60), phone.InGroup: times(h.n, 80), phone.TwoTicks: times(h.n, 100),
			},
		}
		for _, second := range phone.Seconds {
			w.Counts[second] = h.n / int64(len(phone.Seconds))
		}
		h.windows = append(h.windows, w)
		h.connected = append(h.connected, gate.Waiting{At: time.Duration(i)*stats.Width + stats.Width/2, N: float64(s.Level.Users)})
	}
	return h
}

func (h *hold) minutes() []gate.Minute {
	return gate.Hold{
		Last: h.length, Connected: h.connected,
		Planned: func(from, to time.Duration) float64 { return h.want.Level.Sends * (to - from).Seconds() },
	}.Minutes(h.windows)
}

func (h *hold) judge(j judge) []gate.Check {
	return j(h.windows, h.want, h.minutes(), h.each, h.limits)
}

// find is the gate that begins like this.
func find(checks []gate.Check, name string) *gate.Check {
	for i, c := range checks {
		if strings.HasPrefix(c.Name, name) {
			return &checks[i]
		}
	}
	return nil
}

// gates asks each gate twice: with numbers that are good, and with numbers of which one
// is not.
func (c Checker) gates(b *book, t plan.Timeline) {
	s := hour(t)
	good := invent(c.Profile, s, 3).judge(c.judge)
	bad := gate.Failed(good)
	b.add("good numbers pass", len(bad) == 0 && len(good) > 0, "%d gates, and %d of them fail: %v", len(good), len(bad), bad)
	for _, n := range needs {
		if find(good, n.name) == nil {
			b.add(n.what, false, "there is no such gate")
			continue
		}
		h := invent(c.Profile, s, 3)
		n.spoil(h)
		switch x := find(h.judge(c.judge), n.name); {
		case x == nil:
			b.add(n.what, false, "the gate is not there any more when the numbers are bad")
		case x.OK:
			b.add(n.what, false, "bad numbers pass: %s", x)
		default:
			b.add(n.what, true, "stops: %s", x)
		}
	}
	for _, kind := range []string{phone.Behind, phone.Lag, phone.Tick, phone.SincePlan, phone.Direct, phone.InGroup, phone.TwoTicks} {
		h := invent(c.Profile, s, 3)
		for _, w := range h.windows {
			delete(w.Times, kind)
		}
		b.add("without the times "+kind+" nothing passes", len(gate.Failed(h.judge(c.judge))) > 0, "what nobody has measured is not good")
	}
	lost := invent(c.Profile, s, 3)
	lost.windows = lost.windows[:2*perMinute+1]
	gone := find(lost.judge(c.judge), "full minutes without numbers")
	b.add("a minute without numbers does not pass", gone != nil && !gone.OK, "%v", gone)
	h := invent(c.Profile, s, 3)
	h.connected = h.connected[:perMinute]
	x := find(h.judge(c.judge), needs[0].name)
	b.add("without the count of the servers nothing passes", x != nil && !x.OK && x.Tool, "%v", x)
}

// report works out an invented hour, and the ways in which it is not the goal.
func (c Checker) report(b *book, t plan.Timeline, part float64) {
	s := hour(t)
	result := func(minutes int, verdict string, run audit.Verdict) *control.Goal {
		r := control.StageResult{Name: s.Name, Phase: s.Phase, Level: s.Level, Verdict: verdict, Why: "invented"}
		r.Minutes = invent(c.Profile, s, minutes).minutes()
		return control.GoalOf(c.Profile, &control.Result{Verdict: run, Stages: []control.StageResult{r}})
	}
	g := result(plan.GoalMinutes, control.Met, audit.Pass)
	want := int64(math.Round(mostRate * part * 3600))
	b.add("an hour is added up", g.Minutes == 60 && g.Confirmed == want && near(g.PerSecond, mostRate*part), "%d minutes, %d confirmed, %.6g each second", g.Minutes, g.Confirmed, g.PerSecond)
	if part == 1 {
		b.add("only a whole good hour meets the goal", g.Verdict == control.GoalMet, "%s", g.Verdict)
	} else {
		b.add("a small run never meets the goal", g.Verdict == control.GoalNotRun, "%s: %s", g.Verdict, g.Why)
	}
	for _, x := range []struct {
		name    string
		goal    *control.Goal
		verdict string
	}{
		{"too few full minutes are not the goal", result(4, control.Met, audit.Pass), control.GoalNotRun},
		{"a hold that missed a gate is not the goal", result(plan.GoalMinutes, control.Missed, audit.Fail), control.GoalMissed},
		{"a hold that the tool spoiled is not the goal", result(plan.GoalMinutes, control.Useless, audit.Invalid), control.GoalNotRun},
		{"a run that lost a message is not the goal", result(plan.GoalMinutes, control.Met, audit.Fail), control.GoalMissed},
		{"a run without a hold is not the goal", control.GoalOf(c.Profile, &control.Result{Verdict: audit.Pass}), control.GoalNotRun},
	} {
		b.add(x.name, x.goal.Verdict == x.verdict, "%s: %s", x.goal.Verdict, x.goal.Why)
	}
	// Nine workers see 10 ms and one sees 400 ms. The average of their p95 is 49 ms.
	var all stats.Window
	for i := range 10 {
		w := stats.Window{Times: map[string]stats.Dist{phone.Tick: times(1000, 10)}}
		if i == 9 {
			w.Times[phone.Tick] = times(1000, 400)
		}
		all.Merge(w)
	}
	p95 := all.Times[phone.Tick].Millis(0.95)
	b.add("percentiles come from the times of all workers together", p95 > 380 && p95 < 420, "p95 is %s", fmt.Sprintf("%.0f ms", p95))
	unsent := gate.Failed(gate.Whole(gate.Run{Unsent: 1}))
	b.add("a message without an answer spoils the run", len(unsent) == 1, "%v", unsent)
}
