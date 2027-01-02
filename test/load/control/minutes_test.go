package control

import (
	"compress/gzip"
	"encoding/json"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

// after is a run whose load has ended: these stages and these windows are all there is.
func after(profile string, start time.Time, stages []Placed, windows []stats.Window) *run {
	r := &run{
		Options: Options{Site: &site.Site{}, Limits: gate.Goals, Log: slog.New(slog.DiscardHandler)},
		start:   start, closed: true, borne: map[string]bool{}, lost: map[int]bool{},
	}
	r.manifest.Profile = profile
	for _, p := range stages {
		r.placed = append(r.placed, newStep(worker.Command{Index: p.Index, Stage: p.Stage, Before: p.Before, Start: p.Start, Base: p.Base}))
	}
	for _, w := range windows { // the place of a window is its number
		for len(r.windows) < w.Index {
			r.windows = append(r.windows, stats.Window{Index: len(r.windows)})
		}
		r.windows = append(r.windows, w)
	}
	return r
}

// Two real runs of 2 January 2027 with 5,000 users and up to 320 messages a second. The
// load tool called both a PASS. In the first one the slowest of a hundred messages took
// too long in two of its minutes, and the 13 minutes of that stage together hid it. Which
// minutes those are was worked out from the evidence of the phones by another program. It
// counts from the first sending, so its p99 is sent. The goal counts from the plan, and what
// waited for a phone without a network counts too: that is p99, and it is higher. The numbers
// are those of the steady load; its calls and its other kinds of work are left out.
func TestRecordedRunsMinuteByMinute(t *testing.T) {
	type bad struct {
		stage     string
		from      float64
		p99, sent float64
	}
	for name, c := range map[string]struct {
		minutes map[string]int
		missed  []bad
	}{
		"d2": {map[string]int{"rate_240": 3, "rate_280": 3, "rate_320": 13}, []bad{{"rate_320", 1260, 352, 278}, {"rate_320", 1320, 344, 265}}},
		"d3": {map[string]int{"rate_280": 3, "rate_320": 13}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			f, err := os.Open(filepath.Join("testdata", "minutes_"+name+".json.gz"))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			z, err := gzip.NewReader(f)
			if err != nil {
				t.Fatal(err)
			}
			var seen struct {
				Start   time.Time
				Stages  []Placed
				Windows []stats.Window
			}
			if err := json.NewDecoder(z).Decode(&seen); err != nil {
				t.Fatal(err)
			}
			r := after("p0", seen.Start, seen.Stages, seen.Windows)
			res, why := &Result{}, []string{}
			if fault := r.sum(res, func(x string) { why = append(why, x) }); fault != "" {
				t.Errorf("the load tool: %s", fault)
			}
			var missed []bad
			for _, s := range res.Stages {
				if len(s.Minutes) != c.minutes[s.Name] {
					t.Errorf("%s has %d full minutes, and not %d", s.Name, len(s.Minutes), c.minutes[s.Name])
				}
				whole := slices.DeleteFunc(gate.Failed(s.Checks), func(x gate.Check) bool { return strings.Contains(x.Name, "minute") })
				if len(whole) != 0 {
					t.Errorf("%s as a whole was good, but %v", s.Name, whole)
				}
				for _, m := range s.Minutes {
					if m.Missed != "" {
						missed = append(missed, bad{s.Name, m.From, math.Round(float64(m.P99)), math.Round(float64(m.P99Sent))})
					}
					if math.Abs(float64(m.Confirmed)/m.Planned-1) > 0.002 || m.Present < 4_998 || m.Unknown != 0 {
						t.Errorf("%s from %.0f s on: %+v", s.Name, m.From, m)
					}
				}
			}
			same := func(a, b bad) bool { // a histogram is at most 3% off, and the other program had none
				return a.stage == b.stage && a.from == b.from && a.p99 == b.p99 && math.Abs(a.sent/b.sent-1) < 0.04
			}
			if !slices.EqualFunc(missed, c.missed, same) {
				t.Errorf("missed were %v, and not %v", missed, c.missed)
			}
			switch {
			case len(c.missed) == 0 && len(why) != 0:
				t.Errorf("the run fails: %v", why)
			case len(c.missed) > 0 && (len(why) != 1 || !strings.HasPrefix(why[0], "rate_320: full minutes that missed a goal (of 13) is 2, want at most 0")):
				t.Errorf("the run does not fail for its two minutes: %v", why)
			}
		})
	}
}

// good is a window in which everything is as the plan asks.
func good(index int, l plan.Level) stats.Window {
	n := int64(l.Sends * stats.Width.Seconds())
	times := func(slow int64) stats.Dist {
		var h stats.Histogram
		for i := range n {
			if i < slow {
				h.Add(400_000)
			} else {
				h.Add(40_000)
			}
		}
		return h.Dist()
	}
	return stats.Window{
		Index:  index,
		Counts: map[string]int64{phone.Due: n, phone.Sent: n, phone.FirstTry: n, phone.Confirmed: n, phone.OfStage: n},
		Gauges: map[string]int64{"online": int64(l.Users)},
		Times:  map[string]stats.Dist{phone.Tick: times(0), phone.SincePlan: times(0), phone.Lag: times(0)},
	}
}

// One minute that is not good makes the stage missed and the run fail, and so does one
// that nobody knows, in a plan with fixed steps and on every step of a plan for the goal.
func TestOneMinuteDecides(t *testing.T) {
	const (
		first, minutes = 6, 13
		wrong          = first + 7*minute + 2 // in the eighth minute
	)
	slow := func(w []stats.Window) []stats.Window {
		var h stats.Histogram
		for i := range w[wrong].Counts[phone.Due] {
			h.Add(40_000 + 360_000*max(min(i-int64(0.8*float64(w[wrong].Counts[phone.Due])), 1), 0))
		}
		w[wrong].Times[phone.SincePlan] = h.Dist()
		return w
	}
	for name, c := range map[string]struct {
		profile string
		phase   plan.Phase
		level   plan.Level
		check   plan.Check
		change  func(w []stats.Window) []stats.Window
		verdict string
		list    int // of minutes
		says    string
	}{
		"all are good":            {plan.Small, plan.NoPhase, plan.Level{Users: 300, Senders: 60, Sends: 10}, plan.CheckHold, func(w []stats.Window) []stats.Window { return w }, Met, minutes, ""},
		"one is slow":             {plan.Small, plan.NoPhase, plan.Level{Users: 300, Senders: 60, Sends: 10}, plan.CheckHold, slow, Missed, minutes, "single tick since the plan"},
		"the last never came":     {plan.Small, plan.NoPhase, plan.Level{Users: 300, Senders: 60, Sends: 10}, plan.CheckHold, func(w []stats.Window) []stats.Window { return w[:len(w)-3] }, Missed, minutes, "without numbers"},
		"no number ever came":     {plan.Small, plan.NoPhase, plan.Level{Users: 300, Senders: 60, Sends: 10}, plan.CheckHold, func(w []stats.Window) []stats.Window { return w[:first] }, Useless, 0, "windows is 0"},
		"in the second half only": {plan.Small, plan.NoPhase, plan.Level{Users: 300, Senders: 60, Sends: 10}, plan.CheckLate, slow, Met, 0, ""},
		"almost no messages":      {plan.Small, plan.NoPhase, plan.Level{Users: 2, Senders: 2, Sends: 1}, plan.CheckHold, slow, Met, 0, ""},
		"on the way to the goal":  {plan.BKSmall, plan.Rising, plan.Level{Users: 150, Senders: 150, Sends: 10}, plan.CheckHold, slow, Missed, minutes, "single tick since the plan"},
	} {
		stage := plan.Stage{Name: "steady", Phase: c.phase, Level: c.level, Ramp: first * stats.Width, Hold: minutes * time.Minute, Check: c.check}
		start := time.Unix(0, 0)
		var windows []stats.Window
		for i := range first + minutes*minute {
			w := good(i, c.level)
			if i < first { // the ramp has fewer, but nobody asks for it
				w = stats.Window{Index: i, Counts: map[string]int64{phone.Due: 1}}
			}
			windows = append(windows, w)
		}
		r := after(c.profile, start, []Placed{{Command: worker.Command{Stage: stage, Before: c.level, Start: start}}}, c.change(windows))
		if c.phase != plan.NoPhase {
			r.quest = &quest{marks: map[int][]mark{}}
		}
		res, why := &Result{}, []string{}
		fault := r.sum(res, func(x string) { why = append(why, x) })
		s := res.Stages[0]
		if s.Verdict != c.verdict || len(s.Minutes) != c.list || !strings.Contains(s.Why, c.says) {
			t.Errorf("%s: %s with %d minutes: %s", name, s.Verdict, len(s.Minutes), s.Why)
		}
		if (len(why) > 0 || fault != "") != (c.verdict != Met) {
			t.Errorf("%s: the run fails for %v %q", name, why, fault)
		}
	}
}

// While the run goes on, its last windows are still on their way. That is not wrong.
func TestALookDoesNotWaitForTheLastMinute(t *testing.T) {
	level := plan.Level{Users: 300, Senders: 60, Sends: 10}
	start := time.Unix(0, 0)
	var windows []stats.Window
	for i := range 3*minute - 2 {
		windows = append(windows, good(i, level))
	}
	r := after(plan.Small, start, []Placed{{Command: worker.Command{Stage: plan.Stage{Name: "steady", Level: level, Hold: 3 * time.Minute}, Before: level, Start: start}}}, windows)
	r.closed = false
	if s := r.score(r.groups()[0]); s.Verdict != Met || len(s.Minutes) != 2 {
		t.Errorf("%s with %d minutes: %s", s.Verdict, len(s.Minutes), s.Why)
	}
	r.closed = true
	if s := r.score(r.groups()[0]); s.Verdict != Missed || len(s.Minutes) != 3 || s.Minutes[2].Unknown != 2 {
		t.Errorf("%s: %+v", s.Verdict, s.Minutes)
	}
}

// The steps of the plan for a laptop are shorter than a minute. They are looked at as a
// whole, and one that is not good still makes the run fail.
func TestAShortStepIsJudgedAsAWhole(t *testing.T) {
	line, err := plan.New(plan.BKSmall, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	var slow stats.Histogram
	for range 100 {
		slow.Add(900_000)
	}
	start, short := time.Unix(0, 0), 0
	for _, s := range line {
		if _, gated := EachOf(plan.BKSmall, s); !gated || FullMinutes(s) > 0 {
			continue
		}
		short++
		s.Level.PairCalls, s.Level.GroupRooms = 0, 0 // calls have goals and tests of their own
		for _, verdict := range []string{Met, Missed} {
			var windows []stats.Window
			for i := range int(s.Hold / stats.Width) {
				w := good(i, s.Level)
				if verdict == Missed {
					w.Times[phone.Tick] = slow.Dist()
				}
				windows = append(windows, w)
			}
			r := after(plan.BKSmall, start, []Placed{{Command: worker.Command{Stage: s, Before: s.Level, Start: start}}}, windows)
			r.quest = &quest{marks: map[int][]mark{}}
			res, why := &Result{}, []string{}
			fault := r.sum(res, func(x string) { why = append(why, x) })
			if got := res.Stages[0]; got.Verdict != verdict || len(got.Minutes) != 0 || (len(why) > 0) != (verdict == Missed) || fault != "" {
				t.Errorf("%s of %v: %s %q, the run fails for %v %q", s.Name, s.Hold, got.Verdict, got.Why, why, fault)
			}
		}
	}
	if short == 0 {
		t.Error("the plan has no short step")
	}
}
