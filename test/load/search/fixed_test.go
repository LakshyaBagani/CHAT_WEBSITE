package search

import (
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

func fixedLine(t *testing.T, profile string) plan.Timeline {
	t.Helper()
	// The plan of the goal breaks nothing on purpose.
	line, err := plan.New(profile, plan.Options{Faults: profile == plan.Fixed200 || profile == plan.FixedSmall})
	if err != nil {
		t.Fatal(err)
	}
	return line
}

func TestFixedIsThePlanIfEverythingIsHealthy(t *testing.T) {
	for _, profile := range []string{plan.Fixed200, plan.FixedSmall, plan.BK300, plan.BKSmall} {
		line := fixedLine(t, profile)
		way := Model{}.Try(line)
		if got := way.Timeline(); !slices.Equal(got, line) {
			for i := range min(len(got), len(line)) {
				if got[i] != line[i] {
					t.Fatalf("%s: stage %d is %+v, want %+v", profile, i, got[i], line[i])
				}
			}
			t.Fatalf("%s: %d stages, want %d", profile, len(got), len(line))
		}
		a := way.axis(plan.Throughput)
		if a.Class != LowerBound || a.Ceiling != Top || a.Failed != nil || len(a.Skipped) != 0 {
			t.Errorf("%s: nothing has failed, and it says %+v", profile, a)
		}
	}
}

// rates are the loads that were held for more messages, in their order.
func (w Way) rates(phase plan.Phase) (list []float64) {
	for _, r := range w.Ran {
		if r.Stage.Phase == phase && r.Stage.Hold > 0 && r.Stage.Check == plan.CheckHold {
			list = append(list, r.Stage.Level.Sends)
		}
	}
	return list
}

func (w Way) states() string {
	list := []string{string(Ramp)}
	for _, n := range w.Notes {
		if _, to, ok := strings.Cut(n.What, " -> "); ok {
			list = append(list, to)
		}
	}
	return strings.Join(list, " ")
}

func TestFixedSearch(t *testing.T) {
	line := fixedLine(t, plan.Fixed200)
	const usual = "RAMP REFERENCE COARSE RECOVER REVALIDATE FINE RECOVER CONFIRM BURST CHAOS DRAIN OVER"
	for _, c := range []struct {
		name    string
		model   Model
		states  string // "": not looked at
		coarse  []float64
		long    []float64
		best    float64 // confirmed
		class   Class
		ceiling Ceiling
	}{
		{
			name: "10,000 are healthy and 12,500 are not: 500 more each time", model: Model{Sends: 11_200, Notice: 130 * time.Second, Waits: true},
			states: usual, coarse: []float64{7500, 10_000, 10_000, 10_500, 11_000}, long: []float64{11_000}, best: 11_000, class: ServerLimit, ceiling: Goal,
		},
		{
			name: "the coarse rate that has failed is tried again, and only as the last one", model: Model{Sends: 12_400, Notice: 130 * time.Second},
			states: usual, coarse: []float64{7500, 10_000, 10_000, 10_500, 11_000, 11_500, 12_000}, long: []float64{12_000}, best: 12_000, class: ServerLimit, ceiling: Goal,
		},
		{
			name: "above 30,000 the steps are 5,000", model: Model{Sends: 31_100, Notice: 130 * time.Second},
			states: usual, best: 31_000, long: []float64{31_000}, class: ServerLimit, ceiling: Goal,
		},
		{
			name: "the workers can do no more: only a lower bound", model: Model{Room: Room{Sends: 11_000}},
			states: "RAMP REFERENCE COARSE CONFIRM BURST CHAOS DRAIN OVER", coarse: []float64{7500, 10_000, 11_000}, long: []float64{11_000}, best: 11_000, class: LowerBound, ceiling: Tool,
		},
		{
			name: "5,000 are too much for everybody, and 4,000 are not", model: Model{Sends: 4_400, Notice: 130 * time.Second},
			coarse: []float64{4000}, long: []float64{4000}, best: 4000, class: ServerLimit, ceiling: Goal,
		},
		{
			name: "too few connections are allowed", model: Model{Room: Room{Users: 176_000}},
			states: "RAMP DRAIN OVER", class: NoCrowd,
		},
		{
			name: "the backend cannot hold everybody", model: Model{Users: 160_000, Notice: 130 * time.Second}, class: NoCrowd,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.model.Extra = 2 * time.Hour
			w := c.model.Try(line)
			a, long := w.axis(plan.Throughput), w.axis(plan.Confirmed)
			if c.states != "" && w.states() != c.states {
				t.Errorf("the way was %s", w.states())
			}
			if got := w.rates(plan.Throughput); c.coarse != nil && !slices.Equal(got, c.coarse) {
				t.Errorf("held %v, want %v", got, c.coarse)
			}
			if got := w.rates(plan.Confirmed); !slices.Equal(got, c.long) {
				t.Errorf("held for long %v, want %v", got, c.long)
			}
			if c.best > 0 && (long.Best == nil || long.Best.Level.Sends != c.best || long.Best.Seconds < 1800 || long.Incomplete != "") {
				t.Errorf("confirmed %+v", long)
			}
			if c.best == 0 && long.Best != nil {
				t.Errorf("a smaller crowd was given as a result: %+v", long.Best)
			}
			if a.Class != c.class || c.ceiling != "" && a.Ceiling != c.ceiling {
				t.Errorf("the class is %s with %s, want %s with %s", a.Class, a.Ceiling, c.class, c.ceiling)
			}
			if bad := fixedRules(line, w, c.model); len(bad) > 0 {
				t.Errorf("%v\n%s", bad, tell(w))
			}
		})
	}
}

func TestFixedSearchLeavesTheWay(t *testing.T) {
	line := fixedLine(t, plan.Fixed200)
	for _, c := range []struct {
		name   string
		script script
		after  string
		want   []string
		class  Class
		check  func(t *testing.T, w Way)
	}{
		{
			name:   "the load tool fails once: the step runs again",
			script: script{bad: map[string]Outcome{"throughput_10000": busy}},
			after:  "throughput_10000", want: []string{"throughput_3500_settle", "throughput_7500_ramp_2", "throughput_7500_2", "throughput_10000_ramp_2", "throughput_10000_2", "throughput_12500_ramp"},
			class: LowerBound,
		},
		{
			name:   "it fails twice: that is no limit of the backend",
			script: script{bad: map[string]Outcome{"throughput_10000": busy, "throughput_10000_2": busy}},
			after:  "throughput_10000_2", want: []string{"throughput_3500_settle_2", "confirm_7500_ramp", "confirm_7500"},
			class: GeneratorLimit,
		},
		{
			name:   "a rate fails and is healthy later: the lower one counts",
			script: script{bad: map[string]Outcome{"throughput_12500": slow}},
			after:  "throughput_12500_2", want: []string{"confirm_12000_ramp", "confirm_12000"},
			class: ServerLimit,
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Throughput); a.Label == "" || a.Best.Level.Sends != 12_000 || a.Coarse.Level.Sends != 12_500 || a.Step.Sends != 500 {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "the long hold fails: 500 less",
			script: script{bad: map[string]Outcome{"throughput_12500": slow, "throughput_10500": slow, "confirm_10000": slow}},
			after:  "confirm_10000", want: []string{"confirm_3500_settle", "confirm_9500_ramp", "confirm_9500", "bursts_5000_back"},
			class: ServerLimit,
			check: func(t *testing.T, w Way) {
				a, long := w.axis(plan.Throughput), w.axis(plan.Confirmed)
				if a.Best.Level.Sends != 10_000 || a.Best.Later == "" || long.Best.Level.Sends != 9500 || long.Failed.Level.Sends != 10_000 {
					t.Errorf("%+v, %+v", a.Best, long)
				}
			},
		},
		{
			name:   "the last healthy rate is not healthy again",
			script: script{bad: map[string]Outcome{"throughput_12500": slow, "throughput_10000_2": slow}},
			after:  "throughput_10000_2", want: []string{"throughput_3500_settle", "throughput_7500_ramp_2", "throughput_7500_2", "throughput_8000_ramp", "throughput_8000"},
			class: ServerLimit,
		},
		{
			name:   "it is never well again",
			script: script{bad: map[string]Outcome{"throughput_7500": down, "throughput_2500_settle": down, "throughput_1000_settle": down, "throughput_500_settle": down}},
			after:  "throughput_500_settle", want: []string{"recovery_50000_ramp"},
			class: ServerLimit,
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Confirmed); a.Best != nil || a.Incomplete == "" {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "a message that nobody wrote ends all",
			script: script{bad: map[string]Outcome{"throughput_7500": wrong}},
			after:  "throughput_7500", want: []string{}, class: CriticalAbort,
		},
		{
			name:   "the money is over: only the way back",
			script: script{room: map[string]Room{"throughput_10000": noMoney}},
			after:  "throughput_10000", want: []string{"recovery_50000_ramp", "recovery_pair_ramp", "recovery_pair"}, class: BudgetStop,
		},
		{
			name:   "old numbers: the load does not grow",
			script: script{room: map[string]Room{"throughput_10000": stale}},
			after:  "throughput_10000", want: []string{"throughput_10000_wait", "throughput_10000_wait_2", "confirm_10000"}, class: SafetyStop,
		},
		{
			name:   "old numbers once: it goes on",
			script: script{room: map[string]Room{"throughput_10000": stale, "throughput_10000_wait": {}}},
			after:  "throughput_10000", want: []string{"throughput_10000_wait", "throughput_12500_ramp"}, class: LowerBound,
		},
		{
			name:   "a wave fails: the users stay with fewer messages, and more of them come",
			script: script{bad: map[string]Outcome{"waves_100000": slow}},
			after:  "waves_100000", want: []string{"waves_100000_settle", "waves_150000_ramp", "waves_150000", "waves_200000_ramp", "reference_200000", "throughput_5000_ramp"},
			class: LowerBound,
		},
		{
			name:   "the reference fails: 3,000 instead of 5,000",
			script: script{bad: map[string]Outcome{"reference_200000": slow}},
			after:  "reference_200000", want: []string{"reference_200000_settle", "reference_200000_ramp", "reference_200000_2", "throughput_3500_ramp"},
			class: ServerLimit,
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Reference); a.Best.Level.Sends != 3000 || a.Label == "" || a.Best.Seconds != 1200 {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "the backend is not well after a burst: it rests, and the next burst comes",
			script: script{bad: map[string]Outcome{"bursts_5000_recover": slow}},
			after:  "bursts_5000_recover", want: []string{"bursts_2500_settle", "bursts_5000_back_2", "bursts_5000_gate_2", "bursts_15000_burst"},
			class: LowerBound,
		},
		{
			name:   "a fault from which it does not come back",
			script: script{bad: map[string]Outcome{"faults_chat_after": slow}},
			after:  "faults_chat_after", want: []string{"faults_5000_settle", "faults_32500_ramp_2", "faults_connection"},
			class: LowerBound,
		},
		{
			name:   "a way up is only bad in numbers that come late",
			script: script{correct: map[string]Outcome{"throughput_10000_ramp": slow}},
			after:  "throughput_10000_ramp", want: []string{"throughput_10000", "throughput_12500_ramp"},
			class: LowerBound,
		},
		{
			name:   "a hold is bad in numbers that come late: the run goes back",
			script: script{correct: map[string]Outcome{"throughput_10000": slow}},
			after:  "throughput_10000", want: []string{"throughput_12500_ramp", "throughput_3500_settle", "throughput_7500_ramp_2", "throughput_7500_2", "throughput_8000_ramp"},
			class: ServerLimit,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.script.extra = 2 * time.Hour
			w := c.script.play(t, line)
			names := w.names()
			i := slices.Index(names, c.after)
			if i < 0 {
				t.Fatalf("there was no %s:\n%s", c.after, tell(w))
			}
			if got := names[i+1 : min(i+1+len(c.want), len(names))]; !slices.Equal(got, c.want) || len(c.want) == 0 && i+1 < len(names) {
				t.Errorf("after %s came %v, want %v", c.after, names[i+1:min(i+8, len(names))], c.want)
			}
			if a := w.axis(plan.Throughput); a.Class != c.class {
				t.Errorf("the class is %s, want %s", a.Class, c.class)
			}
			if c.check != nil {
				c.check(t, w)
			}
		})
	}
}

func TestFixedBurstsAreLeftOutIfTheWorkWouldWaitTooLong(t *testing.T) {
	w := Model{Sends: 6_100, Notice: 130 * time.Second, Waits: true, Extra: 2 * time.Hour}.Try(fixedLine(t, plan.Fixed200))
	names := w.names()
	if !slices.Contains(names, "bursts_10000_burst") || slices.Contains(names, "bursts_25000_burst") {
		t.Errorf("%v", names)
	}
	skipped := w.axis(plan.Bursts).Skipped
	if len(skipped) == 0 || !strings.Contains(skipped[len(skipped)-1].Why, "would wait") {
		t.Errorf("nobody says why: %+v", skipped)
	}
}

// Anything may happen: what is always true?
func TestFixedWithAnyBackend(t *testing.T) {
	for profile, times := range map[string]int{plan.Fixed200: 3000, plan.FixedSmall: 1000, plan.BK300: 1000} {
		line := fixedLine(t, profile)
		r := rand.New(rand.NewPCG(7, 200))
		for n := range times {
			m := random(r, line.Peak())
			if n%2 == 0 {
				m.Room.Users, m.Room.Calls, m.Users = 0, 0, 0 // or only few get to the search
			}
			if m.Waits = n%3 == 0; m.Waits {
				m.Notice = 130 * time.Second
			}
			if n%5 == 0 {
				at := time.Duration(r.Int64N(int64(line.Length()/time.Second))) * time.Second
				m.Repairs = []Repair{{At: at, For: time.Duration(60+r.IntN(900)) * time.Second, Late: n%2 == 0}}
			}
			w := m.Try(line)
			if bad := fixedRules(line, w, m); len(bad) > 0 {
				t.Fatalf("%s, backend %d: %+v\n%v\n%s", profile, n, m, bad, tell(w))
			}
			if n%50 == 0 && !reflect.DeepEqual(w, m.Try(line)) {
				t.Fatalf("%s, backend %d: the second time, the way was another one", profile, n)
			}
		}
	}
}

// fixedRules are true for each way.
func fixedRules(line plan.Timeline, w Way, m Model) (bad []string) {
	fail := func(format string, args ...any) { bad = append(bad, fmt.Sprintf(format, args...)) }
	c := newCourse(line)
	fine := c.fine()
	if w.Length() > line.Length()+m.Extra {
		fail("%v is longer than the plan and %v", w.Length(), m.Extra)
	}
	if err := w.Timeline().Check(); err != nil && !strings.Contains(err.Error(), "no length") {
		fail("%v", err)
	}
	names := map[string]bool{}
	full, back := false, false
	for i, x := range w.Ran {
		s, l := x.Stage, x.Stage.Level
		if names[s.Name] {
			fail("two stages are called %s", s.Name)
		}
		names[s.Name] = true
		back = back || s.Phase == plan.Recovery
		full = full || s.Phase != plan.Rising
		switch {
		case l.Users > c.top.Users:
			fail("%s has more users than the crowd", s.Name)
		case back && s.Phase != plan.Recovery:
			fail("%s comes after the way back has begun", s.Name)
		case full && !back && (l.Users != c.top.Users || l.PairCalls != c.top.PairCalls || l.Active != 0):
			fail("%s changes more than the messages: %+v", s.Name, l)
		}
		if m.Room.Sends > 0 && l.Sends > m.Room.Sends+tiny && l.Sends > plan.Probe {
			fail("%s has more messages than the workers can write", s.Name)
		}
		if m.Room.Users > 0 && l.Users > m.Room.Users && l.Users > 2 {
			fail("%s has more users than fit", s.Name)
		}
		// After a failure there is never more load at once.
		if i > 0 {
			p := w.Ran[i-1]
			if p.Health == Missed && !p.Excused && p.Stage.Check != plan.CheckNone && s.Check != plan.CheckNone && l.Sends > p.Level.Sends+tiny && s.Phase != plan.Recovery {
				fail("%s follows the failure of %s with more messages", s.Name, p.Stage.Name)
			}
		}
		if s.Phase == plan.Throughput && s.Hold > 0 && s.Check == plan.CheckHold && s.Hold < c.look.Hold {
			fail("%s is held for only %v", s.Name, s.Hold)
		}
	}
	if n := len(w.Ran); n == 0 || w.Ran[n-1].Stage.Level.Users != 2 {
		fail("the run does not end with the first two users")
	}
	a, long := w.axis(plan.Throughput), w.axis(plan.Confirmed)
	for _, p := range []*Point{a.Best, long.Best} {
		if p != nil && (!m.Healthy(p.Level) || p.Level.Users != c.top.Users) {
			fail("%+v is given as healthy", p)
		}
	}
	// The limit is found to one small step if nothing was in the way.
	if a.Class == ServerLimit && a.Best != nil && a.Failed != nil && long.Incomplete == "" && m.Repairs == nil {
		if gap := a.Failed.Level.Sends - a.Best.Level.Sends; gap > fine+tiny && a.Ceiling != Clock && !slices.ContainsFunc(w.Notes, func(n Told) bool { return strings.Contains(n.Why, "no time") }) {
			fail("between the healthy and the failed rate are %v messages/s", gap)
		}
	}
	if a.Best != nil && long.Best == nil && long.Incomplete == "" {
		fail("nobody says why the best rate was not confirmed")
	}
	if long.Best != nil && long.Best.Seconds < c.enough.Seconds()-1 && long.Incomplete == "" {
		fail("%v s are called a confirmation", long.Best.Seconds)
	}
	ran := map[int]bool{}
	for _, x := range w.Ran {
		ran[x.Stage.Row] = true
	}
	for _, a := range w.Axes {
		for _, s := range a.Skipped {
			if ran[s.Row] || s.Why == "" {
				fail("row %d: %+v", s.Row, s)
			}
			ran[s.Row] = true
		}
	}
	for _, s := range line {
		if !ran[s.Row] {
			fail("nobody says what became of row %d, %s", s.Row, s.Name)
		}
	}
	return bad
}

// The validator that came with plan v7, part 10: the steps for each pair of rates.
func TestFixedStepsAreThoseOfTheValidator(t *testing.T) {
	line := fixedLine(t, plan.Fixed200)
	for _, c := range []struct{ limit, pass, fail float64 }{{12_499, 10_000, 12_500}, {34_999, 30_000, 35_000}, {7_499, 5_000, 7_500}} {
		w := Model{Sends: c.limit, Extra: 2 * time.Hour}.Try(line)
		var fine []float64
		for _, r := range w.Ran {
			if s := r.Stage; s.Phase == plan.Throughput && s.Ramp > 0 && s.Row == 0 && math.Mod(s.Level.Sends-c.pass, 500) == 0 && s.Level.Sends > c.pass {
				fine = append(fine, s.Level.Sends)
			}
		}
		var want []float64
		for r := c.pass + 500; r <= c.fail; r += 500 {
			want = append(want, r)
		}
		if !slices.Equal(fine, want) {
			t.Errorf("between %v and %v: %v, want %v", c.pass, c.fail, fine, want)
		}
	}
}
