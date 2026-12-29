package search

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// These tests are about failures that look like a limit and are none.

const lost = "even the load with which it began"

func users(a Axis) int {
	if a.Best == nil {
		return 0
	}
	return a.Best.Level.Users
}

func sends(a Axis) float64 {
	if a.Best == nil {
		return 0
	}
	return a.Best.Level.Sends
}

// After a burst of 2.5 times the load, much work waits. If the backend has little
// more power than it needs, that takes longer than the plan has for it.
func TestTheWorkBehindABurst(t *testing.T) {
	line := must(t, plan.Axes250)
	eased := 0
	for limit := 500.0; limit < 40_000; limit *= 1.07 {
		m := Model{Sends: limit, PerUser: 0.004, Waits: true, Notice: 130 * time.Second, Extra: twoHours}
		way := m.Try(line)
		a := way.axis(plan.Throughput)
		most := limit - m.PerUser*float64(a.Fixed.Users)
		if a.Best == nil || a.Burst == nil || a.Best.Level.Sends > most+tiny || a.Best.Level.Sends < a.Fixed.Sends || a.Failed == nil || a.Failed.Level.Sends <= a.Fixed.Sends || way.told(lost) {
			t.Errorf("limit %.0f: fixed %+v, best %+v, burst %+v, failed %+v\n%s", limit, a.Fixed, a.Best, a.Burst, a.Failed, tell(way))
			break
		}
		if left := most - a.Best.Level.Sends; left > max(0.06*most, 1.5*a.Step.Sends) {
			t.Errorf("limit %.0f: the best of %.0f is %.0f", limit, most, a.Best.Level.Sends)
		}
		if c := way.axis(plan.Connections); c.Fixed.Users != a.Fixed.Users {
			t.Errorf("limit %.0f: the next part begins with %d users, and not with %d", limit, c.Fixed.Users, a.Fixed.Users)
		}
		for _, name := range way.names() {
			if strings.HasSuffix(name, "_ease") {
				eased++
			}
		}
	}
	if eased < 5 {
		t.Errorf("only %d bursts needed fewer messages after them", eased)
	}
}

// If the backend stays slow after a burst, the load of before is too much.
func TestABurstThatBreaksTheBackend(t *testing.T) {
	line := must(t, plan.Axes250)
	m := Model{Extra: twoHours}
	after := false
	way := try(line, m.Extra, m.room, func(i int, s plan.Stage, before plan.Level, from time.Duration) Outcome {
		after = after || s.Phase == plan.Throughput
		if after && s.Level.Sends > 4000 {
			return Outcome{Index: i, Stage: s, Level: s.Level, Health: Missed, Ceiling: Goal, Why: "it is slow", From: from, To: from + s.Length()}
		}
		return m.Outcome(i, s, before, from)
	})
	if a := way.axis(plan.Throughput); !way.told(lost) || a.Failed == nil || a.Failed.Level.Sends > 10_000 {
		t.Errorf("%+v\n%s", a, tell(way))
	}
	if r := way.axis(plan.Reference); r.Best == nil || r.Best.Level.Sends != 10_000 || r.Best.Later == "" {
		t.Errorf("the result of the reference load is gone: %+v", r.Best)
	}
}

// The controller ends a stage as soon as a program has ended, and only some seconds
// later it is known that somebody repairs it.
func TestARepairThatBeginsLate(t *testing.T) {
	line := must(t, plan.Axes250)
	calm := Model{}.Try(line)
	for _, name := range []string{
		"waves_10000_ramp", "waves_25000_ramp", "waves_50000", "waves_200000", "reference_250000_ramp", "reference_250000",
		"waves_200000_recover", "throughput_10000_recover", "throughput_15000_ramp", "throughput_30000", "connections_300000_ramp", "connections_300000", "combined_325000", "combined_360000",
	} {
		r := calm.Ran[slices.Index(calm.names(), name)]
		for _, long := range []time.Duration{2 * time.Minute, 5 * time.Minute, 9 * time.Minute} {
			way := Model{Extra: twoHours, Repairs: []Repair{{At: r.From + 5*time.Second, For: long, Late: true}}}.Try(line)
			if !slices.Contains(way.names(), name+"_2") {
				t.Errorf("%s did not run again after %v\n%s", name, long, tell(way))
			}
			for _, a := range way.Axes {
				if a.Ceiling != Top || a.Failed != nil || a.Coarse != nil || len(a.Skipped) > 0 {
					t.Errorf("%s, %v: %+v\n%s", name, long, a, tell(way))
				}
			}
		}
	}
}

// Something that breaks at the same load each time is no accident.
func TestALoadThatBreaksSomethingEachTime(t *testing.T) {
	line := must(t, plan.Axes250)
	for _, late := range []bool{false, true} {
		var repairs []Repair
		room := func(at time.Duration) Room { return Model{Repairs: repairs}.room(at) }
		way := try(line, twoHours, room, func(i int, s plan.Stage, before plan.Level, from time.Duration) Outcome {
			o := Model{}.Outcome(i, s, before, from)
			if s.Level.Users < 100_000 || s.Hold == 0 || s.Phase == plan.Recovery {
				return o
			}
			repairs = append(repairs, Repair{At: from, For: 4 * time.Minute, Late: late})
			o.To = min(o.To, from+noticedAfter)
			o.Level, o.Health, o.Ceiling, o.Why = s.At(before, o.To-from), Missed, Down, "a program has ended"
			return o
		})
		if a := way.axis(plan.Rising); a.Ceiling != Down || a.Failed == nil || users(a) >= 100_000 || users(a) < 50_000 || len(way.Ran) > 150 {
			t.Errorf("late %v: %d stages, %+v\n%s", late, len(way.Ran), a, tell(way))
		}
	}
}

// ways compares runs that are disturbed once with the calm one.
func disturbed(t *testing.T, m Model, disturb func(line plan.Timeline, question int) Way) {
	t.Helper()
	line := must(t, plan.Axes250)
	calm := m.Try(line)
	for n := range len(calm.Ran) - 3 { // then there is only the way back
		way := disturb(line, n)
		for i, a := range way.Axes {
			if i >= len(calm.Axes) || a.Phase == plan.Recovery {
				break
			}
			want := calm.Axes[i]
			if a.Best == nil != (want.Best == nil) || float64(users(a)) < 0.9*float64(users(want)) || sends(a) < 0.9*sends(want) {
				t.Errorf("disturbed at %d (%s): %s has %+v, and not %+v\n%s", n, calm.Ran[n].Stage.Name, a.Phase, a.Best, want.Best, tell(way))
				return
			}
		}
	}
}

// One bad number at one moment must not cost a part of the run.
func TestABadNumberForAMoment(t *testing.T) {
	for _, m := range []Model{{Extra: twoHours}, {Extra: twoHours, Sends: 1400, PerUser: 0.01}, {Extra: twoHours, Sends: 27_000, PerUser: 0.01}} {
		disturbed(t, m, func(line plan.Timeline, question int) Way {
			n := -1
			return try(line, m.Extra, func(time.Duration) Room {
				if n++; n == question {
					return Room{Full: "work has waited for 12 s", Ceiling: Safety}
				}
				return Room{}
			}, m.Outcome)
		})
	}
}

// The same with one stage in which the load tool was too slow.
func TestTheLoadToolFailsOnce(t *testing.T) {
	for _, m := range []Model{{Extra: twoHours}, {Extra: twoHours, Sends: 1400, PerUser: 0.01}, {Extra: twoHours, Sends: 27_000, PerUser: 0.01}} {
		calm := m.Try(must(t, plan.Axes250))
		disturbed(t, m, func(line plan.Timeline, stage int) Way {
			return try(line, m.Extra, m.room, func(i int, s plan.Stage, before plan.Level, from time.Duration) Outcome {
				o := m.Outcome(i, s, before, from)
				if growth := calm.Ran[stage].Stage; i == stage && growth.Phase == plan.Rising && s.Check == plan.CheckHold {
					o.Health, o.Ceiling, o.Why = Invalid, Tool, "a worker is too busy"
				}
				return o
			})
		})
	}
}

// The first look at the load with which a part begins can be wrong. Then the part
// goes on.
func TestTheFirstLoadOfAPartIsHealthyAfterAll(t *testing.T) {
	m := Model{Sends: 1400, PerUser: 0.01, Extra: twoHours}
	s := New(must(t, plan.Axes250), m.Extra)
	var now time.Duration
	var news []Outcome
	before, n, wrong, went := plan.Level{}, 0, -1, false
	for {
		step := s.Next(now, news, Room{})
		if len(step.Stages) == 0 {
			break
		}
		news = nil
		for _, x := range step.Stages {
			o := m.Outcome(n, x, before, now)
			if wrong >= 0 && !went { // the numbers of the end have come
				good := s.log[wrong]
				news, went = append(news, Outcome{Index: wrong, Stage: good.Stage, Level: good.Level, Health: Healthy, From: good.out.From, To: good.out.To}), true
			}
			if x.Phase == plan.Connections && x.Hold > 0 && wrong < 0 {
				o.Health, o.Ceiling, o.Why, wrong = Missed, Goal, "users online is 98%", n
			}
			news, now, before, n = append(news, o), o.To, o.Level, n+1
		}
	}
	calm := m.Try(must(t, plan.Axes250))
	for i, a := range s.Axes() {
		if a.Phase == plan.Connections && (a.Best == nil || users(a) < users(calm.Axes[i])*9/10) {
			t.Errorf("%+v, and not %+v", a.Best, calm.Axes[i].Best)
		}
	}
	if wrong < 0 || !went {
		t.Error("nothing was corrected")
	}
}

// What was healthy stays a result, also if the very end goes wrong.
func TestTheEndTakesNoResultAway(t *testing.T) {
	m := Model{Sends: 1400, PerUser: 0.01, Extra: twoHours}
	line := must(t, plan.Axes250)
	calm := m.Try(line)
	way := try(line, m.Extra, m.room, func(i int, s plan.Stage, before plan.Level, from time.Duration) Outcome {
		o := m.Outcome(i, s, before, from)
		if s.Phase == plan.Recovery {
			o.Health, o.Ceiling, o.Why = Missed, Goal, "it is slow"
		}
		return o
	})
	for i, a := range calm.Axes {
		if users(way.Axes[i]) != users(a) || sends(way.Axes[i]) != sends(a) {
			t.Errorf("%s: %+v, and not %+v", a.Phase, way.Axes[i].Best, a.Best)
		}
	}
}

// A hold decides, and not the way up to its load. In a practice run with 200 users
// the only group call with pictures had just begun, and that ended the growth.
func TestTheWayUpFailsAndTheLoadIsHealthy(t *testing.T) {
	media := Outcome{Health: Missed, Ceiling: Goal, Why: "group_video media that arrives is 83.87%, want at least 90"}
	next := []string{"waves_200_burst", "waves_200_recover", "waves_100_valley", "reference_250_ramp"}
	for _, c := range []struct {
		name    string
		profile string
		script  script
		after   string   // what comes directly after this stage
		want    []string // are these
		told    string
		failed  int // users of the lowest load of the waves that has failed; 0: all of the plan runs
	}{
		{
			"it is known together with the hold", plan.AxesSmall,
			script{correct: map[string]Outcome{"waves_200_ramp": media}},
			"waves_200", next, "waves_200_ramp does not count", 0,
		},
		{
			"it is known when the next step already runs", plan.AxesSmall,
			script{correct: map[string]Outcome{"waves_200_ramp": media}, after: 2},
			"waves_200", next, "waves_200_ramp does not count", 0,
		},
		{
			"the load tool was too slow on the way up", plan.AxesSmall,
			script{correct: map[string]Outcome{"waves_200_ramp": busy}},
			"waves_200", next, "waves_200_ramp does not count", 0,
		},
		{
			"there is no hold directly behind it", plan.Axes250,
			script{correct: map[string]Outcome{"waves_10000_ramp": slow, "waves_25000_ramp": slow}},
			"waves_10000_ramp", []string{"waves_25000_ramp", "waves_50000_ramp", "waves_50000", "waves_50000_burst"}, "waves_10000_ramp does not count", 0,
		},
		{
			"there is none, and the next load is too much", plan.Axes250,
			script{correct: map[string]Outcome{"waves_25000_ramp": slow}, bad: map[string]Outcome{"waves_50000_ramp": slow}, extra: twoHours},
			"waves_50000_ramp", []string{"waves_25000_settle", "waves_35400_ramp", "waves_35400"}, "waves_25000_ramp does not count", 50_000,
		},
		{
			"there is none, and its load is too much as well", plan.Axes250,
			script{correct: map[string]Outcome{"waves_25000_ramp": slow}, bad: map[string]Outcome{"waves_50000_ramp": slow, "waves_25000_settle": down}, extra: twoHours},
			"waves_50000_ramp", []string{"waves_25000_settle", "waves_10000_settle", "waves_15800_ramp"}, "waves_25000_ramp counts after all", 25_000,
		},
		{
			"the hold is not healthy either", plan.AxesSmall,
			script{correct: map[string]Outcome{"waves_200_ramp": media}, bad: map[string]Outcome{"waves_200": slow}, extra: twoHours},
			"waves_200", []string{"waves_150_settle", "waves_173_ramp", "waves_173"}, "", 200,
		},
		{
			"a server has ended on the way up", plan.AxesSmall,
			script{correct: map[string]Outcome{"waves_200_ramp": down}, extra: twoHours},
			"waves_200", []string{"waves_200_settle", "reference_200"}, "", 200,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			line := must(t, c.profile)
			way := c.script.play(t, line)
			names := way.names()
			got := names[slices.Index(names, c.after)+1:]
			if got = got[:min(len(got), len(c.want))]; !slices.Equal(got, c.want) {
				t.Errorf("after %s come %v, want %v", c.after, got, c.want)
			}
			failed := 0
			if a := way.axis(plan.Rising); a.Failed != nil {
				failed = a.Failed.Level.Users
			}
			if failed != c.failed || c.failed == 0 && len(way.Ran) != len(line) {
				t.Errorf("%d users have failed, want %d; %d stages ran", failed, c.failed, len(way.Ran))
			}
			if c.told != "" && !way.told(c.told) || c.told == "" && way.told("does not count") {
				t.Errorf("want the note %q", c.told)
			}
			for name := range c.script.correct {
				if way.Ran[slices.Index(names, name)].Health == Healthy {
					t.Errorf("%s is not shown as it was", name)
				}
			}
			if t.Failed() {
				t.Log(tell(way))
			}
		})
	}
}

// If the hold was not healthy after all, the way up counts again.
func TestTheHoldBehindTheWayUpIsCorrected(t *testing.T) {
	way := script{correct: map[string]Outcome{"throughput_15_ramp": slow, "throughput_15": slow}, extra: twoHours}.play(t, must(t, plan.AxesSmall))
	names := way.names()
	i := slices.Index(names, "throughput_15")
	if got, want := names[i+1:i+4], []string{"throughput_20_ramp", "throughput_10_settle", "throughput_10_again"}; !slices.Equal(got, want) {
		t.Errorf("%v, want %v", got, want)
	}
	if a := way.axis(plan.Throughput); !way.told("throughput_15_ramp does not count") || !way.told("throughput_15_ramp counts after all") || a.Failed == nil || a.Failed.Level.Sends != 15 || sends(a) >= 15 {
		t.Errorf("%+v\n%s", a, tell(way))
	}
}

// Whichever ways up fail: as long as their loads are healthy, all of the plan runs,
// and nothing else.
func TestEveryWayUpFailsAndAllLoadsAreHealthy(t *testing.T) {
	for _, profile := range []string{plan.Axes250, plan.AxesSmall} {
		line := must(t, profile)
		fails := map[string]Outcome{}
		for i, s := range line[1:] {
			if s.Ramp > 0 && s.Hold == 0 && more(s.Level, line[i].Level) {
				fails[s.Name] = slow
			}
		}
		for _, after := range []int{1, 2, 3} {
			way := script{correct: fails, after: after}.play(t, line)
			if got := way.Timeline(); len(fails) < 20 || !slices.Equal(got, line) {
				t.Errorf("%s: %d ways up have failed, and %d of %d stages ran\n%s", profile, len(fails), len(got), len(line), tell(way))
			}
			for _, a := range way.Axes {
				if a.Ceiling != Top || a.Failed != nil || a.Coarse != nil || len(a.Skipped) > 0 {
					t.Errorf("%s: %+v", profile, a)
				}
			}
		}
	}
}
