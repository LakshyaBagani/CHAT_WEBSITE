package search

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// script is a run with a backend that can take everything, or with another one. What
// is different is written here, by the names of the stages.
type script struct {
	backend Model
	bad     map[string]Outcome // how a stage goes: Health, Ceiling and Why
	early   map[string]time.Duration
	correct map[string]Outcome // what is learned later, while the next stage runs
	after   int                // or so many stages later
	room    map[string]Room    // from the end of this stage on
	late    map[string]time.Duration
	extra   time.Duration
}

func (x script) play(t *testing.T, line plan.Timeline) (way Way) {
	t.Helper()
	s := For(line, x.extra)
	var now time.Duration
	var news, learned []Outcome
	waiting := new(float64)
	room, written := x.room[""]
	for range 200 {
		if !written {
			room = x.backend.room(now)
		}
		step := s.Next(now, append(news, learned...), room)
		for _, n := range step.Notes {
			way.Notes = append(way.Notes, Told{n, now})
		}
		if way.Axes = s.Axes(); len(step.Stages) == 0 {
			way.excuse(s)
			return way
		}
		news, learned = nil, nil
		for _, st := range step.Stages {
			before := st.Level
			if n := len(way.Ran); n > 0 {
				before = way.Ran[n-1].Level
			}
			if n := len(way.Ran) - max(x.after, 1); n >= 0 {
				if o, ok := x.correct[way.Ran[n].Stage.Name]; ok {
					was := &way.Ran[n].Outcome
					was.Health, was.Ceiling, was.Why = o.Health, o.Ceiling, o.Why
					learned = append(learned, *was)
				}
			}
			o := x.backend.outcome(len(way.Ran), st, before, now, waiting)
			if b, ok := x.bad[st.Name]; ok {
				o.Health, o.Ceiling, o.Why = b.Health, b.Ceiling, b.Why
			}
			if after, ok := x.early[st.Name]; ok {
				o.To, o.Level = now+after, st.At(before, after)
			}
			if r, ok := x.room[st.Name]; ok {
				room, written = r, true
			}
			way.Ran, news, now = append(way.Ran, Ran{Outcome: o, Before: before}), append(news, o), o.To+x.late[st.Name]
			if o.To-o.From < st.Length() {
				break
			}
		}
	}
	t.Fatal("the run does not end")
	return way
}

func (w Way) names() (list []string) {
	for _, r := range w.Ran {
		list = append(list, r.Stage.Name)
	}
	return list
}

func (w Way) axis(p plan.Phase) Axis {
	for _, a := range w.Axes {
		if a.Phase == p {
			return a
		}
	}
	return Axis{}
}

var (
	slow    = Outcome{Health: Missed, Ceiling: Goal, Why: "too slow"}
	down    = Outcome{Health: Missed, Ceiling: Down, Why: "a server is down"}
	busy    = Outcome{Health: Invalid, Ceiling: Tool, Why: "a worker is too busy"}
	wrong   = Outcome{Health: Critical, Ceiling: Goal, Why: "a message that nobody wrote"}
	good    = Outcome{Health: Healthy}
	stale   = Room{Full: "the numbers are old", Ceiling: Safety}
	noMoney = Room{Full: "there is no money", Ceiling: Money}
)

func TestWays(t *testing.T) {
	line := must(t, plan.Axes250)
	for _, c := range []struct {
		name   string
		script script
		after  string   // what comes directly after this stage
		want   []string // are these
		check  func(t *testing.T, w Way)
	}{
		{
			name:   "a cold backend is slow at first, and all of the plan runs",
			script: script{bad: map[string]Outcome{"pair": slow, "pair_audio": down}, extra: 2 * time.Hour},
			after:  "pair", want: []string{"waves_2_once_more", "pair_audio", "waves_2_once_more_2", "pair_video", "pair_alone", "waves_10000_ramp"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Reference); len(w.Ran) != 79 || w.axis(plan.Rising).Failed != nil || a.Best == nil || a.Best.Level.Users != 250_000 {
					t.Errorf("%d stages, %+v", len(w.Ran), a)
				}
				if !w.told("once more: 2 users with 0.2 messages/s") {
					t.Error("nobody has said why the first stage ran twice")
				}
			},
		},
		{
			name:   "it is slow again after the first step",
			script: script{bad: map[string]Outcome{"waves_10000_ramp": slow, "waves_2_settle": slow, "waves_2_once_more": slow}, extra: 2 * time.Hour},
			after:  "waves_10000_ramp", want: []string{"waves_2_settle", "waves_2_once_more", "waves_2_once_more_2", "waves_5000_ramp", "waves_5000"},
		},
		{
			name:   "the first two users never have a good answer",
			script: script{bad: map[string]Outcome{"pair": slow, "waves_2_once_more": slow, "waves_2_once_more_2": slow, "waves_2_once_more_3": slow}, extra: 2 * time.Hour},
			after:  "pair", want: []string{"waves_2_once_more", "waves_2_once_more_2", "waves_2_once_more_3", "recovery_pair"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Throughput); a.Best != nil || a.Ceiling != Goal || len(a.Skipped) != 24 {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "the first ramp fails",
			script: script{bad: map[string]Outcome{"waves_10000_ramp": slow}},
			after:  "waves_10000_ramp",
			want: []string{
				"waves_2_settle", "waves_5000_ramp", "waves_5000", "waves_7070_ramp", "waves_7070", "waves_8410_ramp", "waves_8410",
				"reference_8410", "throughput_843_burst", "throughput_337_recover", "throughput_506_ramp",
			},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Reference); a.Ceiling != Goal || a.Failed == nil || a.Failed.Level.Users != 10_000 || a.Label == "" {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "a ramp is ended early",
			script: script{bad: map[string]Outcome{"waves_50000_ramp": down}, early: map[string]time.Duration{"waves_50000_ramp": 150 * time.Second}},
			after:  "waves_50000_ramp", want: []string{"waves_25000_settle", "waves_30600_ramp", "waves_30600", "waves_33900_ramp", "waves_33900", "reference_33900"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Rising); a.Ceiling != Down || a.Failed.Level.Users != 37_500 || a.Failed.Seconds != 150 {
					t.Errorf("%+v, failed: %+v", a, a.Failed)
				}
			},
		},
		{
			name:   "a failed burst is only noted",
			script: script{bad: map[string]Outcome{"waves_100000_burst": slow, "throughput_25000_burst": slow}},
			after:  "waves_100000_burst", want: []string{"waves_100000_recover", "waves_50000_valley", "waves_150000_ramp"},
			check: func(t *testing.T, w Way) {
				if len(w.Ran) != 77 {
					t.Errorf("%d stages", len(w.Ran))
				}
				if b := w.axis(plan.Throughput).Burst; b == nil || b.Health != Missed || b.Seconds != 60 || len(b.Stages) != 2 {
					t.Errorf("%+v", b)
				}
				if b := w.axis(plan.Rising).Burst; b == nil || b.Level.Sends != 20_000 || b.Health != Healthy {
					t.Errorf("%+v", b)
				}
			},
		},
		{
			name:   "a burst is ended early, and what belongs to it is forgotten",
			script: script{bad: map[string]Outcome{"waves_100000_burst": down}, early: map[string]time.Duration{"waves_100000_burst": 89 * time.Second}},
			after:  "waves_100000_burst", want: []string{"waves_100000_settle", "waves_50000_valley", "waves_150000_ramp"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Rising); len(a.Skipped) == 0 || a.Skipped[0].Row != 15 {
					t.Errorf("%+v", a.Skipped)
				}
			},
		},
		{
			name:   "no recovery after a burst",
			script: script{bad: map[string]Outcome{"waves_100000_recover": slow}},
			after:  "waves_100000_recover", want: []string{"waves_100000_recover_2", "waves_50000_valley", "waves_150000_ramp"},
		},
		{
			name:   "the last healthy load is not healthy any more",
			script: script{bad: map[string]Outcome{"waves_150000_ramp": down, "waves_100000_settle": down}},
			after:  "waves_150000_ramp", want: []string{"waves_100000_settle", "waves_50000_settle", "waves_70700_ramp"},
		},
		{
			name:   "nothing is healthy any more",
			script: script{bad: map[string]Outcome{"waves_150000_ramp": down, "waves_100000_settle": down, "waves_50000_settle": down, "waves_25000_settle": down}},
			after:  "waves_150000_ramp", want: []string{"waves_100000_settle", "waves_50000_settle", "waves_25000_settle", "recovery_5000_ramp", "recovery_pair_ramp", "recovery_pair"},
		},
		{
			name:   "the long hold of the reference fails",
			script: script{bad: map[string]Outcome{"reference_250000": slow}},
			after:  "reference_250000", want: []string{"reference_200000_settle", "throughput_20000_burst"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Throughput); a.Fixed.Users != 200_000 || !strings.Contains(a.Label, "200,000 users instead of 250,000") {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "the reference of a smaller crowd fails, and once more with 80%",
			script: script{bad: map[string]Outcome{"waves_25000_ramp": slow, "waves_15800_ramp": slow, "waves_12600_ramp": slow, "reference_10000": slow}},
			after:  "reference_10000", want: []string{"reference_8000_settle", "reference_8000_confirm", "throughput_800_burst"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Reference); a.Best == nil || a.Best.Level.Users != 8000 || a.Best.Seconds != 240+1200 {
					t.Errorf("%+v", a.Best)
				}
			},
		},
		{
			name:   "a rate fails, and without extra time there is none for small steps",
			script: script{bad: map[string]Outcome{"throughput_30000": slow}},
			after:  "throughput_30000",
			want:   []string{"throughput_25000_settle", "throughput_25000_confirm", "throughput_10000_back", "throughput_10000_gate", "connections_275000_ramp"},
			check: func(t *testing.T, w Way) {
				a := w.axis(plan.Throughput)
				if a.Best.Level.Sends != 25_000 || a.Held.Level.Sends != 25_000 || a.Held.Seconds < 1200 || a.Failed.Level.Sends != 30_000 || a.Ceiling != Goal || a.Label != "" || a.Incomplete != "" {
					t.Errorf("%+v %+v %+v", a.Best, a.Held, a.Failed)
				}
				if n := len(a.Skipped); n != 12 || a.Skipped[0].Row != 39 {
					t.Errorf("%d rows were skipped: %+v", n, a.Skipped)
				}
			},
		},
		{
			name:   "the highest rate fails: there is only time for the way back",
			script: script{bad: map[string]Outcome{"throughput_60000": slow}},
			after:  "throughput_60000", want: []string{"throughput_10000_settle", "connections_275000_ramp"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Throughput); a.Best.Level.Sends != 55_000 || a.Failed.Level.Sends != 60_000 {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "the first rate fails, so the next axis has an easy one",
			script: script{bad: map[string]Outcome{"throughput_15000_ramp": slow, "throughput_12000_ramp": slow}},
			after:  "throughput_12000_ramp",
			want:   []string{"throughput_11500_settle", "throughput_11500_confirm", "throughput_10000_back", "throughput_10000_gate", "connections_250000_start_ramp", "connections_250000_start", "connections_275000_ramp"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Connections); a.Fixed.Sends != 6900 || a.Best.Level.Sends != 6900 || a.Best.Level.Crowd() != 250_000 {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "the last crowd fails in the confirmation",
			script: script{bad: map[string]Outcome{"connections_360000_confirm": slow}},
			after:  "connections_360000_confirm", want: []string{"connections_250000_settle", "combined_275000_ramp"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Connections); a.Best.Level.Users != 350_000 || a.Ceiling != Goal {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "the last load of all fails",
			script: script{bad: map[string]Outcome{"combined_360000": slow}},
			after:  "combined_360000", want: []string{"recovery_50000_ramp", "recovery_pair_ramp", "recovery_pair"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Combined); a.Best.Level.Users != 350_000 || a.Failed.Level.Users != 360_000 || a.Ceiling != Goal || w.Length() != 15_300*time.Second {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "a good outcome is corrected while the next stage runs",
			script: script{correct: map[string]Outcome{"throughput_20000": slow}},
			after:  "throughput_20000", want: []string{"throughput_25000_ramp", "throughput_15000_settle", "throughput_15000_again", "throughput_15500_ramp"},
		},
		{
			name:   "a bad outcome is corrected while the last healthy load is held",
			script: script{bad: map[string]Outcome{"throughput_20000": slow}, correct: map[string]Outcome{"throughput_20000": good}},
			after:  "throughput_20000", want: []string{"throughput_15000_settle", "throughput_20000_ramp_2", "throughput_20000_2", "throughput_25000_ramp"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Throughput); a.Failed != nil {
					t.Errorf("%+v", a.Failed)
				}
			},
		},
		{
			name:   "the workers are too busy: the axis ends, and the next one goes on",
			script: script{bad: map[string]Outcome{"throughput_30000_ramp": busy, "throughput_30000_ramp_2": busy}},
			after:  "throughput_30000_ramp",
			want:   []string{"throughput_25000_settle", "throughput_30000_ramp_2", "throughput_25000_settle_2", "throughput_25000_confirm", "throughput_10000_back", "throughput_10000_gate", "connections_275000_ramp"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Throughput); a.Ceiling != Tool || a.Failed.Health != Invalid {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "wrong data ends everything",
			script: script{bad: map[string]Outcome{"throughput_30000_ramp": wrong}},
			after:  "throughput_30000_ramp", want: nil,
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Connections); a.Ceiling != Goal || len(a.Skipped) != 12 {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "wrong data that is found later ends everything too",
			script: script{correct: map[string]Outcome{"waves_50000": wrong}},
			after:  "waves_50000", want: []string{"waves_50000_burst", "waves_50000_recover"},
		},
		{
			name:   "a rung is lowered to the room",
			script: script{room: map[string]Room{"": {Users: 310_000, Sends: 28_000}}},
			after:  "throughput_25000",
			want:   []string{"throughput_28000_ramp", "throughput_28000", "throughput_28000_confirm", "throughput_10000_back"},
			check: func(t *testing.T, w Way) {
				if a, b := w.axis(plan.Throughput), w.axis(plan.Connections); a.Ceiling != Tool || a.Failed != nil || b.Ceiling != Setting || b.Best.Level.Users != 300_000 {
					t.Errorf("%+v %+v", a, b)
				}
			},
		},
		{
			name:   "fewer calls do not end the last axis",
			script: script{room: map[string]Room{"": {Users: 352_000, Calls: 1445}}},
			after:  "combined_300000", want: []string{"combined_325000_ramp", "combined_325000", "combined_350000_ramp", "combined_350000", "combined_350000_ramp_2", "combined_350000_2", "recovery_50000_ramp"},
			check: func(t *testing.T, w Way) {
				a, b := w.axis(plan.Combined), w.axis(plan.Connections)
				if a.Best.Level.PairCalls != 1445 || a.Best.Level.Users != 350_000 || a.Ceiling != Setting || b.Best.Level.Users != 350_000 || b.Ceiling != Setting {
					t.Errorf("%+v %+v", a, b)
				}
			},
		},
		{
			name:   "there is less room than the reference has",
			script: script{room: map[string]Room{"throughput_10000_gate": {Users: 220_000}}},
			after:  "throughput_10000_gate", want: []string{"recovery_44000_ramp", "recovery_pair_ramp", "recovery_pair"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Connections); a.Ceiling != Setting || a.Best != nil {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "there is no money: straight to the way back",
			script: script{room: map[string]Room{"connections_300000": noMoney}},
			after:  "connections_300000", want: []string{"recovery_50000_ramp", "recovery_pair_ramp", "recovery_pair"},
			check: func(t *testing.T, w Way) {
				if a, b := w.axis(plan.Connections), w.axis(plan.Combined); a.Ceiling != Money || a.Best.Level.Users != 300_000 || b.Ceiling != Money || b.Best != nil {
					t.Errorf("%+v %+v", a, b)
				}
			},
		},
		{
			name:   "old numbers end an axis if they stay old, and the next one asks again",
			script: script{room: map[string]Room{"throughput_20000": stale, "connections_250000_wait": {}}},
			after:  "throughput_20000", want: []string{"throughput_20000_wait", "throughput_20000_wait_2", "throughput_10000_back", "throughput_10000_gate", "connections_250000_wait", "connections_275000_ramp"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Throughput); a.Ceiling != Safety || a.Failed != nil {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "the waves wait until the numbers are new again",
			script: script{room: map[string]Room{"waves_25000_ramp": stale, "waves_25000_wait": {}}},
			after:  "waves_25000_ramp", want: []string{"waves_25000_wait", "waves_50000_ramp"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Reference); a.Ceiling != Top || a.Best.Level.Users != 250_000 {
					t.Errorf("%+v", a)
				}
			},
		},
		{
			name:   "nothing may ever grow",
			script: script{room: map[string]Room{"": stale}},
			after:  "pair_alone", want: []string{"waves_2_wait", "waves_2_wait_2", "recovery_pair"},
		},
		{
			name:   "a few seconds late",
			script: script{late: map[string]time.Duration{"waves_25000_ramp": 2 * time.Second, "throughput_15000": 3 * time.Second}},
			after:  "throughput_60000", want: []string{"throughput_10000_back"},
			check: func(t *testing.T, w Way) {
				if len(w.Ran) != 77 || w.Length() != 15_300*time.Second {
					t.Errorf("%d stages in %v", len(w.Ran), w.Length())
				}
			},
		},
		{
			name:   "very late: no time for the last axis",
			script: script{late: map[string]time.Duration{"connections_250000_back": 23 * time.Minute}},
			after:  "connections_250000_back", want: []string{"recovery_50000_ramp", "recovery_pair_ramp", "recovery_pair"},
			check: func(t *testing.T, w Way) {
				if a := w.axis(plan.Combined); a.Ceiling != Clock || a.Best != nil || w.Length() != 15_180*time.Second {
					t.Errorf("%+v, %v", a, w.Length())
				}
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			way := c.script.play(t, line)
			names := way.names()
			i := slices.Index(names, c.after)
			if i < 0 {
				t.Fatalf("%s did not run\n%s", c.after, tell(way))
			}
			got := names[i+1:]
			if got = got[:min(len(got), max(len(c.want), 1))]; !slices.Equal(got, c.want) {
				t.Errorf("after %s come %v, want %v", c.after, got, c.want)
			}
			if c.check != nil {
				c.check(t, way)
			}
			if t.Failed() {
				t.Log(tell(way))
			}
		})
	}
}

func TestAPlanWithoutTheRowsIsNoSearch(t *testing.T) {
	step := New(must(t, plan.Small), 0).Next(0, nil, Room{})
	if len(step.Stages) != 0 || len(step.Notes) != 1 {
		t.Errorf("%+v", step)
	}
}

func TestNumbers(t *testing.T) {
	for x, want := range map[float64]float64{35_355: 35_400, 1414.2: 1410, 0.2: 0.2, 12.345: 12.3, 999.6: 1000, 0: 0} {
		if got := rounded(x); got != want {
			t.Errorf("%v is rounded to %v, want %v", x, got, want)
		}
	}
	for x, want := range map[float64]string{0.2: "0.2", 999: "999", 1000: "1,000", 1_234_567: "1,234,567", 1005: "1,005"} {
		if got := number(x); got != want {
			t.Errorf("%v is written as %s, want %s", x, got, want)
		}
	}
}
