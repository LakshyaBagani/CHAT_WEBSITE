package search

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

const twoHours = 2 * time.Hour

// of are the names of the stages of a phase that have one of these endings. An
// ending of "" is a hold.
func (w Way) of(phase plan.Phase, from string) (list []string) {
	names := w.names()
	i := slices.Index(names, from)
	for j, r := range w.Ran {
		if i >= 0 && j > i && r.Stage.Phase == phase {
			list = append(list, r.Stage.Name)
		}
	}
	return list
}

// small are the names of the small steps between two loads: a ramp and a hold.
func small(phase plan.Phase, from, to, by int) (list []string) {
	for x := from; x <= to; x += by {
		name := fmt.Sprintf("%s_%d", phase, x)
		list = append(list, name+"_ramp", name)
	}
	return list
}

func join(lists ...[]string) []string { return slices.Concat(lists...) }

func (w Way) told(what string) bool {
	return slices.ContainsFunc(w.Notes, func(n Told) bool { return strings.Contains(n.What+": "+n.Why, what) })
}

func wantLevel(t *testing.T, what string, p *Point, users int, sends float64) {
	t.Helper()
	if p == nil || p.Level.Users != users || p.Level.Sends != sends {
		t.Errorf("%s is %+v, want %d users and %v messages/s", what, p, users, sends)
	}
}

func TestSmallStepsOfTheMessages(t *testing.T) {
	line := must(t, plan.Axes250)
	way := script{extra: twoHours, bad: map[string]Outcome{"throughput_35000": slow, "throughput_34500": slow}}.play(t, line)
	want := join([]string{"throughput_30000_settle", "throughput_30000_again"}, small(plan.Throughput, 30_500, 34_500, 500),
		[]string{"throughput_34000_settle", "throughput_34000_confirm", "throughput_10000_back", "throughput_10000_gate"})
	if got := way.of(plan.Throughput, "throughput_35000"); !slices.Equal(got, want) {
		t.Errorf("after the first failure come\n%v, want\n%v", got, want)
	}
	a := way.axis(plan.Throughput)
	wantLevel(t, "the best load", a.Best, 250_000, 34_000)
	wantLevel(t, "the longest hold", a.Held, 250_000, 34_000)
	wantLevel(t, "the first failure", a.Coarse, 250_000, 35_000)
	wantLevel(t, "the lowest failure", a.Failed, 250_000, 34_500)
	if a.Held.Seconds < 1200 || a.Step != (plan.Level{Sends: 500}) || a.Incomplete != "" || a.Ceiling != Goal {
		t.Errorf("%+v, held: %+v", a, a.Held)
	}
	for _, x := range []string{
		"the first failure of this part: 35,000 messages/s", "hold 30,000 messages/s once more", "a small step to 30,500 messages/s",
		"a small step has failed: 34,500 messages/s", "hold 34,000 messages/s for 20 minutes", "confirmed: 34,000 messages/s",
	} {
		if !way.told(x) {
			t.Errorf("no note says %q", x)
		}
	}
	if b := way.axis(plan.Connections); b.Ceiling != Top || b.Best.Level.Users != 360_000 || way.Length() > line.Length()+twoHours {
		t.Errorf("%+v, %v", b, way.Length())
	}
	if t.Failed() {
		t.Log(tell(way))
	}
}

func TestSmallStepsOfTheConnections(t *testing.T) {
	line := must(t, plan.Axes250)
	// The messages take all that they can get, and there is still time for this.
	way := script{extra: twoHours, bad: map[string]Outcome{
		"throughput_35000": slow, "connections_325000": slow, "connections_317500_ramp": slow,
	}}.play(t, line)
	want := join([]string{"connections_300000_settle", "connections_300000_again"}, small(plan.Connections, 302_500, 315_000, 2500),
		[]string{"connections_317500_ramp", "connections_315000_settle", "connections_315000_confirm", "connections_250000_back"})
	if got := way.of(plan.Connections, "connections_325000"); !slices.Equal(got, want) {
		t.Errorf("after the first failure come\n%v, want\n%v", got, want)
	}
	a, b := way.axis(plan.Connections), way.axis(plan.Combined)
	wantLevel(t, "the best load", a.Best, 315_000, 10_000)
	wantLevel(t, "the first failure", a.Coarse, 325_000, 10_000)
	if a.Step != (plan.Level{Users: 2500}) || a.Incomplete != "" || a.Best.Level.Active != 250_000 {
		t.Errorf("%+v", a)
	}
	if b.Best == nil || b.Best.Level.Users <= 250_000 || b.Best.Level.Users > 315_000 {
		t.Errorf("the last part had no time: %+v", b)
	}
	// All small steps are healthy: the load that has failed is not run again.
	way = script{extra: twoHours, bad: map[string]Outcome{"connections_325000": slow}}.play(t, line)
	if a = way.axis(plan.Connections); a.Best.Level.Users != 322_500 || a.Failed.Level.Users != 325_000 || a.Incomplete != "" {
		t.Errorf("%+v, best: %+v", a, a.Best)
	}
	if t.Failed() {
		t.Log(tell(way))
	}
}

func TestSmallStepsOfBoth(t *testing.T) {
	way := script{extra: twoHours, bad: map[string]Outcome{"combined_325000": slow, "combined_310000": slow}}.play(t, must(t, plan.Axes250))
	want := join([]string{"combined_300000_settle", "combined_300000_again"}, small(plan.Combined, 302_500, 310_000, 2500),
		[]string{"combined_307500_settle", "combined_307500_confirm"})
	if got := way.of(plan.Combined, "combined_325000"); !slices.Equal(got, want) {
		t.Errorf("after the first failure come\n%v, want\n%v", got, want)
	}
	a := way.axis(plan.Combined)
	wantLevel(t, "the best load", a.Best, 307_500, 16_500)
	wantLevel(t, "the first failure", a.Coarse, 325_000, 20_000)
	wantLevel(t, "the lowest failure", a.Failed, 310_000, 17_000)
	if a.Step.Users != 2500 || a.Step.Sends != 500 || a.Incomplete != "" {
		t.Errorf("%+v", a)
	}
	if t.Failed() {
		t.Log(tell(way))
	}
}

// If everything grows by unequal parts, one of them waits below its own limit.
func TestNoPartOfASmallStepReachesWhatHasFailed(t *testing.T) {
	way := script{extra: twoHours, bad: map[string]Outcome{"combined_300000": slow}}.play(t, must(t, plan.Axes250))
	wantLevel(t, "the best load", way.axis(plan.Combined).Best, 297_500, 14_500)
	for _, r := range way.Ran[slices.Index(way.names(), "combined_300000")+1:] {
		if r.Stage.Level.Users >= 300_000 || r.Stage.Level.Sends >= 15_000 {
			t.Errorf("%s: %+v", r.Stage.Name, r.Stage.Level)
		}
	}
}

func TestEverythingHealthyNeedsNoExtraTime(t *testing.T) {
	for _, profile := range []string{plan.Axes250, plan.AxesSmall} {
		line := must(t, profile)
		way := Model{Extra: twoHours}.Try(line)
		if !slices.Equal(way.Timeline(), line) {
			t.Errorf("%s: %d stages in %v, want the plan", profile, len(way.Ran), way.Length())
		}
		for _, a := range way.Axes {
			if a.Coarse != nil || a.Step != (plan.Level{}) || a.Incomplete != "" {
				t.Errorf("%+v", a)
			}
		}
		if profile == plan.AxesSmall {
			continue // its shortest stages have no seconds to spare
		}
		late := script{extra: twoHours, late: map[string]time.Duration{line[5].Name: 2 * time.Second}}.play(t, line)
		if len(late.Ran) != 77 || late.Length() != line.Length() {
			t.Errorf("%s, a little late: %d stages in %v", profile, len(late.Ran), late.Length())
		}
	}
}

// This is what the fleet will probably do.
func TestTheLimitIsFarBelowThePlan(t *testing.T) {
	line := must(t, plan.Axes250)
	for _, m := range []Model{
		{Sends: 1400, Users: 200_000},
		{Sends: 1400, Users: 35_000},
		{Sends: 1400 + 0.01*35_000, Users: 120_000, PerActive: 0.01},
		{Sends: 1400 + 0.02*35_000, PerUser: 0.02},
		{Sends: 800, Users: 60_000},
		{Sends: 2600, Users: 360_000},
	} {
		m.Notice, m.Extra = 130*time.Second, twoHours
		way := m.Try(line)
		if way.told("there is no time") {
			t.Errorf("%+v: there is not enough time", m)
		}
		if bad := near(line, way, m); len(bad) > 0 {
			t.Errorf("%+v: %v", m, bad)
		}
		for _, a := range way.Axes {
			if a.Phase == plan.Recovery || a.Phase == plan.Rising || a.Best == nil {
				continue
			}
			if a.Incomplete != "" || a.Held.Seconds < 900 {
				t.Errorf("%+v: %s: %+v, held: %+v", m, a.Phase, a, a.Held)
			}
			if a.Phase == plan.Combined && !atLimit(way, a, m) {
				t.Errorf("%+v: together, more than %+v is possible", m, a.Best.Level)
			}
			if a.Step.Sends > 0.06*a.Fixed.Sends && a.Phase == plan.Throughput {
				t.Errorf("%+v: small steps of %v from %v", m, a.Step.Sends, a.Fixed.Sends)
			}
		}
		if t.Failed() {
			t.Fatal(tell(way))
		}
	}
}

// atLimit reports whether the best load of the last axis cannot grow by a small
// step: the backend cannot take it, or one part has reached what was healthy alone.
func atLimit(way Way, a Axis, m Model) bool {
	l, base := a.Best.Level, way.axis(plan.Reference).Best.Level
	most := way.axis(plan.Connections).Best.Level.Users
	l.Users += max(a.Step.Users, base.Users/100)
	l.Sends += max(a.Step.Sends, base.Sends/20)
	return !m.Healthy(l) || l.Users > most || l.Users > int(1.44*float64(base.Users)) || l.Sends > way.axis(plan.Throughput).Best.Level.Sends
}

// A step of the last part would be above a load of the waves that has failed. So
// the small steps begin from the last healthy load, without a new failure.
func TestSmallStepsBelowAFailureOfTheWaves(t *testing.T) {
	line := must(t, plan.Axes250)
	for _, c := range []struct {
		name   string
		script script
		after  string
		want   []string
		failed int
	}{
		{
			name:   "the second step",
			script: script{bad: map[string]Outcome{"waves_50000_ramp": slow}},
			after:  "combined_46300", want: []string{"combined_46721_ramp"}, failed: 50_000,
		},
		{
			name:   "the first step",
			script: script{bad: map[string]Outcome{"waves_50000_ramp": slow}, early: map[string]time.Duration{"waves_50000_ramp": 24 * time.Second}},
			after:  "connections_25000_back", want: []string{"combined_25000_again", "combined_25250_ramp"}, failed: 27_000,
		},
	} {
		c.script.extra = twoHours
		way := c.script.play(t, line)
		names, a := way.names(), way.axis(plan.Combined)
		if i := slices.Index(names, c.after); i < 0 || !slices.Equal(names[i+1:i+1+len(c.want)], c.want) {
			t.Errorf("%s: %s is not followed by %v", c.name, c.after, c.want)
		}
		if a.Coarse != nil || a.Failed == nil || a.Failed.Level.Users != c.failed || a.Best.Level.Users >= c.failed || a.Best.Level.Users < c.failed-a.Step.Users || a.Incomplete != "" {
			t.Errorf("%s: %+v, best: %+v", c.name, a, a.Best)
		}
		if bad := append(rules(line, way, Room{}, twoHours, true), careful(line, way)...); len(bad) > 0 {
			t.Errorf("%s: %v", c.name, bad)
		}
		if t.Failed() {
			t.Fatal(tell(way))
		}
	}
}

func TestWhatStopsTheSmallSteps(t *testing.T) {
	line := must(t, plan.Axes250)
	for _, c := range []struct {
		name   string
		script script
		after  string
		want   []string
		note   string
		best   float64
		open   bool // the confirmation is incomplete
	}{
		{
			name:   "one bad minute from outside at a step of the plan: the small steps still come near to it",
			script: script{bad: map[string]Outcome{"throughput_35000": slow}},
			after:  "throughput_34500", want: []string{"throughput_34500_confirm", "throughput_10000_back"}, best: 34_500,
			note: "no more small steps",
		},
		{
			name:   "one bad minute while the healthy load is held once more",
			script: script{bad: map[string]Outcome{"throughput_35000": slow, "throughput_30000_again": slow}},
			after:  "throughput_30000_again", want: []string{"throughput_25000_settle", "throughput_25000_again", "throughput_25500_ramp"}, best: 29_500,
		},
		{
			name:   "one bad minute while it settles: work can still wait",
			script: script{bad: map[string]Outcome{"throughput_35000": slow, "throughput_30000_settle": slow}},
			after:  "throughput_30000_settle", want: []string{"throughput_15000_ease", "throughput_30000_ramp_2", "throughput_30000_2", "throughput_30500_ramp"}, best: 34_500,
			note: "work can still wait",
		},
		{
			name:   "the load is too much also when no work waits",
			script: script{bad: map[string]Outcome{"throughput_35000": slow, "throughput_30000_settle": slow, "throughput_30000_2": slow}},
			after:  "throughput_30000_2", want: []string{"throughput_25000_settle", "throughput_25000_again", "throughput_25500_ramp"}, best: 29_500,
		},
		{
			name:   "the work needs more time",
			script: script{bad: map[string]Outcome{"throughput_35000": slow, "throughput_30000_settle": slow, "throughput_15000_ease": slow}},
			after:  "throughput_15000_ease", want: []string{"throughput_15000_ease_2", "throughput_30000_ramp_2", "throughput_30000_2", "throughput_30500_ramp"}, best: 34_500,
		},
		{
			name:   "the work does not get less",
			script: script{bad: map[string]Outcome{"throughput_35000": slow, "throughput_30000_settle": slow, "throughput_15000_ease": slow, "throughput_15000_ease_2": slow}},
			after:  "throughput_15000_ease_2", want: []string{"throughput_10000_settle", "throughput_10000_again", "throughput_10500_ramp"}, best: 14_500,
		},
		{
			name:   "a failure of the load tool is no limit",
			script: script{bad: map[string]Outcome{"throughput_35000": busy, "throughput_35000_2": busy}},
			after:  "throughput_35000", want: []string{"throughput_30000_settle", "throughput_35000_ramp_2", "throughput_35000_2", "throughput_30000_settle_2", "throughput_30000_confirm", "throughput_10000_back"}, best: 30_000,
			note: "no small steps: load tool is no limit of the backend",
		},
		{
			name:   "a setting that is full is no limit",
			script: script{bad: map[string]Outcome{"throughput_35000": {Health: Missed, Ceiling: Setting, Why: "all connections are used"}}},
			after:  "throughput_35000", want: []string{"throughput_30000_settle", "throughput_30000_confirm", "throughput_10000_back"}, best: 30_000,
			note: "no small steps: setting is no limit of the backend",
		},
		{
			name:   "the load tool fails in a small step",
			script: script{bad: map[string]Outcome{"throughput_35000": slow, "throughput_31500_ramp": busy}},
			after:  "throughput_31500_ramp", want: []string{"throughput_31000_settle", "throughput_31000_confirm", "throughput_10000_back"}, best: 31_000,
			note: "the load tool has failed at 31,500 messages/s: this says nothing about the backend",
		},
		{
			name:   "a cap",
			script: script{bad: map[string]Outcome{"throughput_35000": slow}, room: map[string]Room{"throughput_35000": {Sends: 31_200}}},
			after:  "throughput_31000", want: []string{"throughput_31000_confirm", "throughput_10000_back"}, best: 31_000,
			note: "the workers can write no more than 31,200 messages/s",
		},
		{
			name:   "old numbers",
			script: script{bad: map[string]Outcome{"throughput_35000": slow}, room: map[string]Room{"throughput_31000": stale, "throughput_31000_wait": {}}},
			after:  "throughput_31000", want: []string{"throughput_31000_wait", "throughput_31000_again", "throughput_31500_ramp"}, best: 34_500,
			note: "the numbers are old",
		},
		{
			name:   "the long hold fails",
			script: script{bad: map[string]Outcome{"throughput_35000": slow, "throughput_32000": slow, "throughput_31500_confirm": slow}},
			after:  "throughput_31500_confirm", want: []string{"throughput_31000_settle", "throughput_10000_back"}, best: 31_000, open: true,
			note: "confirmation incomplete: 31,000 messages/s",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.script.extra = twoHours
			way := c.script.play(t, line)
			names := way.names()
			got := names[slices.Index(names, c.after)+1:]
			if got = got[:min(len(c.want), len(got))]; !slices.Equal(got, c.want) {
				t.Errorf("after %s come %v, want %v", c.after, got, c.want)
			}
			a := way.axis(plan.Throughput)
			if a.Best.Level.Sends != c.best || (a.Incomplete != "") != c.open {
				t.Errorf("%+v, best: %+v", a, a.Best)
			}
			if !way.told(c.note) {
				t.Errorf("no note says %q", c.note)
			}
			if b := way.axis(plan.Connections); b.Best == nil || b.Best.Level.Users != 360_000 {
				t.Errorf("the next part: %+v", b)
			}
			if t.Failed() {
				t.Log(tell(way))
			}
		})
	}
}

// With little extra time, the small steps end early, but the best load is still
// held for long enough.
func TestTheTimeRunsOut(t *testing.T) {
	line := must(t, plan.Axes250)
	for _, c := range []struct {
		phase plan.Phase
		bad   string
		extra time.Duration
		open  bool
	}{
		{plan.Throughput, "throughput_35000", 0, false},
		{plan.Throughput, "throughput_35000", 40 * time.Minute, false},
		{plan.Throughput, "throughput_60000", 0, true},
		{plan.Throughput, "throughput_60000", time.Hour, false},
		{plan.Connections, "connections_325000", 0, false},
		{plan.Connections, "connections_350000", 0, true},
		{plan.Connections, "connections_325000", 30 * time.Minute, false},
		{plan.Combined, "combined_325000", 0, true},
		{plan.Combined, "combined_325000", 30 * time.Minute, false},
		{plan.Combined, "combined_360000", 0, true},
		{plan.Combined, "combined_360000", time.Hour, false},
	} {
		t.Run(fmt.Sprintf("%s with %v", c.bad, c.extra), func(t *testing.T) {
			way := script{extra: c.extra, bad: map[string]Outcome{c.bad: slow}}.play(t, line)
			a := way.axis(c.phase)
			if (a.Incomplete != "") != c.open || c.open && !way.told("confirmation incomplete") {
				t.Errorf("incomplete: %q, best: %+v", a.Incomplete, a.Best)
			}
			if !way.told("there is no time") && !way.told("there is only time for the way back") {
				t.Error("no note says that there is no time")
			}
			if way.Length() > line.Length()+c.extra {
				t.Errorf("it takes %v", way.Length())
			}
			if t.Failed() {
				t.Log(tell(way))
			}
		})
	}
}

// Each part keeps the time of its own rows, whatever the one before it needs.
func TestThePartsShareTheExtraTime(t *testing.T) {
	line := must(t, plan.Axes250)
	way := script{extra: twoHours, bad: map[string]Outcome{"throughput_55000": slow, "connections_360000": slow}}.play(t, line)
	table := newTable(line)
	for _, r := range way.Ran {
		if r.Stage.Phase == plan.Throughput && r.To > table.end(plan.Throughput)+time.Hour {
			t.Errorf("%s ends after %v: more than half of the extra time", r.Stage.Name, r.To)
		}
		if r.Stage.Phase == plan.Connections && r.To > table.end(plan.Connections)+twoHours {
			t.Errorf("%s ends after %v", r.Stage.Name, r.To)
		}
	}
	if a := way.axis(plan.Combined); a.Best == nil || a.Best.Level.Users <= 250_000 {
		t.Errorf("%+v", a)
	}
}

// The same questions give the same answers: this is how a run is taken up again.
func again(line plan.Timeline, extra time.Duration, asked []question) error {
	s := New(line, extra)
	for i, q := range asked {
		if got := s.Next(q.now, q.news, q.room); !reflect.DeepEqual(got, q.step) {
			return fmt.Errorf("question %d: %+v, and before it was %+v", i, got, q.step)
		}
	}
	return nil
}

type question struct {
	now  time.Duration
	news []Outcome
	room Room
	step Step
}
