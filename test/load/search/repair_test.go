package search

import (
	"slices"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

func TestARepairInEachPart(t *testing.T) {
	line := must(t, plan.Axes250)
	calm := Model{}.Try(line)
	for _, name := range []string{
		"pair", "waves_10000_ramp", "waves_50000", "waves_50000_burst", "waves_50000_valley", "waves_200000", "reference_250000_ramp", "reference_250000",
		"throughput_25000_burst", "throughput_30000_ramp", "throughput_30000", "throughput_10000_back", "throughput_10000_gate",
		"connections_300000_ramp", "connections_300000", "connections_360000_confirm", "connections_250000_back", "combined_325000", "combined_360000",
	} {
		t.Run(name, func(t *testing.T) {
			r := calm.Ran[slices.Index(calm.names(), name)]
			m := Model{Extra: twoHours, Repairs: []Repair{{At: r.From + 5*time.Second, For: 5 * time.Minute}}}
			way := m.Try(line)
			names := way.names()
			i := slices.Index(names, name)
			hold := way.Ran[i+1].Stage
			if hold.Purpose != "something is being repaired: a program has ended and is started again" || hold.Level.Users > r.Stage.Level.Users || hold.Level.Sends > r.Stage.Level.Sends+tiny {
				t.Errorf("after the failure comes %+v", hold)
			}
			if !slices.Contains(names, name+"_2") {
				t.Errorf("%s did not run again", name)
			}
			for _, a := range way.Axes {
				if a.Ceiling != Top || a.Failed != nil || a.Coarse != nil || len(a.Skipped) > 0 {
					t.Errorf("%+v", a)
				}
			}
			if lost := way.Length() - line.Length(); lost < 0 || lost > 15*time.Minute {
				t.Errorf("it takes %v longer than the plan", lost)
			}
			if end := way.Ran[len(way.Ran)-1].Stage; end.Row != lastPair {
				t.Errorf("the end is %s", end.Name)
			}
			if t.Failed() {
				t.Log(tell(way))
			}
		})
	}
}

// The search asks for more than a broken stage: the load below it, and then the
// ramp and the hold again.
func TestARepairDuringASmallStep(t *testing.T) {
	line := must(t, plan.Axes250)
	m := Model{Sends: 33_000, Extra: twoHours, Notice: 130 * time.Second}
	way := m.Try(line)
	i := slices.Index(way.names(), "throughput_31500")
	if i < 0 {
		t.Fatal(tell(way))
	}
	m.Repairs = []Repair{{At: way.Ran[i].From + time.Minute, For: 5 * time.Minute}}
	way = m.Try(line)
	want := []string{
		"throughput_31500", "throughput_31000_repair", "throughput_31000_repair_2", "throughput_31000_repair_3",
		"throughput_31500_ramp_2", "throughput_31500_2", "throughput_32000_ramp",
	}
	if got := way.names()[i:]; !slices.Equal(got[:len(want)], want) {
		t.Errorf("got %v, want %v", got[:len(want)], want)
	}
	if a := way.axis(plan.Throughput); a.Best.Level.Sends != 33_000 || a.Failed.Level.Sends != 33_500 || a.Incomplete != "" {
		t.Errorf("%+v, best: %+v", a, a.Best)
	}
	if t.Failed() {
		t.Log(tell(way))
	}
}

func TestARepairAfterAFailure(t *testing.T) {
	line := must(t, plan.Axes250)
	for _, name := range []string{"throughput_30000_settle", "throughput_30000_again", "throughput_33000_settle", "throughput_33000_confirm"} {
		m := Model{Sends: 33_000, Extra: twoHours}
		way := m.Try(line)
		i := slices.Index(way.names(), name)
		if i < 0 {
			t.Fatalf("%s did not run\n%s", name, tell(way))
		}
		m.Repairs = []Repair{{At: way.Ran[i].From + time.Minute, For: 4 * time.Minute}}
		way = m.Try(line)
		if !slices.Contains(way.names(), name+"_2") {
			t.Errorf("%s did not run again\n%s", name, tell(way))
		}
		if a := way.axis(plan.Throughput); a.Best.Level.Sends != 33_000 || a.Failed.Level.Sends != 33_500 || a.Coarse.Level.Sends != 35_000 || a.Incomplete != "" {
			t.Errorf("%s: %+v, best: %+v\n%s", name, a, a.Best, tell(way))
		}
	}
}

func TestARepairThatTakesTooLong(t *testing.T) {
	line := must(t, plan.Axes250)
	calm := Model{}.Try(line)
	for _, name := range []string{"pair", "waves_100000", "reference_250000", "throughput_30000", "connections_300000", "combined_300000"} {
		at := calm.Ran[slices.Index(calm.names(), name)].From + 10*time.Second
		way := Model{Extra: twoHours, Repairs: []Repair{{At: at, For: 20 * time.Minute}}}.Try(line)
		var held time.Duration
		growth := false
		for _, r := range way.Ran {
			if r.Stage.Purpose == "something is being repaired: a program has ended and is started again" {
				held += r.To - r.From
			} else if held > 0 && r.Stage.Phase != plan.Recovery {
				growth = true
			}
		}
		if held != repairMost || growth || way.Ran[len(way.Ran)-1].Stage.Row != lastPair || !way.told("it is still not repaired") {
			t.Errorf("%s: %v of waiting\n%s", name, held, tell(way))
		}
		if a := way.axis(plan.Combined); a.Ceiling != Down {
			t.Errorf("%s: %+v", name, a)
		}
	}
}

// Without extra time a repair costs growth, but never the way back.
func TestARepairWithoutExtraTime(t *testing.T) {
	line := must(t, plan.Axes250)
	calm := Model{}.Try(line)
	for _, name := range []string{"waves_200000", "throughput_50000", "connections_350000", "combined_350000"} {
		at := calm.Ran[slices.Index(calm.names(), name)].From + 10*time.Second
		way := Model{Repairs: []Repair{{At: at, For: 7 * time.Minute}}}.Try(line)
		if way.Length() > line.Length() || way.Ran[len(way.Ran)-1].Stage.Row != lastPair {
			t.Errorf("%s: %v\n%s", name, way.Length(), tell(way))
		}
	}
}

// What is learned about earlier stages during a repair is part of the same trouble.
func TestAnOutcomeThatIsCorrectedDuringARepair(t *testing.T) {
	s := New(must(t, plan.Axes250), twoHours)
	first := s.Next(0, nil, Room{}).Stages[0]
	one := Outcome{Stage: first, Level: first.Level, Health: Healthy, To: first.Length()}
	second := s.Next(one.To, []Outcome{one}, Room{}).Stages[0]
	one.Health, one.Ceiling, one.Why = Missed, Down, "a program has ended"
	two := Outcome{Index: 1, Stage: second, Level: second.Level, Health: Missed, Ceiling: Down, Why: "the same", From: one.To, To: one.To + 30*time.Second}
	step := s.Next(two.To, []Outcome{one, two}, Room{Hold: "a restart"})
	if len(step.Stages) != 1 || step.Stages[0].Level != first.Level || step.Stages[0].Phase != plan.Rising {
		t.Fatalf("%+v", step)
	}
	hold := Outcome{Index: 2, Stage: step.Stages[0], Level: first.Level, Health: Missed, Ceiling: Down, Why: "still down", From: two.To, To: two.To + step.Stages[0].Length()}
	if next := s.Next(hold.To, []Outcome{hold}, Room{}); len(next.Stages) != 1 || next.Stages[0].Row != second.Row {
		t.Errorf("%+v", next)
	}
	// Wrong data is not a matter of repairs.
	one.Health = Critical
	if next := s.Next(hold.To+time.Minute, []Outcome{one}, Room{Hold: "a restart"}); len(next.Stages) != 0 {
		t.Errorf("%+v", next)
	}
}
