package plan

import (
	"slices"
	"testing"
	"time"
)

// The waves of plan v7, part 5.2: users, messages a second, and the shortest and
// longest ramp and hold in seconds.
var wavesOfV7 = []struct {
	users                  int
	sends                  float64
	rampFrom, rampTo, hold int
}{
	{2, Probe, 0, 0, 120}, // the plan says about 1/s; the first two users of this tool write 0.2/s
	{100, 10, 1, 120, 120},
	{1_000, 50, 1, 120, 180},
	{10_000, 400, 90, 90, 180},
	{25_000, 1_000, 120, 120, 240},
	{50_000, 2_000, 180, 180, 240},
	{50_000, 4_000, 0, 0, -1},
	{50_000, 1_000, 0, 0, 180},
	{100_000, 4_000, 180, 240, 300},
	{100_000, 6_000, 0, 0, -1},
	{100_000, 2_500, 0, 0, 180},
	{150_000, 4_000, 180, 240, 300},
	{200_000, 5_000, 240, 360, 1200},
}

func TestFixedHasTheWavesOfThePlan(t *testing.T) {
	line := must(t, Fixed200, Options{})
	i := 0
	for n, w := range wavesOfV7 {
		ramp := time.Duration(0)
		if w.rampTo > 0 {
			ramp = line[i].Ramp
			if line[i].Level.Users != w.users || line[i].Level.Sends != w.sends {
				t.Fatalf("A%d: the ramp goes to %+v", n, line[i].Level)
			}
			i++
		}
		s := line[i]
		i++
		if s.Level.Users != w.users || s.Level.Sends != w.sends || ramp < time.Duration(w.rampFrom)*time.Second || ramp > time.Duration(w.rampTo)*time.Second {
			t.Errorf("A%d: %v and then %+v", n, ramp, s)
		}
		if burst := w.hold < 0; burst != (s.Check == CheckNone) || burst && (s.Hold < 20*time.Second || s.Hold > time.Minute) || !burst && s.Hold != time.Duration(w.hold)*time.Second {
			t.Errorf("A%d is held for %v", n, s.Hold)
		}
	}
	if line[i-1].Phase != Reference || line[i].Phase != Throughput {
		t.Errorf("the waves end with %s, and then comes %s", line[i-1].Name, line[i].Name)
	}
}

func TestFixedChangesOnlyTheMessagesAfterTheWaves(t *testing.T) {
	line := must(t, Fixed200, Options{Faults: true})
	var coarse []float64
	names := map[string]bool{}
	for i, s := range line {
		l := s.Level
		if s.Row != i+1 || names[s.Name] || s.Purpose == "" {
			t.Errorf("stage %d: %+v", i, s)
		}
		names[s.Name] = true
		if l.Users > FixedUsers || l.Active != 0 {
			t.Errorf("%s has %d users", s.Name, l.Users)
		}
		if s.Phase == Rising || s.Phase == Recovery {
			continue
		}
		if l.Users != FixedUsers || l.PairCalls != 1000 || l.GroupRooms != 0 {
			t.Errorf("%s changes more than the messages: %+v", s.Name, l)
		}
		if s.Phase == Throughput && s.Hold > 0 {
			coarse = append(coarse, l.Sends)
			if s.Hold < 4*time.Minute || line[i-1].Ramp != time.Minute || line[i-1].Level != l {
				t.Errorf("%s: %v after a ramp of %v", s.Name, s.Hold, line[i-1].Ramp)
			}
		}
	}
	want := []float64{7500, 10_000, 12_500, 15_000, 17_500, 20_000, 22_500, 25_000, 27_500, 30_000, 35_000, 40_000, 45_000, 50_000}
	if !slices.Equal(coarse, want) {
		t.Errorf("the steps are %v", coarse)
	}
	if n := len(must(t, Fixed200, Options{})); n != len(line)-2-2*len(faults) {
		t.Errorf("%d stages without the faults, %d with them", n, len(line))
	}
	if line.Fixed() == must(t, Axes250, Options{}).Fixed() {
		t.Error("the two searches cannot be told apart")
	}
}

func TestFixedSteps(t *testing.T) {
	for name, want := range map[string]struct{ first, second, last, fine float64 }{
		Fixed200: {5_000, 7_500, 50_000, 500}, FixedSmall: {5, 7.5, 50, 0.5},
		BK300: {2_000, 4_000, 10_100, 500}, BKSmall: {2, 4, 10.1, 0.5},
	} {
		rates, fine := StepsOf(must(t, name, Options{}))
		if rates[0] != want.first || rates[1] != want.second || rates[len(rates)-1] != want.last || fine != want.fine {
			t.Errorf("%s: %v, and %v near the limit", name, rates, fine)
		}
	}
	for rate, want := range map[float64]float64{10_000: 6500, 12_000: 7500, 50_000: 32_500, 500: 500, 300: 300} {
		if got := HeadroomOf(rate, 500); got != want {
			t.Errorf("65%% of %v is %v, want %v", rate, got, want)
		}
	}
}

func TestFixedSmallIsTheSameForALaptop(t *testing.T) {
	big, small := must(t, Fixed200, Options{Faults: true}), must(t, FixedSmall, Options{Faults: true})
	if len(big) != len(small) {
		t.Fatalf("%d stages, want %d", len(small), len(big))
	}
	for i, s := range small {
		b := big[i]
		if s.Phase != b.Phase || s.Check != b.Check || s.Chained != b.Chained || s.Descent != b.Descent || s.Fault != b.Fault || s.Drill != b.Drill || s.Level.Users != max(b.Level.Users/1000, 2) {
			t.Errorf("%s is not like %s", s.Name, b.Name)
		}
	}
	for _, name := range []string{Fixed200, FixedSmall} {
		if _, err := New(name, Options{Break: true}); err == nil {
			t.Errorf("%s with waves was accepted", name)
		}
	}
	if _, err := New(Axes250, Options{Faults: true}); err == nil {
		t.Error("axes250 has no faults")
	}
}

// The brief of 1 January 2027, section 6: connections first, then 2,000, 4,000, 6,000,
// 8,000, 9,000 and 9,500 messages a second, and the rate of the goal for an hour.
func TestThePlanForTheGoal(t *testing.T) {
	line := must(t, BK300, Options{})
	var crowd []int
	var held []float64
	most := 0
	for _, s := range line {
		l := s.Level
		if l.Users < most && s.Phase != Recovery || s.Check != CheckHold || s.Chained || s.Fault != "" || s.Drill != NoDrill || s.Purpose == "" {
			t.Errorf("%+v", s)
		}
		most = max(most, l.Users)
		if s.Phase == Rising {
			if s.Hold > 0 {
				crowd = append(crowd, l.Users)
			}
			if l.Sends > 2_000 {
				t.Errorf("%s writes %v/s while people still come", s.Name, l.Sends)
			}
		}
		if s.Phase == Reference || s.Phase == Throughput || s.Phase == Confirmed {
			if l.Users != GoalCrowd || l.PairCalls != GoalCrowd/usersPerCall {
				t.Errorf("%s has another crowd: %+v", s.Name, l)
			}
			if s.Hold > 0 {
				held = append(held, l.Sends)
			}
			if full := (s.Hold - 10*time.Second).Truncate(time.Minute); s.Hold > 0 && full < 3*time.Minute || s.Phase == Confirmed && full < time.Hour {
				t.Errorf("%s has only %v of full minutes", s.Name, full)
			}
		}
	}
	if want := []int{2, 1_000, 10_000, 50_000, 100_000, 150_000}; !slices.Equal(crowd, want) {
		t.Errorf("the connections grow over %v", crowd)
	}
	if want := []float64{2_000, 4_000, 6_000, 8_000, 9_000, 9_500, 10_100, 10_100}; !slices.Equal(held, want) {
		t.Errorf("the rates are %v", held)
	}
	if GoalCrowd < GoalUsers+500 || line.Peak().Sends != QualifyingRate || !line.Fixed() || QualifyingRate*3600 < 36e6 {
		t.Errorf("peak %+v", line.Peak())
	}
	if length := line.Length(); length < 2*time.Hour || length > 3*time.Hour {
		t.Errorf("it takes %v", length)
	}
	if !slices.Equal(line, must(t, BK200, Options{})) {
		t.Error("200 vCPUs have another plan")
	}
	small := must(t, BKSmall, Options{})
	if len(small) != len(line) || small.Peak().Users != 201 || small.Peak().Sends != 10.1 || small.Length() > 40*time.Minute {
		t.Errorf("the laptop: %d stages, %+v, %v", len(small), small.Peak(), small.Length())
	}
	for i := range small {
		if small[i].Phase != line[i].Phase || small[i].Hold > 0 != (line[i].Hold > 0) {
			t.Errorf("%s is not like %s", small[i].Name, line[i].Name)
		}
	}
	for _, name := range []string{BK300, BK200, BKSmall} {
		for _, o := range []Options{{Faults: true}, {Break: true}, {Skew: true}} {
			if _, err := New(name, o); err == nil {
				t.Errorf("%s with %+v was accepted", name, o)
			}
		}
		if part, ok := ForGoal(name); !ok || (part == 1) != Agreed(name) {
			t.Errorf("%s is %v of the goal", name, part)
		}
	}
	if _, ok := ForGoal(Fixed200); ok {
		t.Error("another plan is for the goal")
	}
}
