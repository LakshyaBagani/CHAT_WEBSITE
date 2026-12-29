package plan

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestExponentialRamp(t *testing.T) {
	s := Stage{Ramp: time.Minute, Hold: time.Minute, Curve: Exponential, Level: Level{Users: 1600, Senders: 100, Sends: 160, PairCalls: 4}}
	before := Level{Users: 100, Senders: 100, Sends: 10}
	if l := s.At(before, 30*time.Second); l.Users != 400 || math.Abs(l.Sends-40) > 1e-9 || l.PairCalls != 2 {
		t.Errorf("in the middle: %+v", l) // calls start from 0, where only a line exists
	}
	// The sum in small steps must be the same as the formula.
	var sum float64
	const step = time.Millisecond
	for at := time.Duration(0); at < s.Length(); at += step {
		sum += s.At(before, at+step/2).Sends * step.Seconds()
	}
	if got := s.Sent(before, s.Length()); math.Abs(got-sum) > 0.1 {
		t.Errorf("%.2f messages, counted %.2f", got, sum)
	}
	for _, n := range []float64{0, 1, 500, 3000, 9000} {
		at, ok := s.When(before, n)
		if !ok || math.Abs(s.Sent(before, at)-n) > 0.001 {
			t.Errorf("message %v is at %v", n, at)
		}
	}
}

func TestWaves(t *testing.T) {
	from, ceiling := Level{Users: 10000, Sends: 1000, PairCalls: 50}, Level{Users: 60000, Sends: 30000, PairCalls: 500}
	kinds := map[string]bool{}
	for seed := range 50 {
		w := Waves(seed, from, ceiling, 0, time.Hour)
		if err := (append(Timeline{{Name: "x", Hold: time.Second, Level: Level{Users: 10, Senders: 5, Sends: 1}}}, w...)).Check(); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if !reflect.DeepEqual(w, Waves(seed, from, ceiling, 0, time.Hour)) {
			t.Fatalf("seed %d gives different waves", seed)
		}
		if w.Length() > time.Hour {
			t.Errorf("seed %d takes %v", seed, w.Length())
		}
		var highest float64
		ups, downs := 0, 0
		before := from
		for i, s := range w {
			if first := i == 0 || w[i-1].Wave != s.Wave; first == s.Chained {
				t.Fatalf("seed %d, %s: only the first part of a wave waits for a check", seed, s.Name)
			}
			if strings.HasSuffix(s.Name, "_calm") && i+1 < len(w) && w[i+1].Wave != s.Wave+1 || i+1 == len(w) && !strings.HasSuffix(s.Name, "_calm") {
				t.Fatalf("seed %d: the wave of %s does not end with a calm", seed, s.Name)
			}
			switch {
			case s.Level.Sends > before.Sends:
				ups++
			case s.Level.Sends < before.Sends:
				downs++
			}
			before = s.Level
			highest = max(highest, s.Level.Sends)
			kinds[strings.TrimRight(s.Name[strings.LastIndex(s.Name, "_")+1:], "0123456789")] = true
		}
		if ups < 3 || downs < 3 || highest < 5*from.Sends {
			t.Errorf("seed %d: %d ups, %d downs, up to %.0f messages a second", seed, ups, downs, highest)
		}
	}
	for _, k := range []string{"jump", "surge", "flicker", "gap", "calm"} {
		if !kinds[k] {
			t.Errorf("there is never a %s", k)
		}
	}
}

// At the top, the waves go on until the shortest time is over.
func TestWavesStayAtTheTop(t *testing.T) {
	from, ceiling := Level{Users: 350000, Sends: 30000, PairCalls: 1500}, Level{Users: 350000, Sends: 100000, PairCalls: 1500}
	for seed := range 50 {
		w := Waves(seed, from, ceiling, 25*time.Minute, 30*time.Minute)
		if l := w.Length(); l < 24*time.Minute || l > 30*time.Minute {
			t.Errorf("seed %d takes %v", seed, l)
		}
		if sends := w.Peak().Sends; sends < 2*from.Sends {
			t.Errorf("seed %d goes only up to %.0f messages a second", seed, sends)
		}
	}
}

func TestBreakIsPartOfTheProfiles(t *testing.T) {
	for _, name := range []string{Small, Pilot, Core, Climb, Break250} {
		with := must(t, name, Options{Break: true, Seed: 3})
		waves := 0
		for i, s := range with {
			if s.Wave > 0 {
				waves = s.Wave
				if j := with.DescentFrom(i); j < len(with) && with[j].Wave > 0 {
					t.Errorf("%s: after a broken wave the run goes on with %s", name, with[j].Name)
				}
			}
		}
		if waves < 3 {
			t.Errorf("%s has %d waves", name, waves)
		}
	}
}
