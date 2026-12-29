package gate

import (
	"math"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

func TestBurst(t *testing.T) {
	window := func(i int, firstTry int64) stats.Window {
		return stats.Window{Index: i, Counts: map[string]int64{"due": 1000, "sent": 1000, "first_try": firstTry, "confirmed": 900, "copies": 4000}}
	}
	const begin, end = 3 * time.Minute, 4 * time.Minute
	var burst, after []stats.Window
	for i := 18; i < 24; i++ {
		burst = append(burst, window(i, 500))
	}
	for i := 24; i < 48; i++ { // bad for 40 seconds
		firstTry := int64(1000)
		if i < 28 {
			firstTry = 900
		}
		after = append(after, window(i, firstTry))
	}
	// Ten or twenty pieces of work are usual. After the burst it gets less, is
	// there for a moment, and then really.
	var waiting []Waiting
	for at := time.Duration(0); at < 8*time.Minute; at += 5 * time.Second {
		n := 10.0
		switch {
		case at < 30*time.Second:
			n = 9999 // long before the burst
		case at < begin:
			n += 10 * float64(at/(5*time.Second)%2)
		case at < end+time.Minute && at != end+30*time.Second:
			n = 500
		}
		waiting = append(waiting, Waiting{at, n})
	}
	b := NewBurst(burst, after, waiting, 7200, begin, end, Goals)
	if b.Planned != 120 || b.Offered != 100 || b.Confirmed != 90 || b.Delivered != 400 {
		t.Errorf("%+v", b)
	}
	if b.Drained != 60 || b.Steady != 160 || b.Recovered != 160 {
		t.Errorf("%+v", b)
	}
	never := NewBurst(burst, after[:15], waiting[:50], 7200, begin, end, Goals)
	if !math.IsNaN(float64(never.Drained)) || !math.IsNaN(float64(never.Steady)) || !math.IsNaN(float64(never.Recovered)) {
		t.Errorf("%+v", never)
	}
	if b := NewBurst(burst, after, nil, 7200, begin, end, Goals); !math.IsNaN(float64(b.Drained)) || !math.IsNaN(float64(b.Recovered)) || b.Steady != 160 {
		t.Errorf("nobody knows what waited: %+v", b)
	}
}

func TestTheDoubleTick(t *testing.T) {
	w, want := healthy()
	w[0].Times["two_ticks"] = values(200, 3*time.Second, 0, 0)
	if failed := Failed(Judge(w, want, Goals)); len(failed) != 0 {
		t.Errorf("a goal for all runs: %v", failed)
	}
	l := Goals
	l.TwoTicks = TwoTicks
	if failed := Failed(Judge(w, want, l)); len(failed) != 1 || failed[0].Name != "double tick p99" {
		t.Errorf("%v", failed)
	}
}

func TestAMissingMessageIsNotWrongData(t *testing.T) {
	w, _ := healthy()
	w[0].Counts["gaps"] = 1
	if Breach(w) == "" || Wrong(w) != "" {
		t.Errorf("%q, %q", Breach(w), Wrong(w))
	}
	w[1].Counts["logged_out"] = 1
	if Wrong(w) == "" {
		t.Error("a user was logged out")
	}
}
