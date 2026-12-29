package plan

import (
	"math"
	"testing"
	"time"
)

func must(t *testing.T, name string, o Options) Timeline {
	t.Helper()
	line, err := New(name, o)
	if err != nil {
		t.Fatal(err)
	}
	return line
}

func TestTotals(t *testing.T) {
	const pilotStart = 107_484 // the first 35 minutes
	for _, c := range []struct {
		name    string
		profile string
		options Options
		minutes float64
		sends   float64
	}{
		{"pair", Pair, Options{}, 4, 48},
		{"core", Core, Options{}, 145, 18_263_514},
		{"with drills", Core, Options{Skew: true, Reconnect: true}, 165, 19_463_514},
		{"climb", Climb, Options{}, 180, 23_783_514},
		{"with extra peak", Climb, Options{Stretch: true}, 200, 30_203_514},
		{"pilot", Pilot, Options{}, 55, pilotStart + 60*(600+1500+2500+4000) + 240*(1000+2000+3000+5000)},
	} {
		t.Run(c.name, func(t *testing.T) {
			line := must(t, c.profile, c.options)
			if got := line.Length().Minutes(); got != c.minutes {
				t.Errorf("%v minutes, want %v", got, c.minutes)
			}
			if got := line.Messages(); math.Abs(got-c.sends) > 0.5 {
				t.Errorf("%.1f messages, want %.0f", got, c.sends)
			}
		})
	}
}

// The machines of this profile have room for 360,000 connections and 1,500 calls.
func TestTheSearchForTheLimitStaysWithinItsMachines(t *testing.T) {
	for seed := range 50 {
		line := must(t, Break250, Options{Seed: seed})
		var users int
		var sends float64
		waves := map[int]bool{}
		for _, s := range line {
			if s.Level.Users > 350_000 || s.Level.PairCalls > 1500 {
				t.Fatalf("seed %d, %s: %+v", seed, s.Name, s.Level)
			}
			if s.Descent {
				break
			}
			if s.Wave > 0 {
				waves[s.Wave] = true
				continue
			}
			if s.Curve != Exponential || users >= 1000 && float64(s.Level.Users) > 2.5*float64(users) {
				t.Errorf("%s does not go on with the exponential growth", s.Name)
			}
			if s.Level.Users < users || s.Level.Sends < sends {
				t.Errorf("%s has less load than the stage before", s.Name)
			}
			users, sends = s.Level.Users, s.Level.Sends
		}
		if users != 350_000 || sends != 30_000 {
			t.Errorf("before the waves: %d users and %.0f messages a second", users, sends)
		}
		if len(waves) < 10 {
			t.Errorf("seed %d has %d waves", seed, len(waves))
		}
		if line.Length() > 2*time.Hour+40*time.Minute {
			t.Errorf("seed %d takes %v", seed, line.Length())
		}
	}
}

func TestImportantStages(t *testing.T) {
	line := must(t, Climb, Options{Stretch: true})
	want := map[string]float64{"burst": 600_000, "extra_burst": 450_000}
	var at time.Duration
	before := line[0].Level
	for _, s := range line {
		if n, ok := want[s.Name]; ok {
			if got := s.Sent(before, s.Length()); got != n {
				t.Errorf("%s: %v messages, want %v", s.Name, got, n)
			}
			if !s.Chained {
				t.Errorf("%s could last longer than planned", s.Name)
			}
		}
		if s.Name == "peak" {
			if got := s.Sent(before, s.Length()) - s.Sent(before, s.Ramp); got != 9_000_000 {
				t.Errorf("the peak has %v messages", got)
			}
			if at+s.Ramp != 88*time.Minute || at+s.Length() != 118*time.Minute {
				t.Errorf("the peak is at %v", at)
			}
		}
		at += s.Length()
		before = s.Level
	}
}

func TestWhenIsTheOppositeOfSent(t *testing.T) {
	line := must(t, Core, Options{Skew: true})
	before := line[0].Level
	for _, s := range line {
		total := s.Sent(before, s.Length())
		for _, f := range []float64{0, 0.001, 0.1, 0.5, 0.9, 0.9999} {
			at, ok := s.When(before, f*total)
			if !ok {
				t.Fatalf("%s: message %v has no time", s.Name, f*total)
			}
			if back := s.Sent(before, at); math.Abs(back-f*total) > 0.01 {
				t.Errorf("%s: message %v is at %v, but %v are sent by then", s.Name, f*total, at, back)
			}
		}
		if _, ok := s.When(before, total); ok {
			t.Errorf("%s: a message after the end", s.Name)
		}
		before = s.Level
	}
}

func TestLevelsBetween(t *testing.T) {
	s := Stage{Ramp: time.Minute, Hold: time.Minute, Level: Level{Users: 100, Senders: 20, Sends: 2, PairCalls: 2}}
	before := Level{Users: 50, Senders: 10, Sends: 1, PairCalls: 2}
	for after, want := range map[time.Duration]Level{
		-time.Second:     before,
		0:                before,
		30 * time.Second: {Users: 75, Senders: 15, Sends: 1.5, PairCalls: 2},
		time.Minute:      s.Level,
		time.Hour:        s.Level,
	} {
		if got := s.At(before, after); got != want {
			t.Errorf("after %v: %+v, want %+v", after, got, want)
		}
	}
	s.Ramp = 0
	if s.At(before, 0) != s.Level {
		t.Error("a stage without a ramp does not start at once")
	}
}

func TestDescentNeverRaisesTheLoad(t *testing.T) {
	for _, o := range []Options{{}, {Stretch: true, Skew: true, Reconnect: true, Pause: true}} {
		line := must(t, Climb, o)
		for i, s := range line {
			if j := line.DescentFrom(i); j < len(line) {
				if line[j].Level.Users > s.Level.Users || line[j].Level.Sends > s.Level.Sends {
					t.Errorf("after %s the run goes up to %s", s.Name, line[j].Name)
				}
				if line[j].Drill != NoDrill {
					t.Errorf("after the failed stage %s comes the drill %s", s.Name, line[j].Name)
				}
			}
		}
	}
}

func TestBadPlans(t *testing.T) {
	good := Stage{Name: "x", Hold: time.Minute, Level: Level{Users: 10, Senders: 5, Sends: 1}}
	for name, change := range map[string]func(*Stage){
		"no length":         func(s *Stage) { s.Hold = 0 },
		"too many senders":  func(s *Stage) { s.Level.Senders = 11 },
		"too many callers":  func(s *Stage) { s.Level.PairCalls = 6 },
		"over the limit":    func(s *Stage) { s.Level.Sends = 6 },
		"nothing for pair":  func(s *Stage) { s.Level.Sends = 0.1 },
		"chained first one": func(s *Stage) { s.Chained = true },
	} {
		s := good
		change(&s)
		if (Timeline{s}).Check() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := (Timeline{good}).Check(); err != nil {
		t.Error(err)
	}
	if _, err := New(Core, Options{Stretch: true}); err == nil {
		t.Error("the extra peak without the climb was accepted")
	}
	if _, err := New(Pilot, Options{Skew: true}); err == nil {
		t.Error("the pilot with a climb was accepted")
	}
}

func TestNamed(t *testing.T) {
	for name, want := range map[string]bool{
		"throughput_600_recover": true, "throughput_600_recover_2": true, "waves_2500_recover_13": true, "_recover": true,
		"throughput_600": false, "throughput_600_2": false, "throughput_600_recovery": false, "recover_ramp_2": false, "": false,
	} {
		if got := Named(name, "_recover"); got != want {
			t.Errorf("%q: %v", name, got)
		}
	}
}
