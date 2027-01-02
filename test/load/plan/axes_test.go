package plan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// agreed reads the table that the owner of the run has agreed to.
func agreed(t *testing.T) (list [][]string) {
	t.Helper()
	text, err := os.ReadFile("testdata/axes250.md")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(text)) {
		cells := strings.Split(strings.Trim(strings.TrimSpace(line), "|"), "|")
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		if _, err := strconv.Atoi(cells[0]); err == nil && len(cells) == 10 {
			list = append(list, cells)
		}
	}
	return list
}

func TestAxes250IsTheAgreedTable(t *testing.T) {
	phases := map[string]Phase{"Checkpoint": Reference, "Throughput": Throughput, "Connections": Connections, "Combined": Combined, "Recovery": Recovery}
	table, line := agreed(t), must(t, Axes250, Options{})
	if len(table) != 77 || len(line) != 77 {
		t.Fatalf("%d rows and %d stages, want 77", len(table), len(line))
	}
	number := func(s string) float64 {
		n, err := strconv.ParseFloat(s, 64)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	var at time.Duration
	names := map[string]bool{}
	for i, s := range line {
		c := table[i]
		at += s.Length()
		phase, ok := phases[c[1]]
		if !ok && strings.HasPrefix(c[1], "Wave ") {
			phase = Rising
		}
		pairs := number(c[7])
		if i == 1 || i == 2 {
			pairs = 0 // the calls of the first two users are not in the plan
		}
		got := []float64{float64(s.Row), at.Seconds(), s.Length().Seconds(), float64(s.Level.Users), s.Level.Sends, float64(s.Level.PairCalls), float64(s.Level.GroupRooms)}
		want := []float64{number(c[0]), number(c[2]), number(c[3]), number(c[5]), number(c[6]), pairs, number(c[8])}
		if !slices.Equal(got, want) || s.Phase != phase {
			t.Errorf("row %d: %v in %s, want %v in %s", i+1, got, s.Phase, want, phase)
		}
		if ramp := c[4] == "ramp"; ramp != (s.Ramp > 0) || ramp == (s.Hold > 0) || s.Curve != Linear {
			t.Errorf("row %d: %+v is not a %s", i+1, s, c[4])
		}
		if s.Name == "" || names[s.Name] || s.Purpose == "" {
			t.Errorf("row %d has the name %q and the purpose %q", i+1, s.Name, s.Purpose)
		}
		names[s.Name] = true
	}
}

// The checks of the validator that came with the table.
func TestAxes250KeepsTheRulesOfTheTable(t *testing.T) {
	line := must(t, Axes250, Options{})
	if got := line.Length(); got != 15_300*time.Second {
		t.Errorf("%v long", got)
	}
	if got := line.Messages(); math.Abs(got-220_914_120) > 0.5 {
		t.Errorf("%.1f messages", got)
	}
	ends := map[Phase]time.Duration{}
	holds := map[Phase][]float64{}
	var at time.Duration
	before := Level{Users: 2, Senders: 2, Sends: Probe}
	for _, s := range line {
		at += s.Length()
		ends[s.Phase] = at
		l, held := s.Level, s.Hold > 0 && s.Check == CheckHold
		if l.Users > 360_000 || l.Sends > 60_000 || l.PairCalls > 1500 || l.GroupRooms > 10 {
			t.Errorf("%s: %+v", s.Name, l)
		}
		switch s.Phase {
		case Throughput:
			if l.Users != 250_000 || l.PairCalls != 1250 || l.GroupRooms != 0 || l.Active != 0 {
				t.Errorf("%s changes more than the messages: %+v", s.Name, l)
			}
			if held {
				holds[s.Phase] = append(holds[s.Phase], l.Sends)
			}
		case Connections:
			if want := (Level{Users: l.Users, Senders: 50_000, Sends: 10_000, PairCalls: 1250}); l.Crowd() != 250_000 || l != want && l != withActive(want) {
				t.Errorf("%s changes more than the connections: %+v", s.Name, l)
			}
			if held && s.Hold == 4*time.Minute {
				holds[s.Phase] = append(holds[s.Phase], float64(l.Users))
			}
		case Combined:
			if l.Crowd() != l.Users {
				t.Errorf("%s: some users do nothing", s.Name)
			}
			if held {
				holds[s.Phase] = append(holds[s.Phase], float64(l.Users), l.Sends)
			}
		}
		if s.Hold > 0 && s.Check != CheckNone && !s.Chained && !same(l, before) {
			t.Errorf("%s holds %+v after %+v", s.Name, l, before)
		}
		before = l
	}
	for phase, want := range map[Phase]time.Duration{Rising: 5580, Reference: 7200, Throughput: 10_800, Connections: 13_200, Combined: 14_700, Recovery: 15_300} {
		if ends[phase] != want*time.Second {
			t.Errorf("%s ends at %v, want %v", phase, ends[phase], want*time.Second)
		}
	}
	for phase, want := range map[Phase][]float64{
		Throughput:  {15_000, 20_000, 25_000, 30_000, 35_000, 40_000, 45_000, 50_000, 55_000, 60_000},
		Connections: {275_000, 300_000, 325_000, 350_000, 360_000},
		Combined:    {275_000, 12_500, 300_000, 15_000, 325_000, 20_000, 350_000, 25_000, 360_000, 30_000},
	} {
		if !slices.Equal(holds[phase], want) {
			t.Errorf("%s holds %v, want %v", phase, holds[phase], want)
		}
	}
}

func withActive(l Level) Level {
	l.Active = 250_000
	return l
}

func same(a, b Level) bool { return a.Users == b.Users && a.Sends == b.Sends }

func TestAxesSmallIsTheSameForALaptop(t *testing.T) {
	big, small := must(t, Axes250, Options{}), must(t, AxesSmall, Options{})
	if small.Length() > 40*time.Minute {
		t.Errorf("%v long", small.Length())
	}
	for i, s := range small {
		b := big[i]
		if s.Row != b.Row || s.Phase != b.Phase || s.Check != b.Check || s.Chained != b.Chained || s.Descent != b.Descent {
			t.Errorf("%s is not like %s", s.Name, b.Name)
		}
		least, long := 40*time.Second, s.Length()
		if b.Ramp > 0 {
			least = 10 * time.Second
		}
		if b.Check != CheckNone && (long < least || long != max(b.Length()/10, least)) {
			t.Errorf("%s takes %v", s.Name, long)
		}
		calls := min(b.Level.PairCalls, max(b.Level.PairCalls/1000, 1))
		if s.Level.Users != max(b.Level.Users/1000, 2) || s.Level.Sends != max(b.Level.Sends/1000, Probe) || s.Level.PairCalls != calls || (s.Level.GroupRooms > 0) != (b.Level.GroupRooms > 0) {
			t.Errorf("%s: %+v", s.Name, s.Level)
		}
	}
}

func TestWriters(t *testing.T) {
	for _, c := range []struct {
		sends     float64
		crowd     int
		want      int
		perMinute float64
	}{
		{Probe, 2, 2, 6},
		{400, 10_000, 2000, 12},      // the fewest
		{4000, 250_000, 50_000, 4.8}, // there is little to write
		{15_000, 250_000, 75_000, 12},
		{25_000, 250_000, 125_000, 12},
		{60_000, 250_000, 125_000, 28.8}, // no more than half of them
	} {
		got := Writers(c.sends, c.crowd)
		if per := c.sends * 60 / float64(got); got != c.want || math.Abs(per-c.perMinute) > 1e-9 {
			t.Errorf("%v messages/s of %d users: %d write %.1f a minute", c.sends, c.crowd, got, per)
		}
	}
}

// These are the plans of the commit before the axes, as JSON. They were made on ARM, as
// the fleet is. The random waves are not the same on another kind of processor, because it
// rounds differently, so nobody can compare them there.
func TestTheOlderProfilesAreAsBefore(t *testing.T) {
	for _, c := range older {
		t.Run(fmt.Sprintf("%s/seed=%d,break=%t,skew=%t", c.profile, c.options.Seed, c.options.Break, c.options.Skew), func(t *testing.T) {
			if (c.options.Break || c.profile == Break250) && runtime.GOARCH != "arm64" {
				t.Skipf("NOT RUN on %s: a plan with random waves can only be compared on arm64, where its fingerprint was made", runtime.GOARCH)
			}
			text, err := json.Marshal(must(t, c.profile, c.options))
			if err != nil {
				t.Fatal(err)
			}
			if sum := sha256.Sum256(text); hex.EncodeToString(sum[:8]) != c.sum {
				t.Errorf("it has changed: %x", sum[:8])
			}
		})
	}
	for _, name := range []string{Axes250, AxesSmall} {
		if _, err := New(name, Options{Break: true}); err == nil {
			t.Errorf("%s with waves was accepted", name)
		}
	}
}

var older = []struct {
	profile string
	options Options
	sum     string
}{
	{Pair, Options{}, "2fb2704a697b5328"},
	{Small, Options{}, "d4adfe2c39c83920"},
	{Small, Options{Break: true, Seed: 3}, "3b26810b24ae8252"},
	{Pilot, Options{}, "7827373dd72a1067"},
	{Pilot, Options{Break: true, Seed: 4}, "b7170d14f7490d24"},
	{Core, Options{}, "5c14e32c0e6024a7"},
	{Core, Options{Skew: true, Reconnect: true, Pause: true}, "8498a65dff5231e7"},
	{Core, Options{Break: true, Seed: 5}, "46c015a4b73b55f8"},
	{Climb, Options{}, "156c6c5c4855fb1c"},
	{Climb, Options{Stretch: true, Skew: true, Reconnect: true, Pause: true, Break: true, Seed: 6}, "32a12617dcc20911"},
	{Break250, Options{}, "1e712644abbb2507"},
	{Break250, Options{Seed: 1}, "e3963a883e47cf7a"},
	{Break250, Options{Seed: 7}, "7a9a06342e3a5b56"},
}
