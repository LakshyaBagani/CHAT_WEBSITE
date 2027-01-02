package plan

import (
	"fmt"
	"math"
	"strconv"
	"time"
)

const (
	usualRate = 12.0 // messages a minute of one writer
	fewest    = 0.2  // of the crowd write, when there is little to write
	mostWrite = 0.5  // of the crowd write, however much there is to write
)

// Writers is how many of a crowd write so many messages a second. Each of them
// writes as much as usual, as long as neither too few nor too many have to write
// for that. It follows from the rate alone, so nobody has to choose it.
func Writers(sends float64, crowd int) int {
	n := sends * 60 / usualRate
	n = min(max(n, fewest*float64(crowd)), mostWrite*float64(crowd))
	return min(max(int(math.Ceil(n-1e-6)), 2), crowd)
}

// row is a line of the table of the agreed plan: how it gets to its load, and
// for how long.
type row struct {
	how     how
	seconds int
	users   int
	sends   float64
	calls   int
	rooms   int
	purpose string
}

type how int

const (
	hold    how = iota
	ramp        // from the load before
	burst       // suddenly more messages; it is only watched
	after       // directly after a burst
	valley      // a ramp down, on which the run goes on
	back        // a ramp down to the load with which a part has begun
	gate        // a hold after the way back
	confirm     // a longer hold
)

// rows are the 77 lines, by phase.
var rows = []struct {
	phase Phase
	rows  []row
}{
	{Rising, []row{
		{hold, 60, 2, Probe, 0, 0, "the first two users"},
		// They call each other in every run, so these calls are not in the level.
		{hold, 60, 2, Probe, 0, 0, "the first two users, with an audio call"},
		{hold, 60, 2, Probe, 0, 0, "the first two users, with a video call"},
		{hold, 60, 2, Probe, 0, 0, "the first two users go on"},
		{ramp, 360, 10_000, 400, 50, 0, "wave 1"},
		{ramp, 300, 25_000, 1000, 125, 0, "wave 1"},
		{ramp, 300, 50_000, 2000, 250, 0, "wave 1"},
		{hold, 240, 50_000, 2000, 250, 0, "wave 1"},
		{burst, 60, 50_000, 5000, 250, 0, "wave 1"},
		{after, 180, 50_000, 2000, 250, 0, "wave 1"},
		{valley, 120, 20_000, 800, 100, 0, "wave 1"},
		{ramp, 360, 100_000, 4000, 500, 0, "wave 2"},
		{hold, 240, 100_000, 4000, 500, 0, "wave 2"},
		{burst, 90, 100_000, 10_000, 500, 0, "wave 2"},
		{after, 210, 100_000, 4000, 500, 0, "wave 2"},
		{valley, 120, 50_000, 2000, 250, 0, "wave 2"},
		{ramp, 360, 150_000, 6000, 750, 0, "wave 3"},
		{hold, 240, 150_000, 6000, 750, 0, "wave 3"},
		{burst, 120, 150_000, 15_000, 750, 0, "wave 3"},
		{after, 240, 150_000, 6000, 750, 0, "wave 3"},
		{valley, 120, 75_000, 3000, 375, 0, "wave 3"},
		{ramp, 360, 200_000, 8000, 1000, 10, "wave 4"},
		{hold, 900, 200_000, 8000, 1000, 10, "wave 4, with group calls"},
		{burst, 60, 200_000, 20_000, 1000, 10, "wave 4"},
		{after, 240, 200_000, 8000, 1000, 10, "wave 4"},
		{valley, 120, 100_000, 4000, 500, 0, "wave 4"},
	}},
	{Reference, []row{
		{ramp, 420, 250_000, 10_000, 1250, 0, "to the reference load"},
		{hold, 1200, 250_000, 10_000, 1250, 0, "the reference load"},
	}},
	{Throughput, messages()},
	{Connections, people()},
	{Combined, together()},
	{Recovery, []row{
		{ramp, 360, 50_000, 2000, 250, 0, "most users leave"},
		{ramp, 120, 2, Probe, 0, 0, "back to the first two users"},
		{hold, 120, 2, Probe, 0, 0, "the first two users again"},
	}},
}

func messages() []row {
	at := func(how how, seconds int, sends float64, purpose string) row {
		return row{how, seconds, 250_000, sends, 1250, 0, purpose}
	}
	list := []row{at(burst, 60, 25_000, "a burst from the reference load"), at(after, 240, 10_000, "after the burst")}
	for sends := 15_000.0; sends <= 60_000; sends += 5000 {
		list = append(list, at(ramp, 60, sends, "more messages"), at(hold, 240, sends, "a short look at this rate"))
	}
	return append(list, at(back, 120, 10_000, "back to the reference rate"), at(gate, 180, 10_000, "the reference rate again"))
}

func people() []row {
	at := func(how how, seconds, users int, purpose string) row {
		return row{how, seconds, users, 10_000, 1250, 0, purpose}
	}
	var list []row
	for _, users := range []int{275_000, 300_000, 325_000, 350_000, 360_000} {
		list = append(list, at(ramp, 120, users, "more connected users"), at(hold, 240, users, "a short look at this many users"))
	}
	return append(list, at(confirm, 480, 360_000, "the same for longer"), at(back, 120, 250_000, "back to the reference crowd"))
}

func together() (list []row) {
	for _, l := range []Level{
		{Users: 275_000, Sends: 12_500, PairCalls: 1375},
		{Users: 300_000, Sends: 15_000, PairCalls: 1500},
		{Users: 325_000, Sends: 20_000, PairCalls: 1500},
		{Users: 350_000, Sends: 25_000, PairCalls: 1500},
		{Users: 360_000, Sends: 30_000, PairCalls: 1500},
	} {
		list = append(list,
			row{ramp, 120, l.Users, l.Sends, l.PairCalls, 0, "more of everything"},
			row{hold, 180, l.Users, l.Sends, l.PairCalls, 0, "a short look at this load"})
	}
	return list
}

// axes makes the stages: one for each row.
func axes(size func(row) row) Timeline {
	var t Timeline
	anchor := 0
	for _, part := range rows {
		for _, r := range part.rows {
			r = size(r)
			t = append(t, r.stage(part.phase, len(t)+1, anchor))
			if part.phase == Reference {
				anchor = r.users
			}
		}
	}
	return t
}

func asAgreed(r row) row { return r }

// scale makes a plan smaller: a part of the people and of the messages, in a part of
// the time. The checks need some time in each stage, and a burst is not checked.
type scale struct {
	people, faster                            int // divisors
	sends                                     float64
	shortestRamp, shortestHold, shortestBurst int // seconds
}

func (z scale) of(r row) row {
	shortest := z.shortestHold
	switch r.how {
	case ramp, valley, back:
		shortest = z.shortestRamp
	case burst:
		shortest = z.shortestBurst
	}
	some := func(n, least int) int {
		if n == 0 {
			return 0
		}
		return max(n/z.people, least)
	}
	r.seconds = max(r.seconds/z.faster, shortest)
	r.users, r.calls, r.rooms = some(r.users, 2), some(r.calls, 1), some(r.rooms, 1)
	r.sends = max(r.sends/z.sends, Probe)
	return r
}

// laptop is a thousandth of the load in a tenth of the time.
var laptop = scale{people: 1000, sends: 1000, faster: 10, shortestRamp: 10, shortestHold: 40, shortestBurst: 20}

func forLaptop(r row) row { return laptop.of(r) }

// stage makes the stage. anchor is the crowd that goes on writing while others
// only connect.
func (r row) stage(phase Phase, n, anchor int) Stage {
	crowd := r.users
	if phase == Connections {
		crowd = min(crowd, anchor) // the others are only connected
	}
	s := Stage{Phase: phase, Row: n, Purpose: r.purpose, Level: Level{Users: r.users, Sends: r.sends, Senders: Writers(r.sends, crowd), PairCalls: r.calls, GroupRooms: r.rooms}}
	if crowd < r.users {
		s.Level.Active = crowd
	}
	length := time.Duration(r.seconds) * time.Second
	switch r.how {
	case ramp, valley, back:
		s.Ramp = length
	default:
		s.Hold = length
	}
	switch r.how {
	case burst:
		s.Check = CheckNone
	case after:
		s.Check, s.Chained = CheckLate, true
	case gate:
		s.Check = CheckLate
	}
	s.Descent = phase == Recovery
	s.Name = r.name(phase, n)
	return s
}

func (r row) name(phase Phase, n int) string {
	pair := map[int]string{1: "pair", 2: "pair_audio", 3: "pair_video", 4: "pair_alone"}
	switch {
	case pair[n] != "":
		return pair[n]
	case phase == Recovery && r.users == 2 && r.how == ramp:
		return "recovery_pair_ramp"
	case phase == Recovery && r.users == 2:
		return "recovery_pair"
	}
	what := map[how]string{ramp: "_ramp", burst: "_burst", after: "_recover", valley: "_valley", back: "_back", gate: "_gate", confirm: "_confirm"}[r.how]
	return StageName(phase, Level{Users: r.users, Sends: r.sends}, what)
}

// StageName says what grows in a phase, and how far. what is empty or begins
// with an underscore.
func StageName(phase Phase, l Level, what string) string {
	if phase == Throughput || phase == Confirmed || phase == Bursts || phase == Faults {
		return fmt.Sprintf("%s_%s%s", phase, strconv.FormatFloat(math.Round(l.Sends*1000)/1000, 'f', -1, 64), what)
	}
	return fmt.Sprintf("%s_%d%s", phase, l.Users, what)
}

// numbered is the name of the n-th stage that would have the same one.
func numbered(name string, n int) string { return fmt.Sprintf("%s_%d", name, n) }
