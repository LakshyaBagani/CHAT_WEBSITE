package plan

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Options choose the optional parts of a profile.
type Options struct {
	Stretch   bool `json:"stretch"`   // more messages at 150,000 users
	Skew      bool `json:"skew"`      // busy users and groups
	Reconnect bool `json:"reconnect"` // 10,000 phones lose the connection
	Pause     bool `json:"pause"`     // an operator pauses a Chat master
	Break     bool `json:"break"`     // sudden waves that grow until something fails
	Seed      int  `json:"seed"`      // of the waves: the same seed gives the same waves
	// Faults adds the phase in which things are broken on purpose. Only the plans
	// with a fixed crowd have it.
	Faults bool `json:"faults,omitempty"`
	// Steps is the file with the stages of P0. All other plans have theirs here.
	Steps string `json:"steps,omitempty"`
}

// Names of the profiles. deploy/aws has machines for those that need them, with
// the same names.
const (
	Pair     = "pair"     // only the first two users
	Small    = "small"    // some hundred users in a few minutes, for a laptop
	Pilot    = "pilot"    // 10,000 users, and then the message limit at that size
	Core     = "core"     // 100,000 users
	Climb    = "climb"    // the same, and then 150,000
	Break250 = "break250" // 350,000 users, and then waves until something fails

	// Axes250 looks for the limits of messages and of connections one by one, and
	// then together. What comes next depends on what has happened: see the package
	// search. AxesSmall is the same for a laptop.
	Axes250   = "axes250"
	AxesSmall = "axes_small"

	// Fixed200 looks for the most messages a second of 200,000 users, whose number
	// does not change. There are no machines for it. FixedSmall is the same for a
	// laptop.
	Fixed200   = "fixed200k"
	FixedSmall = "fixed_small"

	// BK300 is the P0 plan: 200,000 users who stay, and 10,000 messages a second of
	// them for an hour, on 300 vCPUs. BK200 is the same on 200 vCPUs, and BKSmall on
	// one computer.
	BK300   = "bk300"
	BK200   = "bk200"
	BKSmall = "bk_small"
)

// Profiles are all names.
var Profiles = []string{Pair, Small, Pilot, Core, Climb, Break250, Axes250, AxesSmall, Fixed200, FixedSmall, BK300, BK200, BKSmall, P0}

// Agreed says whether a profile is for the machines of its FleetOf and no others.
func Agreed(name string) bool { _, ok := fleets[name]; return ok }

// ForGoal says whether a profile asks for the rate of the goal, and in which size:
// 1, or the part of it that one computer gets.
func ForGoal(name string) (part float64, ok bool) {
	switch name {
	case BK300, BK200:
		return 1, true
	case BKSmall:
		return 1.0 / laptop.sends, true
	}
	return 0, false
}

const minute = time.Minute

func users(n int, ramp, hold time.Duration) Stage {
	return Stage{Name: fmt.Sprintf("users_%d", n), Ramp: ramp, Hold: hold, Level: Level{Users: n, Senders: n / 5, Sends: float64(n) / 50, PairCalls: n / 200}}
}

func start() Timeline {
	return Timeline{
		{Name: "pair", Hold: 4 * minute, Level: Level{Users: 2, Senders: 2, Sends: Probe}},
		{Name: "users_10", Ramp: minute, Hold: 2 * minute, Level: Level{Users: 10, Senders: 5, Sends: 0.5, PairCalls: 2}},
		{Name: "users_50", Ramp: minute, Hold: 2 * minute, Level: Level{Users: 50, Senders: 10, Sends: 1, PairCalls: 2}},
		{Name: "users_100", Ramp: minute, Hold: 2 * minute, Level: Level{Users: 100, Senders: 20, Sends: 2, PairCalls: 2}},
		{Name: "users_500", Ramp: minute, Hold: 3 * minute, Level: Level{Users: 500, Senders: 100, Sends: 10, PairCalls: 3}},
		users(1000, minute, 3*minute),
		users(2000, minute, 3*minute),
		users(5000, minute, 3*minute),
		users(10000, minute, 5*minute),
	}
}

func last() Stage {
	return Stage{Name: "pair_again", Ramp: minute, Hold: 2 * minute, Descent: true, Level: Level{Users: 2, Senders: 2, Sends: Probe}}
}

// New builds a profile.
func New(name string, o Options) (Timeline, error) {
	if name == P0 {
		if o != (Options{Seed: o.Seed, Steps: o.Steps}) {
			return nil, fmt.Errorf("the profile %s has no optional parts", name)
		}
		t, err := steps(o.Steps)
		if err != nil {
			return nil, err
		}
		return t, t.Check()
	}
	if o.Steps != "" {
		return nil, fmt.Errorf("the profile %s has its own stages, and takes none from a file", name)
	}
	big := name == Core || name == Climb
	if name == Fixed200 || name == FixedSmall {
		if o != (Options{Seed: o.Seed, Faults: o.Faults}) {
			return nil, fmt.Errorf("the profile %s has no optional parts but the faults", name)
		}
		size := asAgreed
		if name == FixedSmall {
			size = forLaptop
		}
		t := fixed(size, o.Faults)
		return t, t.Check()
	}
	if part, ok := ForGoal(name); ok {
		if o != (Options{Seed: o.Seed}) {
			return nil, fmt.Errorf("the profile %s has no optional parts", name)
		}
		size := asAgreed
		if part < 1 {
			size = forLaptop
		}
		t := goal(size)
		return t, t.Check()
	}
	if (name == Axes250 || name == AxesSmall) && o != (Options{Seed: o.Seed}) {
		return nil, fmt.Errorf("the profile %s has no optional parts", name)
	}
	if extra := (Options{Break: o.Break, Seed: o.Seed}); !big && o != extra || name == Pair && o.Break || name == Core && o.Stretch {
		return nil, fmt.Errorf("the profile %s has no such optional part", name)
	}
	var t Timeline
	switch name {
	case Pilot:
		t = pilot()
		if o.Break {
			from := Level{Users: 10000, Sends: 1500, PairCalls: 50}
			t = append(t, Waves(o.Seed, from, Level{Users: 10000, Sends: 7500, PairCalls: 100}, 0, 15*minute)...)
		}
	case Core, Climb:
		t = full(o, name == Climb)
	case Pair:
		t = start()[:1]
	case Small:
		t = small()
		if o.Break {
			from := Level{Users: 300, Sends: 10, PairCalls: 3}
			waves := Waves(o.Seed, from, Level{Users: 400, Sends: 200, PairCalls: 5}, 0, 8*minute)
			t = slices.Insert(t, slices.IndexFunc(t, func(s Stage) bool { return s.Descent }), waves...)
		}
	case Break250:
		t = limit(o)
	case Axes250:
		t = axes(asAgreed)
	case AxesSmall:
		t = axes(forLaptop)
	default:
		return nil, fmt.Errorf("unknown profile %q, use one of %v", name, Profiles)
	}
	return t, t.Check()
}

// pilot ends with the test of the message limit: the same database servers as in
// the full run, but few users.
func pilot() Timeline {
	t := start()
	t[len(t)-1].Level.GroupRooms = 1
	for _, sends := range []int{1000, 2000, 3000, 5000} {
		t = append(t, Stage{Name: fmt.Sprintf("sends_%d", sends), Ramp: minute, Hold: 4 * minute, Level: Level{Users: 10000, Senders: 10000, Sends: float64(sends), PairCalls: 50, GroupRooms: 1}})
	}
	return t
}

func full(o Options, climb bool) Timeline {
	t := start()
	for _, n := range []int{25000, 50000, 75000} {
		t = append(t, users(n, 2*minute, 5*minute))
	}
	t = append(t, users(100000, 2*minute, 10*minute))
	at100 := func(name string, senders, sends int, ramp, hold time.Duration) Stage {
		return Stage{Name: name, Ramp: ramp, Hold: hold, Level: Level{Users: 100000, Senders: senders, Sends: float64(sends), PairCalls: 1000, GroupRooms: 10}}
	}
	burst := at100("burst", 50000, 10000, 0, minute)
	recovery := at100("recover", 20000, 2000, 0, 10*minute)
	burst.Chained, recovery.Chained = true, true
	burst.Check, recovery.Check = CheckNone, CheckLate
	again := users(100000, minute, 5*minute)
	again.Name = "steady_again"
	t = append(t,
		at100("calls", 20000, 2000, 2*minute, 5*minute),
		at100("sends_3000", 30000, 3000, minute, 5*minute),
		at100("sends_4000", 40000, 4000, minute, 5*minute),
		at100("peak", 50000, 5000, minute, 30*minute),
		burst, recovery, again,
	)
	if climb {
		for n := 110000; n <= 150000; n += 10000 {
			t = append(t, users(n, 2*minute, 5*minute))
		}
	}
	if o.Stretch {
		at150 := func(name string, senders, sends, calls int, ramp, hold time.Duration) Stage {
			return Stage{Name: name, Ramp: ramp, Hold: hold, Level: Level{Users: 150000, Senders: senders, Sends: float64(sends), PairCalls: calls}}
		}
		burst := at150("extra_burst", 75000, 15000, 1000, 0, 30*time.Second)
		recovery := at150("extra_recover", 30000, 3000, 750, 0, 5*minute+30*time.Second)
		burst.Chained, recovery.Chained = true, true
		burst.Check, recovery.Check = CheckNone, CheckLate
		t = append(t, at150("extra_5000", 50000, 5000, 1000, 2*minute, 5*minute), at150("extra_7500", 75000, 7500, 1000, 2*minute, 5*minute), burst, recovery)
	}
	if o.Break {
		from := Level{Users: t.Peak().Users, Sends: 5000, PairCalls: 500}
		t = append(t, Waves(o.Seed, from, Level{Users: from.Users, Sends: 40000, PairCalls: 1000}, 0, 20*minute)...)
	}
	down := users(50000, 4*minute, 0)
	down.Name, down.Descent = "down_50000", true
	t = append(t, down)
	for _, d := range []struct {
		on    bool
		drill Drill
	}{{o.Skew, Skew}, {o.Reconnect, Reconnect}, {o.Pause, Pause}} {
		if d.on {
			s := users(50000, 0, 10*minute)
			s.Name, s.Drill, s.Descent = string(d.drill), d.drill, true
			if d.drill != Skew {
				s.Check = CheckLate
			}
			t = append(t, s)
		}
	}
	down = users(10000, 3*minute, 0)
	down.Name, down.Descent = "down_10000", true
	return append(t, down, last())
}

// limit is the search for the size at which the backend fails: more users, then
// more messages, then waves. There is also a wave after most steps. All of it
// grows exponentially, from two users on. Its machines take 360,000 connections,
// so more users than its ceiling would only show the limit of the settings. At
// the top the waves go on for a while:
// a backend that comes through one may still fail in the fifth.
func limit(o Options) Timeline {
	const mostCalls = 1500 // what the workers that call were sized for
	t := start()
	climb := []int{16000, 25000, 40000, 64000, 100000, 160000, 250000}
	for i, n := range climb {
		t = append(t, users(n, 3*minute, 3*minute))
		t = append(t, swing(i+1, users(n, 0, 0).Level)...)
	}
	t = append(t, users(350000, 3*minute, 5*minute))
	for _, sends := range []int{12500, 20000, 30000} {
		busy := users(350000, minute, 5*minute)
		busy.Name, busy.Level.Senders, busy.Level.Sends = fmt.Sprintf("sends_%d", sends), 10*sends, float64(sends)
		t = append(t, busy)
	}
	for i := range t {
		t[i].Curve = Exponential
		switch l := &t[i].Level; {
		case l.Users >= 80000: // also in the calm of the 100,000
			l.GroupRooms = 10
		case l.Users >= 10000:
			l.GroupRooms = 1
		}
	}
	for _, s := range Waves(o.Seed, t[len(t)-1].Level, Level{Users: 350000, Sends: 100000, PairCalls: mostCalls}, 25*minute, 30*minute) {
		part := strings.TrimPrefix(s.Name, fmt.Sprintf("wave_%d_", s.Wave))
		s.Wave += len(climb)
		s.Name = fmt.Sprintf("wave_%d_%s", s.Wave, part)
		t = append(t, s)
	}
	for i := range t {
		t[i].Level.PairCalls = min(t[i].Level.PairCalls, mostCalls)
	}
	down := users(50000, 5*minute, 0)
	down.Name, down.Descent = "down_50000", true
	return append(t, down, last())
}

// swing is a wave on the way up: suddenly five times as many messages, and then a
// quiet time in which one in five leaves. The backend may fail before the high
// waves at the end, and should have seen some by then.
func swing(n int, l Level) Timeline {
	high, low := l, l
	high.Sends *= 5
	low.Users, low.Sends = l.Users*8/10, l.Sends/4
	return Timeline{
		{Name: fmt.Sprintf("wave_%d_jump", n), Level: possible(high), Hold: 45 * time.Second, Wave: n},
		{Name: fmt.Sprintf("wave_%d_calm", n), Level: possible(low), Hold: 75 * time.Second, Wave: n, Chained: true},
	}
}

// small goes through everything that the full run has, in a size for a laptop.
func small() Timeline {
	at := func(name string, n int, senders int, sends float64, calls, rooms int, ramp, hold time.Duration) Stage {
		return Stage{Name: name, Ramp: ramp, Hold: hold, Level: Level{Users: n, Senders: senders, Sends: sends, PairCalls: calls, GroupRooms: rooms}}
	}
	burst, recovery := at("burst", 300, 150, 40, 3, 1, 0, 15*time.Second), at("recover", 300, 60, 6, 3, 1, 0, 45*time.Second)
	burst.Chained, recovery.Chained = true, true
	burst.Check, recovery.Check = CheckNone, CheckLate
	skew, reconnect := at("skew", 300, 60, 10, 2, 0, 0, 100*time.Second), at("reconnect", 300, 60, 6, 2, 0, 0, time.Minute)
	skew.Drill, skew.Descent, reconnect.Drill, reconnect.Descent, reconnect.Check = Skew, true, Reconnect, true, CheckLate
	end := last()
	end.Ramp, end.Hold = 20*time.Second, 20*time.Second
	return Timeline{
		start()[0],
		at("users_10", 10, 5, 0.5, 2, 0, 10*time.Second, 30*time.Second),
		at("users_100", 100, 20, 2, 2, 0, 20*time.Second, 40*time.Second),
		at("users_300", 300, 60, 6, 3, 0, 30*time.Second, time.Minute),
		at("calls", 300, 60, 6, 5, 1, 15*time.Second, time.Minute),
		at("sends_20", 300, 100, 20, 3, 1, 15*time.Second, time.Minute),
		burst, recovery, skew, reconnect, end,
	}
}

// Without returns the timeline without the stages of these names.
func (t Timeline) Without(names ...string) Timeline {
	return slices.DeleteFunc(t.Clone(), func(s Stage) bool { return slices.Contains(names, s.Name) })
}
