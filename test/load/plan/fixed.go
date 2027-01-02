package plan

import (
	"math"
)

// The numbers of the search with a fixed crowd, which its table and the package
// search share. The laptop has a thousandth of the load.
const (
	FixedUsers     = 200_000 // the crowd, and the most that are ever online
	FixedReference = 5_000.0 // messages a second, before the search begins
	FixedTop       = 50_000.0
	fixedFine      = 500.0
	usersPerCall   = 200
	// Headroom is the part of the confirmed rate at which things are broken on
	// purpose.
	Headroom = 0.65
)

// StepsOf are the rates that a plan tries after its reference, the lowest first, and
// by how much the messages grow near the limit.
func StepsOf(t Timeline) (rates []float64, fine float64) {
	for _, s := range t {
		switch {
		case s.Phase == Reference:
			rates, fine = append(rates, s.Level.Sends), s.Fine
		case s.Phase == Throughput && s.Hold > 0:
			rates = append(rates, s.Level.Sends)
		}
	}
	return rates, fine
}

// HeadroomOf is a whole number of fine steps, and at most Headroom of a rate.
func HeadroomOf(sends, step float64) float64 {
	return max(math.Floor(sends*Headroom/step+1e-6)*step, min(step, sends))
}

// fault is something that is broken on purpose: a drill of the workers, or a
// program that is started again.
type fault struct {
	drill   Drill
	program string
	purpose string
}

// The faults, one after the other. Each is something that the load tool can really
// do; what it cannot do is in the README and is never played.
var faults = []fault{
	{Reconnect, "", "many phones lose their connection at once"},
	{NoDrill, "chat", "a Chat server is started again, and others take its shards"},
	{NoDrill, "connection", "a Connection server is started again, and its phones come back"},
	{NoDrill, "kafka", "a Kafka server is started again"},
	{NoDrill, "bookie", "a bookie is started again"},
}

// builder collects the stages of a search with a fixed crowd. size makes them smaller
// for a laptop.
type builder struct {
	t     Timeline
	crowd int // all users
	size  func(row) row
}

func (b *builder) add(phase Phase, r row) *Stage {
	if r.calls == 0 && r.users >= 4 {
		r.calls = max(r.users/usersPerCall, 1)
	}
	r = b.size(r)
	if r.users < 4 {
		r.calls = 0 // the first two users call each other anyway
	}
	b.t = append(b.t, r.stage(phase, len(b.t)+1, r.users))
	s := &b.t[len(b.t)-1]
	if phase != Recovery {
		s.Name = r.name(phase, 0)
	}
	return s
}

// wave brings more users online, with their messages, and holds them.
func (b *builder) wave(name string, ramped, held, users int, sends float64) {
	if ramped > 0 {
		b.add(Rising, row{how: ramp, seconds: ramped, users: users, sends: sends, purpose: name})
	}
	if held > 0 {
		b.add(Rising, row{how: hold, seconds: held, users: users, sends: sends, purpose: name})
	}
}

// jump is a burst, and the time after it.
func (b *builder) jump(phase Phase, name string, users int, high float64, seconds int, low float64) {
	b.add(phase, row{how: burst, seconds: seconds, users: users, sends: high, purpose: name})
	b.add(phase, row{how: after, seconds: 180, users: users, sends: low, purpose: name + ": the queues get empty again"})
}

// all is a stage of the whole crowd.
func (b *builder) all(phase Phase, how how, seconds int, sends float64, purpose string) *Stage {
	return b.add(phase, row{how: how, seconds: seconds, users: b.crowd, sends: sends, purpose: purpose})
}

// reference is the load at which the search begins. near is its small step.
func (b *builder) reference(seconds int, sends, near float64, purpose string) {
	b.all(Reference, hold, seconds, sends, purpose).Fine = b.size(row{sends: near}).sends
}

// more are steps with more messages, each of which is looked at for some minutes.
func (b *builder) more(rates ...float64) {
	for _, sends := range rates {
		b.all(Throughput, ramp, 60, sends, "more messages, the same users")
		b.all(Throughput, hold, 240, sends, "a short look at this rate")
	}
}

// done adds the way back, and gives every stage a name of its own.
func (b *builder) done() Timeline {
	b.add(Recovery, row{how: ramp, seconds: 360, users: 50_000, sends: 2_000, purpose: "most users leave"})
	b.add(Recovery, row{how: ramp, seconds: 120, users: 2, sends: Probe, purpose: "back to the first two users"})
	b.add(Recovery, row{how: hold, seconds: 120, users: 2, sends: Probe, purpose: "the first two users again"})
	names := map[string]bool{}
	for i := range b.t {
		for name, n := b.t[i].Name, 2; names[b.t[i].Name]; n++ {
			b.t[i].Name = numbered(name, n)
		}
		names[b.t[i].Name] = true
	}
	return b.t
}

// The goal of the P0 plan: 10,000 confirmed messages a second of 200,000 connected
// users for an hour. A little more is written, so that the small things that go wrong
// in every second do not already mean that there are fewer.
const (
	QualifyingRate = 10_100.0
	GoalRate       = 10_000.0
	// GoalUsers must be connected at every moment. A few more are, because some always
	// change their place or come back: GoalCrowd.
	GoalUsers = 200_000
	GoalCrowd = 201_000
	// GoalMinutes are the full minutes that the hold must have. It is a minute longer: a
	// little is lost where it does not begin with ten seconds that are counted together.
	// Each full minute must be good, and not only so many of them.
	GoalMinutes    = 60
	qualifyingHold = (GoalMinutes + 1) * 60 // seconds
)

// goal makes the stages of the P0 plan: the connections first, with few messages, and
// then more messages of a crowd that stays. It has no bursts and nothing above the
// rate of the goal: a higher peak is not looked for.
func goal(size func(row) row) Timeline {
	b := &builder{size: size}
	b.wave("the first two users", 0, 120, 2, Probe)
	b.wave("1,000 users", 30, 120, 1_000, 10)
	b.wave("10,000 users", 60, 180, 10_000, 100)
	b.wave("50,000 users", 200, 180, 50_000, 500)
	b.wave("100,000 users", 240, 180, 100_000, 1_000)
	b.wave("150,000 users", 240, 180, 150_000, 1_500)
	b.crowd = GoalCrowd
	b.wave("all users", 240, 0, b.crowd, 2_000)
	b.reference(600, 2_000, fixedFine, "all users, before there are more messages")
	b.more(4_000, 6_000, 8_000, 9_000, 9_500, QualifyingRate)
	b.all(Confirmed, hold, qualifyingHold, QualifyingRate, "the rate of the goal for an hour")
	return b.done()
}

// fixed makes the stages of the search with a fixed crowd: waves up to all users,
// the reference, more messages in coarse steps, a long hold, bursts, faults if they
// are wanted, and the way back. This is what happens if everything is healthy; the
// package search leaves this way when something is not.
func fixed(size func(row) row, withFaults bool) Timeline {
	b := &builder{size: size, crowd: FixedUsers}
	b.wave("A0: the first two users", 0, 120, 2, Probe)
	b.wave("A1", 30, 120, 100, 10)
	b.wave("A2", 60, 180, 1_000, 50)
	b.wave("A3", 90, 180, 10_000, 400)
	b.wave("A4", 120, 240, 25_000, 1_000)
	b.wave("A5", 180, 240, 50_000, 2_000)
	b.jump(Rising, "A6 and A7", 50_000, 4_000, 45, 1_000)
	b.wave("A8", 240, 300, 100_000, 4_000)
	b.jump(Rising, "A9 and A10", 100_000, 6_000, 45, 2_500)
	b.wave("A11", 240, 300, 150_000, 4_000)
	b.wave("A12: to all users", 360, 0, FixedUsers, FixedReference)
	b.reference(1200, FixedReference, fixedFine, "A12: the reference load")
	b.more(7_500, 10_000, 12_500, 15_000, 17_500, 20_000, 22_500, 25_000, 27_500, 30_000, 35_000, 40_000, 45_000, FixedTop)
	b.all(Confirmed, hold, 1800, FixedTop, "the highest healthy rate for longer")

	b.all(Bursts, back, 60, FixedReference, "back to the reference rate")
	b.all(Bursts, gate, 180, FixedReference, "the reference rate again")
	for _, x := range []struct {
		sends   float64
		seconds int
	}{{10_000, 20}, {15_000, 30}, {25_000, 60}} {
		b.jump(Bursts, "a burst from the reference rate", FixedUsers, x.sends, x.seconds, FixedReference)
	}
	if withFaults {
		calm := HeadroomOf(FixedTop, fixedFine)
		b.all(Faults, ramp, 60, calm, "to a rate with power to spare")
		b.all(Faults, hold, 600, calm, "the same rate before anything is broken")
		for _, f := range faults {
			s := b.all(Faults, gate, 240, calm, f.purpose)
			s.Drill, s.Fault = f.drill, f.program
			s.Name = "faults_" + string(f.drill) + f.program
			s = b.all(Faults, hold, 120, calm, "well again after it: "+f.purpose)
			s.Name = "faults_" + string(f.drill) + f.program + "_after"
		}
	}
	return b.done()
}

// Fixed reports whether a plan searches with a fixed crowd.
func (t Timeline) Fixed() bool {
	for _, s := range t {
		if s.Phase == Confirmed {
			return true
		}
	}
	return false
}

// ReferenceOf is the rate at which the search of a plan begins.
func ReferenceOf(t Timeline) float64 {
	for _, s := range t {
		if s.Phase == Reference {
			return s.Level.Sends
		}
	}
	return 0
}

// Fleet are the servers and workers for which a profile was made.
type Fleet struct {
	App, Bookies, Kafka, Calls, Workers int

	// Machines is their number with the control host, and VCPUs are theirs together.
	Machines, VCPUs int
}

// MostVCPUs is the most that a run may have, with the workers and the control host.
// The owner has set it. Nothing in this repo may raise it.
const MostVCPUs = 300

// fleets are those of the profiles that run on no others: other numbers would be
// another test. Every app server has all services, and every worker has people who
// write and people who call.
var fleets = map[string]Fleet{
	BK300: {App: 44, Bookies: 6, Kafka: 5, Calls: 4, Workers: 10, Machines: 70, VCPUs: 300},
	BK200: {App: 23, Bookies: 6, Kafka: 3, Calls: 4, Workers: 10, Machines: 47, VCPUs: 200},
}

// FleetOf is the fleet of a profile for which Agreed is true.
func FleetOf(profile string) Fleet { return fleets[profile] }
