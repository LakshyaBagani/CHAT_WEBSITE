package search

import (
	"math"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// table is the agreed plan, and what follows from its rows for the stages that
// the search adds. So a plan for a laptop needs nothing of its own.
type table struct {
	plan.Timeline

	peak    plan.Level
	planned plan.Level    // the reference load
	last    time.Duration // when the way back begins at the latest
	settle  time.Duration // how long a load is held after a failure
	long    time.Duration // the hold of the reference load, and the longest of all
	enough  time.Duration // a load that was held so long is confirmed: 15 of 20 minutes
	joins   float64       // new users a second, at most
	leaves  float64       // the same for users that go
}

// Rows of the plan that the search needs by their numbers.
const (
	toReference   = 27
	reference     = 28
	afterBurst    = 30
	fasterRamp    = 31
	fasterHold    = 32
	slowerRamp    = 51
	slowerHold    = 52
	joinRamp      = 53
	joinHold      = 54
	waveHold      = 8
	confirmPeople = 63
	leaveRamp     = 64
	togetherHold  = 66
	drain         = 75
	toPair        = 76
	lastPair      = 77
)

func newTable(t plan.Timeline) table {
	x := table{Timeline: t, peak: t.Peak()}
	x.planned, x.long, x.settle = x.row(reference).Level, x.row(reference).Hold, x.row(afterBurst).Hold
	x.enough = (x.long * 3 / 4).Truncate(time.Second)
	for _, r := range t {
		if r.Phase != plan.Recovery {
			x.last += r.Length()
		}
	}
	// The ramps of the plan are not the fastest that are possible.
	grown := x.planned.Users - x.row(toReference-1).Level.Users
	x.joins = 1.4 * float64(grown) / x.row(toReference).Ramp.Seconds()
	gone := x.row(leaveRamp-1).Level.Users - x.row(leaveRamp).Level.Users
	x.leaves = float64(gone) / x.row(leaveRamp).Ramp.Seconds()
	return x
}

// complete reports whether all rows are there.
func (x table) complete() bool {
	for n := 1; n <= lastPair; n++ {
		if x.row(n).Row != n {
			return false
		}
	}
	return true
}

// row is a row by its number, or nothing if the plan is another one.
func (x table) row(n int) plan.Stage {
	if n > len(x.Timeline) || x.Timeline[n-1].Row != n {
		return plan.Stage{}
	}
	return x.Timeline[n-1]
}

func (x table) phase(p plan.Phase) (rows plan.Timeline) {
	for _, s := range x.Timeline {
		if s.Phase == p {
			rows = append(rows, s)
		}
	}
	return rows
}

// end is when a phase ends in the plan.
func (x table) end(p plan.Phase) (end time.Duration) {
	var at time.Duration
	for _, s := range x.Timeline {
		at += s.Length()
		if s.Phase == p {
			end = at
		}
	}
	return end
}

// ramp is as long as in the plan, or longer if many users come or go.
func (x table) ramp(usual time.Duration, from, to plan.Level) time.Duration {
	users, each := float64(to.Users-from.Users), x.joins
	if users < 0 {
		users, each = -users, x.leaves
	}
	return max(usual, time.Duration(math.Ceil(users/each-tiny))*time.Second)
}

// scaled is a load in which everything is so many times as much. There are never
// more calls than people for them.
func scaled(l plan.Level, by float64) plan.Level {
	users := max(rounded(float64(l.Users)*by), 2)
	x := plan.Level{Users: int(users), Sends: max(rounded(l.Sends*by), plan.Probe)}
	x.PairCalls, x.GroupRooms = int(math.Round(float64(l.PairCalls)*by)), int(math.Round(float64(l.GroupRooms)*by))
	return staffed(x)
}

// between is the load in the middle between two others, in its factor: 2 is in the
// middle between 1 and 4. If they are far apart, it is the middle of a line.
func between(a, b plan.Level) plan.Level {
	middle := func(a, b float64) float64 {
		if a > 0 && b <= 4*a {
			return rounded(math.Sqrt(a * b))
		}
		return rounded((a + b) / 2)
	}
	if a.Users == b.Users {
		a.Sends = middle(a.Sends, b.Sends)
		return staffed(a)
	}
	if b.Crowd() < b.Users {
		a.Active = a.Crowd() // only connected users are added
	}
	users := math.Round(middle(float64(a.Users), float64(b.Users)))
	part := (users - float64(a.Users)) / float64(b.Users-a.Users)
	mix := func(a, b float64) float64 { return a + (b-a)*part }
	a.Users = int(users)
	if a.Sends != b.Sends {
		a.Sends = rounded(mix(a.Sends, b.Sends))
	}
	a.PairCalls = int(math.Round(mix(float64(a.PairCalls), float64(b.PairCalls))))
	a.GroupRooms = int(math.Round(mix(float64(a.GroupRooms), float64(b.GroupRooms))))
	return staffed(a)
}

// staffed is the load with as many writers as its messages need, with no more
// messages than they may write, and with no more calls than its people can hold
// beside the first two.
func staffed(l plan.Level) plan.Level {
	most := float64(plan.Writers(math.MaxInt32, l.Crowd())) * plan.MessagesPerMinute / 2 / 60
	l.Sends = min(l.Sends, math.Floor(most*100)/100)
	l.Senders = plan.Writers(l.Sends, l.Crowd())
	people := l.Users - 2
	l.GroupRooms = min(l.GroupRooms, people/plan.GroupCallPeople)
	l.PairCalls = min(l.PairCalls, (people-plan.GroupCallPeople*l.GroupRooms)/2)
	return l
}

// rounded has three digits, so that a load can be read and said.
func rounded(x float64) float64 { return digits(x, math.Round) }

// roundedDown is for a load that must not be above a limit.
func roundedDown(x float64) float64 {
	return digits(x, func(x float64) float64 { return math.Floor(x + tiny) })
}

func digits(x float64, round func(float64) float64) float64 {
	if x <= 0 {
		return 0
	}
	unit := math.Pow(10, math.Floor(math.Log10(x))-2)
	if unit >= 1 {
		return round(x/unit) * unit
	}
	return round(x/unit) / math.Round(1/unit)
}
