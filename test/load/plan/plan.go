// Package plan says how much load there is at each moment. It opens no
// connections: everything here can be tried out in a second.
package plan

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Level is an amount of load.
type Level struct {
	Users int `json:"users"`
	// Active is how many of the users write, get messages and do everything else.
	// The others are only connected. Zero: all users.
	Active     int     `json:"active,omitempty"`
	Senders    int     `json:"senders"`
	Sends      float64 `json:"sends_per_s"`
	PairCalls  int     `json:"pair_calls"`
	GroupRooms int     `json:"group_rooms"`
}

// Crowd is how many users take part in more than being connected.
func (l Level) Crowd() int {
	if l.Active == 0 {
		return l.Users
	}
	return min(l.Active, l.Users)
}

// Drill is something special that happens during a stage.
type Drill string

// The drills.
const (
	NoDrill   Drill = ""
	Skew      Drill = "skew"      // a few users and groups get most of the traffic
	Reconnect Drill = "reconnect" // many phones lose their connection at once
	Pause     Drill = "pause"     // an operator pauses a Chat master
)

// Curve is the shape of a ramp.
type Curve string

// The curves.
const (
	Linear      Curve = ""
	Exponential Curve = "exponential" // grows by the same factor in each second
)

// Check says which part of a stage must meet the goals.
type Check string

// The checks.
const (
	CheckHold Check = ""     // the whole hold
	CheckLate Check = "late" // the second half: the backend may need time to recover
	CheckNone Check = "none" // nothing: a burst is only watched
)

// Phase is a part of a run that looks for more than one limit.
type Phase string

// The phases, in their order.
const (
	NoPhase     Phase = ""
	Rising      Phase = "waves"       // everything grows together, with bursts and valleys
	Reference   Phase = "reference"   // the load that all limits are compared with
	Throughput  Phase = "throughput"  // only the messages grow
	Connections Phase = "connections" // only the connected users grow
	Combined    Phase = "combined"    // everything grows together, as far as each limit allows
	Recovery    Phase = "recovery"    // back to the first two users

	// Only a search with a fixed crowd has these. They come after Throughput.
	Confirmed Phase = "confirm" // the highest healthy rate for longer
	Bursts    Phase = "bursts"  // sudden messages from the reference load
	Faults    Phase = "faults"  // things that are broken on purpose
)

// Stage goes from the level before it to its own, and then holds it.
type Stage struct {
	Name  string        `json:"name"`
	Level Level         `json:"level"`
	Ramp  time.Duration `json:"ramp"`
	Hold  time.Duration `json:"hold"`
	Curve Curve         `json:"curve,omitempty"`
	Drill Drill         `json:"drill,omitempty"`
	Check Check         `json:"check,omitempty"`
	// Wave is the number of the wave in the break test, from 1. The checks of a
	// wave ask whether the backend broke, not whether it met all goals.
	Wave int `json:"wave,omitempty"`
	// Chained stages follow the one before without a check. This is how a burst
	// always ends in time.
	Chained bool `json:"chained,omitempty"`
	// Descent stages are used to end the run, also after a failed check.
	Descent bool `json:"descent,omitempty"`

	// Fault is the program of the backend of which one is started again in this
	// stage, on purpose.
	Fault string `json:"fault,omitempty"`

	// Fine is by how much a search grows the messages near the limit. Only its
	// reference has it.
	Fine float64 `json:"fine,omitempty"`

	Phase Phase `json:"phase,omitempty"`
	// Row is the number of the stage in the table of the agreed plan. Zero: the
	// search has added it.
	Row     int    `json:"row,omitempty"`
	Purpose string `json:"purpose,omitempty"`
}

// Length is the time of the whole stage.
func (s Stage) Length() time.Duration { return s.Ramp + s.Hold }

// Named reports whether the name of a stage ends with a word. The second stage with
// the same name has a number behind it.
func Named(name, what string) bool {
	if i := strings.LastIndex(name, "_"); i > 0 {
		if _, err := strconv.Atoi(name[i+1:]); err == nil {
			name = name[:i]
		}
	}
	return strings.HasSuffix(name, what)
}

// Timeline is a list of stages from the first second to the last.
type Timeline []Stage

// Length is the time of all stages.
func (t Timeline) Length() (sum time.Duration) {
	for _, s := range t {
		sum += s.Length()
	}
	return sum
}

// Probe is the traffic of the first two users. They write one message every
// five seconds from the first minute to the last.
const Probe = 0.2

// At is the level at a time after the start of the stage. before is the level
// of the stage before.
func (s Stage) At(before Level, after time.Duration) Level {
	if s.Ramp <= 0 || after >= s.Ramp {
		return s.Level
	}
	f := max(0, float64(after)/float64(s.Ramp))
	mix := func(a, b int) int { return int(math.Round(s.Curve.between(float64(a), float64(b), f))) }
	l := Level{
		Users:      mix(before.Users, s.Level.Users),
		Active:     mix(before.Crowd(), s.Level.Crowd()),
		Senders:    mix(before.Senders, s.Level.Senders),
		Sends:      s.Curve.between(before.Sends, s.Level.Sends, f),
		PairCalls:  mix(before.PairCalls, s.Level.PairCalls),
		GroupRooms: mix(before.GroupRooms, s.Level.GroupRooms),
	}
	if l.Active >= l.Users {
		l.Active = 0
	}
	l.Senders = min(l.Senders, l.Crowd())
	return l
}

// between is the value after the part f of a ramp from a to b.
func (c Curve) between(a, b, f float64) float64 {
	if c.bent(a, b) {
		return a * math.Pow(b/a, f)
	}
	return a + (b-a)*f
}

// bent is false where an exponential curve does not exist or is a line anyway.
func (c Curve) bent(a, b float64) bool {
	return c == Exponential && a > 0 && b > 0 && math.Abs(math.Log(b/a)) > 1e-9
}

// area is the sum below the curve of the messages, for the first t seconds of
// the ramp.
func (s Stage) area(before Level, t float64) float64 {
	a, b, ramp := before.Sends, s.Level.Sends, s.Ramp.Seconds()
	switch {
	case ramp == 0:
		return 0
	case s.Curve.bent(a, b):
		k := math.Log(b/a) / ramp
		return a * math.Expm1(k*t) / k
	default:
		return a*t + (b-a)*t*t/(2*ramp)
	}
}

// Sent is how many messages are planned from the start of the stage until a
// time after it.
func (s Stage) Sent(before Level, after time.Duration) float64 {
	after = min(max(after, 0), s.Length())
	t, ramp := after.Seconds(), s.Ramp.Seconds()
	if t < ramp {
		return s.area(before, t)
	}
	return s.area(before, ramp) + s.Level.Sends*(t-ramp)
}

// When is the time after the start of the stage at which n messages are sent:
// the opposite of Sent. It is false if the stage ends before.
func (s Stage) When(before Level, n float64) (time.Duration, bool) {
	ramp := s.Ramp.Seconds()
	inRamp := s.area(before, ramp)
	var t float64
	switch {
	case n < 0 || n >= s.Sent(before, s.Length()):
		return 0, false
	case n < inRamp && s.Curve.bent(before.Sends, s.Level.Sends):
		k := math.Log(s.Level.Sends/before.Sends) / ramp
		t = math.Log1p(n*k/before.Sends) / k
	case n < inRamp:
		// before*t + slope*t*t/2 = n, written so that slope 0 is no problem.
		slope := (s.Level.Sends - before.Sends) / ramp
		root := math.Sqrt(max(0, before.Sends*before.Sends+2*slope*n))
		t = 2 * n / (before.Sends + root)
	default:
		t = ramp + (n-inRamp)/s.Level.Sends
	}
	return time.Duration(t * float64(time.Second)), true
}

// Messages is how many messages the timeline plans.
func (t Timeline) Messages() float64 {
	var sum float64
	var before Level
	for i, s := range t {
		if i == 0 {
			before = s.Level
		}
		sum += s.Sent(before, s.Length())
		before = s.Level
	}
	return sum
}

// The limits that every plan must keep.
const (
	MessagesPerMinute = 60 // of one user; Connection refuses more
	GroupCallPeople   = 5
	perSenderInWaves  = 45
)

// Check finds plans that cannot work.
func (t Timeline) Check() error {
	if len(t) == 0 {
		return errors.New("the plan is empty")
	}
	var problems []error
	for _, s := range t {
		l := s.Level
		bad := func(format string, args ...any) {
			problems = append(problems, fmt.Errorf("stage %s: %s", s.Name, fmt.Sprintf(format, args...)))
		}
		if s.Ramp < 0 || s.Hold < 0 || s.Length() == 0 {
			bad("it has no length")
		}
		if l.Users < 2 || l.Senders < 1 || l.Senders > l.Users {
			bad("%d users and %d senders", l.Users, l.Senders)
		}
		if l.Sends < Probe {
			bad("fewer messages than the first two users write")
		}
		if people := 2*l.PairCalls + GroupCallPeople*l.GroupRooms; people > l.Users {
			bad("%d people in calls, but only %d users", people, l.Users)
		}
		allowed := MessagesPerMinute / 2.0
		if s.Wave > 0 {
			allowed = perSenderInWaves
		}
		if perMinute := l.Sends / float64(l.Senders) * 60; perMinute > allowed+1e-6 {
			bad("%.1f messages a minute for each sender, more than %.0f", perMinute, allowed)
		}
		if l.Sends > 0 && s.Drill == Skew && l.Users < 100 {
			bad("too few users for the skew drill")
		}
	}
	if t[0].Chained {
		problems = append(problems, errors.New("the first stage cannot be chained"))
	}
	return errors.Join(problems...)
}

// Peak is the highest value of each part of the plan. The workers and accounts
// must be enough for it.
func (t Timeline) Peak() (peak Level) {
	for _, s := range t {
		peak.Users = max(peak.Users, s.Level.Users)
		peak.Senders = max(peak.Senders, s.Level.Senders)
		peak.Sends = max(peak.Sends, s.Level.Sends)
		peak.PairCalls = max(peak.PairCalls, s.Level.PairCalls)
		peak.GroupRooms = max(peak.GroupRooms, s.Level.GroupRooms)
	}
	return peak
}

// DescentFrom is where to go on after stage i has failed its check: the first
// later stage that belongs to the end and has no more load.
func (t Timeline) DescentFrom(i int) int {
	for j := i + 1; j < len(t); j++ {
		if t[j].Descent && t[j].Drill == NoDrill && t[j].Wave == 0 && t[j].Level.Users <= t[i].Level.Users && t[j].Level.Sends <= t[i].Level.Sends {
			return j
		}
	}
	return len(t)
}

// Clone copies the timeline.
func (t Timeline) Clone() Timeline { return slices.Clone(t) }
