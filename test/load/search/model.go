package search

import (
	"fmt"
	"math"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// Model is a backend of a few numbers. It is for tests, and to see beforehand
// which way a run would go. It measures nothing.
type Model struct {
	Sends float64 // the most messages a second; 0: any number
	Users int     // the most connected users; 0: any number
	// PerUser is what a connected user costs, in messages a second. A user who
	// also takes part costs PerActive more.
	PerUser   float64
	PerActive float64
	// Notice is how long the controller needs to end a stage that is not healthy.
	// Zero: each stage goes on to its end.
	Notice time.Duration
	// Waits: what is more than Sends is done later, and until then nothing is healthy.
	Waits bool
	Room  Room // all the time
	// Extra is how much longer than the plan the load may last.
	Extra   time.Duration
	Repairs []Repair
}

// Repair is a time in which a part of the backend does not work, or is only just
// back.
type Repair struct {
	At, For time.Duration
	// Late: the stage has already ended because of it when somebody begins to repair.
	Late bool
}

// begins is when it is known that something is being repaired.
func (r Repair) begins() time.Duration {
	if r.Late {
		return r.At + noticedAfter + 10*time.Second
	}
	return r.At
}

// noticedAfter is how long the controller needs to end a stage because of it.
const noticedAfter = 30 * time.Second

// room is what is allowed at a time.
func (m Model) room(at time.Duration) Room {
	room := m.Room
	for _, r := range m.Repairs {
		if at < r.begins() {
			continue
		}
		room.Broken = Span{From: r.At, To: min(at, r.At+r.For)}
		if at < r.At+r.For {
			room.Hold = "a program has ended and is started again"
		}
	}
	return room
}

// Healthy reports whether the backend can take a load.
func (m Model) Healthy(l plan.Level) bool { return m.Trouble(l) == "" }

// Trouble says why it cannot, or "".
func (m Model) Trouble(l plan.Level) string {
	cost := m.cost(l)
	switch {
	case m.Users > 0 && l.Users > m.Users:
		return fmt.Sprintf("more than %s users", number(float64(m.Users)))
	case m.Sends > 0 && cost > m.Sends*(1+tiny):
		return fmt.Sprintf("more than %s messages/s", number(m.Sends))
	default:
		return ""
	}
}

func (m Model) cost(l plan.Level) float64 {
	return l.Sends + m.PerUser*float64(l.Users) + m.PerActive*float64(l.Crowd())
}

// Outcome is how a stage would go. If something breaks, it is ended early, except
// on the way back to the first two users.
func (m Model) Outcome(i int, s plan.Stage, before plan.Level, from time.Duration) Outcome {
	return m.outcome(i, s, before, from, new(float64))
}

// outcome also knows how many messages wait.
func (m Model) outcome(i int, s plan.Stage, before plan.Level, from time.Duration, waiting *float64) Outcome {
	o := m.load(i, s, before, from, waiting)
	for _, r := range m.Repairs {
		if end := r.At + noticedAfter; s.Phase != plan.Recovery && r.At >= o.From && r.At < o.To {
			o.To = min(o.To, end)
			o.Level, o.Health, o.Ceiling, o.Why = s.At(before, o.To-from), Missed, Down, "a program has ended"
		}
	}
	return o
}

// load is how a stage would go if nothing breaks.
func (m Model) load(i int, s plan.Stage, before plan.Level, from time.Duration, waiting *float64) Outcome {
	o := Outcome{Index: i, Stage: s, Level: s.Level, Health: Healthy, From: from, To: from + s.Length()}
	const step = time.Second
	judged := time.Duration(0)
	if s.Check == plan.CheckLate {
		judged = s.Ramp + s.Hold/2
	}
	for at := time.Duration(0); at <= o.To-from; at += step {
		why := m.Trouble(s.At(before, at))
		if m.Waits && m.Sends > 0 && at > 0 {
			*waiting = max(*waiting+(m.cost(s.At(before, at))-m.Sends)*step.Seconds(), 0)
			if why == "" && *waiting > 0 {
				why = number(math.Ceil(*waiting)) + " messages still wait"
			}
		}
		if why == "" || at < judged || o.Health != Healthy {
			continue
		}
		o.Health, o.Ceiling, o.Why = Missed, Goal, why
		if end := at + m.Notice; m.Notice > 0 && s.Check == plan.CheckHold && end < s.Length() {
			o.To, o.Level = from+end, s.At(before, end)
		}
	}
	return o
}

// Ran is a stage of a way, and when it ran.
type Ran struct {
	Outcome

	Before plan.Level
	// Excused: the search says that the load was not the reason.
	Excused bool
}

// Told is a decision, and when it was made.
type Told struct {
	Note

	At time.Duration
}

// Way is a whole run.
type Way struct {
	Ran   []Ran
	Notes []Told
	Axes  []Axis
}

// excuse keeps what the search has excused.
func (w Way) excuse(s Strategy) {
	for i := range w.Ran {
		w.Ran[i].Excused = s.trials()[i].excused || s.trials()[i].standing != counts
	}
}

// Length is when the way ends.
func (w Way) Length() time.Duration {
	if len(w.Ran) == 0 {
		return 0
	}
	return w.Ran[len(w.Ran)-1].To
}

// Timeline are the stages as they ran.
func (w Way) Timeline() (t plan.Timeline) {
	for _, r := range w.Ran {
		s := r.Stage
		if short := s.Length() - (r.To - r.From); short > 0 {
			hold := min(short, s.Hold)
			s.Hold, s.Ramp, s.Level = s.Hold-hold, s.Ramp-(short-hold), r.Level
		}
		t = append(t, s)
	}
	return t
}

// Try goes the way that the search would go with this backend.
func (m Model) Try(t plan.Timeline) Way {
	waiting := new(float64)
	return try(t, m.Extra, m.room, func(i int, s plan.Stage, before plan.Level, from time.Duration) Outcome {
		return m.outcome(i, s, before, from, waiting)
	})
}

// try plays a run. Like the controller, it forgets the stages behind one that was
// ended early.
func try(t plan.Timeline, extra time.Duration, room func(time.Duration) Room, judge func(int, plan.Stage, plan.Level, time.Duration) Outcome) (w Way) {
	s := For(t, extra)
	var now time.Duration
	var news []Outcome
	for {
		step := s.Next(now, news, room(now))
		for _, n := range step.Notes {
			w.Notes = append(w.Notes, Told{n, now})
		}
		if len(step.Stages) == 0 {
			w.Axes = s.Axes()
			w.excuse(s)
			return w
		}
		news = nil
		for _, x := range step.Stages {
			before := x.Level
			if n := len(w.Ran); n > 0 {
				before = w.Ran[n-1].Level
			}
			o := judge(len(w.Ran), x, before, now)
			w.Ran, news, now = append(w.Ran, Ran{Outcome: o, Before: before}), append(news, o), o.To
			if o.To-o.From < x.Length() {
				break
			}
		}
	}
}
