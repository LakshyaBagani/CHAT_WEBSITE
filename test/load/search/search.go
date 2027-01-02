// Package search decides what comes next in a run that looks for more than one
// limit: first everything grows together, then only the messages, then only the
// connections, then everything together again. It opens no connections and reads
// no clock, so each way through a run can be tried out in a second.
package search

import (
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// Health is how a stage went.
type Health string

// The kinds of health.
const (
	Healthy  Health = "healthy"
	Missed   Health = "missed"   // the load was as planned, and the backend missed a goal
	Invalid  Health = "invalid"  // the load tool could not do its part, so this says nothing about the backend
	Critical Health = "critical" // wrong data, or a danger: there must be no more load
)

// Ceiling is what has ended the growth of an axis.
type Ceiling string

// The ceilings. Only the first two are limits of the backend.
const (
	Goal    Ceiling = "goal"      // a goal was missed, but the backend still worked
	Down    Ceiling = "down"      // a part of the backend did not work any more
	Setting Ceiling = "setting"   // a configured limit, such as the connections of one server
	Tool    Ceiling = "load tool" // the workers can do no more
	Money   Ceiling = "money"
	Clock   Ceiling = "time"
	Safety  Ceiling = "safety" // disk space, waiting work, or numbers that are too old
	Top     Ceiling = "top"    // the highest planned load was healthy: the limit was not reached
)

// Outcome is what a stage has shown.
type Outcome struct {
	Index   int        // of the stage in the run
	Stage   plan.Stage // as it was placed
	Level   plan.Level // at its end; lower than planned if it was ended early
	Health  Health
	Ceiling Ceiling // if it is not healthy
	Why     string
	From    time.Duration // since the start of the traffic
	To      time.Duration
}

// Room is how much load is allowed now. It is asked again before each step.
type Room struct {
	Users int     // connections that the servers and the workers still take; 0: no limit is known
	Sends float64 // messages a second that the workers can write; 0: no limit is known
	Calls int     // of two people; 0: no limit is known
	// Hold says why the load must stay as it is for now, or "": something is being
	// repaired. That is no failure.
	Hold string
	// Full says why nothing may grow any more, or "": the money, the disks, the
	// work that waits, or numbers that are too old. What is there may go on.
	Full    string
	Ceiling Ceiling // that belongs to Full
	// Broken is the last time in which something was broken, until now or until it was
	// repaired. A failure in it says little about the load.
	Broken Span
}

// Span is a time since the start of the traffic. An empty one is none.
type Span struct{ From, To time.Duration }

// Step is what the run does next. It is over when there are no stages.
type Step struct {
	Stages []plan.Stage // the later ones follow without a decision between them
	Notes  []Note
}

// Note is a decision, for the log of the run.
type Note struct {
	What string `json:"what"`
	Why  string `json:"why"`
}

// Axis is what one part of the search has found.
type Axis struct {
	Phase plan.Phase `json:"phase"`
	// Fixed is what did not change. A smaller crowd than planned is named in Label.
	Fixed plan.Level `json:"fixed"`
	// Step is by how much the load grew after the first failure, near the limit.
	Step    plan.Level `json:"step,omitzero"`
	Label   string     `json:"label,omitempty"`
	Best    *Point     `json:"best,omitempty"`   // the highest healthy load
	Held    *Point     `json:"held,omitempty"`   // the healthy load that was held for the longest time
	Burst   *Point     `json:"burst,omitempty"`  // the short burst, together with the time after it
	Coarse  *Point     `json:"coarse,omitempty"` // the first load of the plan that was not healthy
	Failed  *Point     `json:"failed,omitempty"` // the lowest load that was not healthy
	Ceiling Ceiling    `json:"ceiling,omitempty"`
	// Incomplete says why the best load was not held for long enough to count as
	// confirmed, or "".
	Incomplete string `json:"incomplete,omitempty"`
	// Class is only known in the search with a fixed crowd.
	Class   Class  `json:"class,omitempty"`
	Skipped []Skip `json:"skipped,omitempty"`
}

// Point is a load and how it went.
type Point struct {
	Level   plan.Level `json:"level"`
	Stages  []int      `json:"stages"`  // numbers of the stages in the run
	Seconds float64    `json:"seconds"` // for which it was held
	Health  Health     `json:"health"`
	Why     string     `json:"why,omitempty"`
	// Later is where a healthy load was not healthy any more, in a later phase.
	Later string `json:"later,omitempty"`
}

// Skip is a row of the plan that was not run.
type Skip struct {
	Row   int        `json:"row"`
	Level plan.Level `json:"level"`
	Why   string     `json:"why"`
}
