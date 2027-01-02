// Package repair brings a program of the backend back that has stopped, under
// strict rules: one order at a time, at most one for each case, and never one that
// could lose data. What it decides follows only from what it is told, so a
// controller that starts again gets to the same state.
package repair

import (
	"context"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

// Kind is what has gone wrong. It decides what may be done.
type Kind string

// The kinds.
const (
	Overload    Kind = "overload"    // slow, full or busy: only less load helps
	Stopped     Kind = "stopped"     // a program that keeps no data
	Member      Kind = "member"      // one server of BookKeeper, Kafka or ZooKeeper
	Managed     Kind = "managed"     // nothing that may be started again here, such as a database that AWS looks after
	Unreachable Kind = "unreachable" // a machine that says nothing
	Danger      Kind = "danger"      // wrong data, a full disk, two masters, an unknown state
)

// Target is a program on a machine.
type Target struct {
	Host    string `json:"host"`
	Service string `json:"service"`
}

// Case is something that is wrong now.
type Case struct {
	Kind   Kind          `json:"kind"`
	Target Target        `json:"target"`
	Why    string        `json:"why"`
	Since  time.Duration `json:"since_ns"` // since the start of the traffic
	// Back says that the program has ended and may already run again.
	Back bool `json:"back,omitempty"`
}

// members are the clusters in which only one server may be away. The number is
// their place in the order: others need the first one.
var members = map[string]int{"zookeeper": 1, "kafka": 2, "bookie": 3}

// stateless are the programs that keep no data. The bridge stands between Chat and the
// bookies.
var stateless = []string{"gateway", "connection", "chat", "user", "group", "presence", "media", "notification", "call", "livekit", "coturn", "bridge"}

// Classify makes a case of what the monitor says. It is false for what is only a
// hint.
func Classify(i monitor.Incident, start time.Time) (Case, bool) {
	host, service := monitor.Program(i.Labels)
	c := Case{Kind: kindOf(service), Target: Target{Host: host, Service: service}, Why: i.String(), Since: i.From.Sub(start)}
	switch i.Rule {
	case "silent", "silent_other", "silent_database":
	case "restart":
		c.Back = true
	case "out_of_memory":
		if c.Back = true; service == "" { // the system has killed something: what, another rule says
			c.Kind = Overload
		}
	case "no_master":
		c.Kind, c.Target = Stopped, Target{Service: "chat"} // nobody knows which server it should be
	default:
		switch {
		case !i.Stop:
			return Case{}, false
		case i.Ceiling == search.Goal:
			c.Kind = Overload
		default: // two masters, a full disk, or a rule that nobody has thought of here
			c.Kind = Danger
		}
	}
	return c, true
}

func kindOf(service string) Kind {
	name := monitor.Kind(service)
	switch {
	case service == "":
		return Unreachable
	case members[name] > 0:
		return Member
	case slices.Contains(stateless, name):
		return Stopped
	}
	return Managed
}

// Document is one of the few things that an order can do.
type Document string

// The documents. Diagnose changes nothing.
const (
	Diagnose Document = "diagnose"
	Restart  Document = "restart"
)

// Order is one command for one program on one machine. The same token never does
// anything twice.
type Order struct {
	Token    string   `json:"token"`
	Document Document `json:"document"`
	Target   Target   `json:"target"`
}

// Status of an order.
type Status string

// The states of an order.
const (
	Running Status = "running"
	Done    Status = "done"
	Failed  Status = "failed"
	Unclear Status = "unclear" // nobody knows whether it has arrived
)

// Result is how an order went.
type Result struct {
	Token   string `json:"token"`
	Command string `json:"command,omitempty"` // its id at the operator
	Status  Status `json:"status"`
	Text    string `json:"text,omitempty"` // the end of what it has printed
}

// Operator carries out orders. SSM, Shell and the one for tests do it. Both calls
// return within seconds. Their result can always be used: an error only says more
// about it. The text of both is already clean.
type Operator interface {
	// Send starts an order once. After an unclear answer it must not be repeated:
	// Find says what has become of it.
	Send(ctx context.Context, o Order) (Result, error)
	Find(ctx context.Context, o Order) (Result, error)
}

// Input is what is known every ten seconds.
type Input struct {
	At    time.Duration              `json:"at_ns"` // since the start of the traffic
	Cases []Case                     `json:"cases,omitempty"`
	Up    map[string]monitor.Members `json:"up,omitempty"` // by cluster: how many servers answer
	Calm  bool                       `json:"calm"`         // the last ten seconds met all goals
	// Result is the last one that Send or Find has given since the input before.
	Result *Result `json:"result,omitempty"`
	// Stop says why nothing may be repaired any more, or "": wrong data, the time,
	// the money, numbers that are too old.
	Stop string `json:"stop,omitempty"`
}

// Decision is what follows.
type Decision struct {
	Order  *Order        `json:"order,omitempty"`   // write it down first, and then send it once
	Find   *Order        `json:"find,omitempty"`    // it was sent before: ask what has become of it
	Hold   string        `json:"hold,omitempty"`    // why the load must stay low for now
	GiveUp string        `json:"give_up,omitempty"` // why it will not get well: no more growth in this run
	Notes  []search.Note `json:"notes,omitempty"`
}

// Event is one line of repairs.jsonl.
type Event struct {
	Time    time.Time `json:"time"`
	Elapsed float64   `json:"elapsed_s"`
	What    string    `json:"what"`
	Why     string    `json:"why,omitempty"`
	Case    *Case     `json:"case,omitempty"`
	Order   *Order    `json:"order,omitempty"`
	Result  *Result   `json:"result,omitempty"`
}
