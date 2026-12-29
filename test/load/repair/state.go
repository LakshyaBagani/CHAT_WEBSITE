package repair

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

// The limits.
const (
	ownRestart  = 60 * time.Second // for Docker and ZooKeeper to do it themselves
	surely      = 20 * time.Second // a case is seen for so long before an order: a dead machine shows itself program by program
	rest        = 60 * time.Second // after a restart
	caseLimit   = 10 * time.Minute // for a case with everything
	needed      = 3 * time.Minute  // for a restart and the time after it: with less there is no point in it
	calmInputs  = 12               // in a row: two minutes
	gap         = 25 * time.Second // with more between two inputs they are not in a row
	mostStarts  = 2                // of one program in a run
	longestRun  = 24               // letters of its name in a token
	longestSign = 64               // letters of a token
)

// orderLimits are how long the end of an order may be unknown: a minute for the
// way, and what the command needs. Cassandra and Kafka get two minutes to end.
var orderLimits = map[Document]time.Duration{Diagnose: 3 * time.Minute, Restart: 5 * time.Minute}

// State is all that it knows. It is plain data, kept in the journal of the run.
// The same inputs always lead to the same state.
type State struct {
	Run    string         `json:"run,omitempty"` // makes the tokens of this run different from those of others
	At     time.Duration  `json:"at_ns"`         // of the last input
	Cases  []Open         `json:"cases,omitempty"`
	Order  *Order         `json:"order,omitempty"`   // the one that was sent and has not ended
	Sent   time.Duration  `json:"sent_ns,omitempty"` // when that was
	Orders int            `json:"orders,omitempty"`  // so many until now
	Starts map[string]int `json:"starts,omitempty"`  // orders to restart, by program
	Rest   time.Duration  `json:"rest_ns,omitempty"` // no order before this time
	Calm   int            `json:"calm,omitempty"`    // inputs in a row in which all was well
	Well   time.Duration  `json:"well_ns,omitempty"` // when the last cases were over
	Hold   string         `json:"hold,omitempty"`    // what it waits for
	GaveUp string         `json:"gave_up,omitempty"` // nothing is done after this
}

// Open is a case that is not over.
type Open struct {
	Case

	Seen      time.Duration `json:"seen_ns"`
	Diagnosed bool          `json:"diagnosed,omitempty"`
	Restarted bool          `json:"restarted,omitempty"`
}

// New is the state at the start of a run. The name must be different for each run,
// also on the same machines, because a machine does nothing for a token that it
// has seen before.
func New(run string) *State { return &State{Run: run} }

// String is the target in a sentence.
func (t Target) String() string {
	switch {
	case t.Service == "":
		return "the machine " + t.Host
	case t.Host == "":
		return t.Service
	}
	return t.Service + " on " + t.Host
}

// Next takes the next ten seconds.
func (s *State) Next(in Input) Decision {
	if s.GaveUp != "" {
		return Decision{GiveUp: s.GaveUp}
	}
	inRow := in.At > s.At && in.At-s.At <= gap
	s.At = max(s.At, in.At)
	if why := s.ends(in); why != "" {
		return s.giveUp(why)
	}
	var d Decision
	down := s.open(in, &d)
	if len(s.Cases) == 0 {
		return d
	}
	s.count(in, inRow, len(down) == 0)
	if s.Calm >= calmInputs {
		d.note("well again", fmt.Sprintf("all goals were met and all servers answered %d times in a row", calmInputs))
		s.Cases, s.Calm, s.Hold, s.Well = nil, 0, "", s.At
		return d
	}
	for _, c := range s.Cases {
		if s.At-c.Seen >= caseLimit {
			return s.giveUp(fmt.Sprintf("%s is not well after %.0f minutes", c.Target, caseLimit.Minutes()))
		}
	}
	hold, why := s.act(in, down, &d)
	if why != "" {
		return s.giveUp(why)
	}
	if hold != s.Hold {
		d.note("the load stays low", hold)
	}
	s.Hold, d.Hold = hold, hold
	return d
}

func (s *State) giveUp(why string) Decision {
	s.GaveUp, s.Hold, s.Calm = why, "", 0
	d := Decision{GiveUp: why}
	d.note("nothing is repaired any more", why)
	return d
}

func (d *Decision) note(what, why string) {
	d.Notes = append(d.Notes, search.Note{What: what, Why: why})
}

// ends says why there must be no more orders. It also takes the result of the last
// one.
func (s *State) ends(in Input) string {
	if in.Stop != "" {
		return in.Stop
	}
	for _, c := range in.Cases {
		if c.Kind == Danger {
			return c.Why
		}
	}
	if s.Order == nil {
		return ""
	}
	if r := in.Result; r != nil && r.Token == s.Order.Token {
		switch r.Status {
		case Done:
			s.done()
			return ""
		case Failed:
			return fmt.Sprintf("the order to %s %s has failed", s.Order.Document, s.Order.Target)
		}
	}
	if s.At-s.Sent >= orderLimits[s.Order.Document] {
		return fmt.Sprintf("nobody knows what has become of the order to %s %s", s.Order.Document, s.Order.Target)
	}
	return ""
}

func (s *State) done() {
	if s.Order.Document == Restart {
		s.Rest = s.At + rest
	}
	for i := range s.Cases {
		if c := &s.Cases[i]; c.Target == s.Order.Target && s.Order.Document == Diagnose {
			c.Diagnosed = true
		}
	}
	s.Order = nil
}

// open takes the cases that are new. It returns the targets that are away now.
func (s *State) open(in Input, d *Decision) map[Target]bool {
	down := map[Target]bool{}
	for _, c := range in.Cases {
		if c.Kind != Overload && !c.Back {
			down[c.Target] = true
		}
	}
	// Overload is no case here: the search lowers the load. And a rule says for two
	// minutes that a program has ended, also after the case is over.
	list := slices.DeleteFunc(slices.Clone(in.Cases), func(c Case) bool { return c.Kind == Overload || c.Back && c.Since < s.Well })
	slices.SortStableFunc(list, before) // those that explain others come first
	for _, c := range list {
		if !slices.ContainsFunc(s.Cases, func(o Open) bool { return o.explains(c, down) }) {
			s.Cases = append(s.Cases, Open{Case: c, Seen: s.At})
			d.note("something is wrong", c.Why)
		}
	}
	slices.SortStableFunc(s.Cases, func(a, b Open) int { return before(a.Case, b.Case) })
	return down
}

// explains reports whether c has the same cause as an open case.
func (o Open) explains(c Case, down map[Target]bool) bool {
	switch {
	case o.Target == c.Target:
		return true
	case o.Kind == Unreachable:
		return o.Target.Host == c.Target.Host && down[o.Target]
	case o.Kind == Managed && c.Kind == Managed:
		return o.Target.Service == c.Target.Service
	}
	// A shard without a master: Chat or ZooKeeper is the cause.
	name := monitor.Kind(o.Target.Service)
	return c.Kind == Stopped && c.Target.Host == "" && (name == "chat" || name == "zookeeper")
}

// before sorts cases: first the one that others depend on.
func before(a, b Case) int {
	return cmp.Or(place(a)-place(b), cmp.Compare(a.Since, b.Since), strings.Compare(a.Target.Host, b.Target.Host), strings.Compare(a.Target.Service, b.Target.Service))
}

func place(c Case) int {
	switch {
	case c.Kind == Unreachable:
		return 0
	case c.Kind == Member:
		return members[monitor.Kind(c.Target.Service)]
	case c.Kind == Managed:
		return 4
	case c.Target.Host == "": // nothing can be done for it, and it must not stop others
		return 7
	case monitor.Kind(c.Target.Service) == "gateway":
		return 6
	}
	return 5
}

// count counts the calm inputs. What is not known is not calm.
func (s *State) count(in Input, inRow, noneAway bool) {
	all := in.Calm && noneAway && s.Order == nil && len(in.Up) > 0
	for _, m := range in.Up {
		all = all && m.Up == m.All
	}
	switch {
	case !all:
		s.Calm = 0
	case !inRow:
		s.Calm = 1
	default:
		s.Calm++
	}
}

// act gives at most one order. It returns what it waits for, or why it must give
// up.
func (s *State) act(in Input, down map[Target]bool, d *Decision) (hold, end string) {
	if s.Order != nil {
		d.Find = s.Order
		return s.waits(), ""
	}
	away := slices.DeleteFunc(slices.Clone(s.Cases), func(c Open) bool { return !down[c.Target] })
	if len(away) == 0 {
		return "everything must be well for two minutes", ""
	}
	if i := slices.IndexFunc(away, func(c Open) bool { return c.Restarted }); i >= 0 {
		return fmt.Sprintf("%s was started again and does not answer yet", away[i].Target), ""
	}
	c := away[0] // the others wait until it answers
	switch {
	case c.Kind != Stopped && c.Kind != Member || c.Target.Host == "":
		return fmt.Sprintf("%s must come back by itself", c.Target), ""
	case s.At < max(c.Since+ownRestart, c.Seen+surely):
		return fmt.Sprintf("%s can still start again by itself", c.Target), ""
	case s.At < s.Rest:
		return "there is a pause after a restart", ""
	case c.Kind == Member && !othersAnswer(in.Up, c.Target):
		return fmt.Sprintf("%s must come back by itself, because it is not sure that all others answer", c.Target), ""
	case s.Starts[c.Target.String()] >= mostStarts:
		return "", fmt.Sprintf("%s was already started again %d times", c.Target, mostStarts)
	case s.At+needed > c.Seen+caseLimit:
		return "", fmt.Sprintf("there is no time left to start %s again", c.Target)
	}
	if c.Diagnosed {
		s.send(Restart, c.Target)
	} else {
		s.send(Diagnose, c.Target)
	}
	d.Order = s.Order
	return s.waits(), ""
}

func (s *State) waits() string {
	return fmt.Sprintf("the order to %s %s has not ended", s.Order.Document, s.Order.Target)
}

// othersAnswer reports whether only this server of its cluster is away. What is
// not known is not so.
func othersAnswer(up map[string]monitor.Members, t Target) bool {
	m, ok := up[monitor.Kind(t.Service)]
	return ok && m.Up == m.All-1
}

func (s *State) send(document Document, t Target) {
	s.Orders++
	s.Order, s.Sent = &Order{Token: s.token(document, t), Document: document, Target: t}, s.At
	if document != Restart {
		return
	}
	if s.Starts == nil {
		s.Starts = map[string]int{}
	}
	s.Starts[t.String()]++
	for i := range s.Cases {
		if c := &s.Cases[i]; c.Target == t {
			c.Restarted = true
		}
	}
}

var notInToken = regexp.MustCompile(`[^a-z0-9]+`)

// token is different for each order. People can read in it what the order is.
func (s *State) token(document Document, t Target) string {
	run := notInToken.ReplaceAllString(strings.ToLower(s.Run), "-")
	text := fmt.Sprintf("%s-%d-%s-%s-%s", run[:min(len(run), longestRun)], s.Orders, document, t.Host, t.Service)
	text = strings.Trim(notInToken.ReplaceAllString(strings.ToLower(text), "-"), "-")
	return text[:min(len(text), longestSign)]
}
