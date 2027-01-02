package control

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

const (
	strikeMost = 60 * time.Second // after the start of its stage: later, the judged part would begin too early
	strikeSeen = 5 * time.Minute  // for so long, the alarm about the restart itself is our own work
)

// strike is a program that is started again on purpose. It is written down before
// the order is sent, and it is never repeated: not after an unclear answer, and not
// by another controller. A stage without one that is done has shown nothing.
type strike struct {
	Stage  int           `json:"stage"`
	At     time.Duration `json:"at_ns"`
	Order  repair.Order  `json:"order"`
	Status repair.Status `json:"status,omitempty"` // "" before anybody has answered
}

// over reports whether the operator will say nothing new.
func (s strike) over() bool { return s.Status == repair.Done || s.Status == repair.Failed }

// strike says whether something is to be broken now. While something is repaired, or
// while a server is away, nothing more is broken.
func (r *run) strike(d repair.Decision) (o repair.Order, ok bool) {
	at := r.elapsed()
	r.mu.Lock()
	q := r.quest
	if len(r.placed) == 0 || d.Order != nil || d.Hold != "" || d.GiveUp != "" || q.lame != "" || r.urgent != "" || q.poor != "" {
		r.mu.Unlock()
		return o, false
	}
	s := r.stageAt(at)
	began := s.Start.Sub(r.start)
	target, known := r.Breakable[s.Stage.Fault]
	m, all := q.state.Up[s.Stage.Fault], true
	for _, x := range q.state.Up {
		all = all && x.Up == x.All
	}
	ready := s.Stage.Fault != "" && known && at >= began && at < began+strikeMost && !shortened(s) &&
		m.All > 1 && all && q.struck(s.Index) == nil
	r.mu.Unlock()
	if !ready {
		return o, false
	}
	x := strike{Stage: s.Index, At: at, Order: repair.Order{
		Token: fmt.Sprintf("fault-%d-%s-%d", r.manifest.Run, r.start.UTC().Format("0102150405"), s.Index), Document: repair.Restart, Target: target,
	}}
	if r.keep(entry{Struck: &x}) != nil {
		return o, false // nobody could know later that it was sent
	}
	r.mu.Lock()
	q.strikes = append(q.strikes, x)
	r.mu.Unlock()
	r.event(repair.Event{What: "it is broken on purpose", Why: fmt.Sprintf("%s: %s", s.Stage.Name, target), Order: &x.Order})
	return x.Order, true
}

// struck is the strike of a stage, or nil. It needs the mu of the run.
func (q *quest) struck(stage int) *strike {
	i := slices.IndexFunc(q.strikes, func(s strike) bool { return s.Stage == stage })
	if i < 0 {
		return nil
	}
	return &q.strikes[i]
}

// open is the order of a strike whose end nobody knows yet, or nil. One that was
// written down and perhaps never sent is only looked up.
func (r *run) open() *repair.Order {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n := len(r.quest.strikes); n > 0 {
		if s := r.quest.strikes[n-1]; !s.over() && r.elapsed()-s.At < strikeSeen {
			return &s.Order
		}
	}
	return nil
}

// landed takes the answer to a strike. It is false if the answer belongs to
// something else.
func (r *run) landed(res repair.Result) bool {
	r.mu.Lock()
	i := slices.IndexFunc(r.quest.strikes, func(s strike) bool { return s.Order.Token == res.Token })
	if i < 0 {
		r.mu.Unlock()
		return false
	}
	s := r.quest.strikes[i]
	r.mu.Unlock()
	if s.over() || s.Status == res.Status {
		return true
	}
	s.Status = res.Status
	_ = r.keep(entry{Struck: &s}) // the run ends if it cannot be kept
	r.mu.Lock()
	r.quest.strikes[i] = s
	r.mu.Unlock()
	return true
}

// hit takes over a strike from the journal.
func (q *quest) hit(s strike) {
	if old := q.struck(s.Stage); old != nil {
		*old = s
		return
	}
	q.strikes = append(q.strikes, s)
}

// ours reports whether an alarm is only the restart that was ordered. That the
// program does not answer afterwards is not. It needs mu.
func (r *run) ours(i monitor.Incident) bool {
	if i.Rule != "restart" {
		return false
	}
	host, service := monitor.Program(i.Labels)
	at := i.From.Sub(r.start)
	return slices.ContainsFunc(r.quest.strikes, func(s strike) bool {
		return s.Order.Target == repair.Target{Host: host, Service: service} && at >= s.At && at < s.At+strikeSeen
	})
}

// unbroken says why a stage in which something should be broken shows nothing, or
// "". It needs mu.
func (r *run) unbroken(s step) string {
	if s.Stage.Fault == "" {
		return ""
	}
	x := r.quest.struck(s.Index)
	switch {
	case x == nil:
		return "nothing was broken: " + cmp.Or(r.quest.lame, r.quest.hold, "a server of "+s.Stage.Fault+" was away, or nobody could give the order")
	case x.Status != repair.Done:
		return fmt.Sprintf("nobody knows that %s was started again: the order is %s", x.Order.Target, cmp.Or(x.Status, repair.Unclear))
	}
	return ""
}

// breakable refuses a plan in which something is broken that nobody can break.
func breakable(t plan.Timeline, o Options) error {
	for _, s := range t {
		if s.Fault == "" {
			continue
		}
		if o.Operator == nil {
			return fmt.Errorf("the plan breaks %s on purpose, and there is no operator who could do it", s.Fault)
		}
		if _, ok := o.Breakable[s.Fault]; !ok {
			return fmt.Errorf("the plan breaks %s on purpose, and the operator may not start that again", s.Fault)
		}
	}
	return nil
}

// weighStrike makes a stage useless in which nothing was broken.
func (g *grade) weighStrike(why string) {
	if why != "" && rank(search.Invalid, search.Tool) > rank(g.health, g.ceiling) {
		g.health, g.ceiling, g.Why = search.Invalid, search.Tool, why
	}
}
