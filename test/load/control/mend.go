package control

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

const (
	orderMost = 30 * time.Second // for one call of the operator, which returns within seconds
	freshCalm = 3                // windows: older ones do not say how it is now
)

// RepairLine is a line of RepairsFile.
type RepairLine struct {
	repair.Event

	Operator string `json:"operator,omitempty"` // who carries out the orders
}

// mend asks every ten seconds what is to be repaired. An order goes out
// at once, and nothing is looked up while a call is on its way.
func (r *run) mend(ctx context.Context) {
	answers, busy := make(chan repair.Result, 1), 0 // so many calls are on their way
	call := func(ask func(context.Context, repair.Order) (repair.Result, error), o repair.Order) {
		busy++
		go func() {
			ctx, cancel := context.WithTimeout(ctx, orderMost)
			defer cancel()
			res, err := ask(ctx, o)
			if err != nil {
				res.Text = cmp.Or(res.Text, err.Error())
			}
			// Whatever is not said clearly is looked up later.
			res.Token, res.Status = o.Token, cmp.Or(res.Status, repair.Unclear)
			answers <- res
		}()
	}
	var last *repair.Result // that nobody has been told yet
	take := func(a repair.Result) {
		if busy--; r.landed(a) { // the mender does not need to know it
			r.answered(a)
			return
		}
		last = &a
	}
	defer func() {
		for busy > 0 { // they end with ctx
			take(<-answers)
		}
		if last != nil {
			r.answered(*last)
		}
	}()
	every := time.NewTicker(r.pace.mend)
	defer every.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case a := <-answers:
			take(a)
			continue
		case <-every.C:
		}
		in, ok := r.symptoms()
		if !ok {
			continue
		}
		in.Result, last = last, nil
		d := r.treat(in)
		if d.Order != nil {
			call(r.Operator.Send, *d.Order)
			continue
		}
		if busy > 0 {
			continue
		}
		if d.Find != nil {
			call(r.Operator.Find, *d.Find)
		} else if o, ok := r.strike(d); ok {
			call(r.Operator.Send, o)
		} else if o := r.open(); o != nil {
			call(r.Operator.Find, *o)
		}
	}
}

// symptoms is what is known now. It is false if nothing can be decided: the load
// has ended, or the numbers are too old. Then an order that is on its way stays
// open.
func (r *run) symptoms() (in repair.Input, ok bool) {
	calm := r.calm()
	r.mu.Lock()
	defer r.mu.Unlock()
	q, now := r.quest, time.Now()
	if q.idle || r.old(now) != "" {
		return in, false
	}
	in = repair.Input{At: now.Sub(r.start), Up: q.state.Up, Calm: calm, Stop: cmp.Or(r.urgent, q.poor, late(now, r.End, r.recovery()))}
	for _, i := range q.state.Open {
		if r.ours(i) {
			continue
		}
		if c, ok := repair.Classify(i, r.start); ok {
			in.Cases = append(in.Cases, c)
		}
	}
	// Only a repair that has begun can be stopped.
	return in, in.Stop == "" || q.hold != ""
}

// treat asks what follows, and writes it down before it takes effect.
func (r *run) treat(in repair.Input) repair.Decision {
	q := r.quest
	d := q.mending.Next(in) // only one goroutine uses it
	r.mu.Lock()
	hold, lame := q.hold, q.lame
	r.mu.Unlock()
	e := entry{Repair: &repaired{in, d}}
	if d.Order == nil && d.Hold == hold && (d.GiveUp == "" || lame != "") {
		r.jot(e)
	} else if r.keep(e) != nil {
		return repair.Decision{} // nobody could know later that it was sent
	}
	r.mu.Lock()
	q.treated(in, d)
	r.mu.Unlock()

	if in.Result != nil {
		r.answered(*in.Result)
	}
	for _, n := range d.Notes {
		x := repair.Event{What: n.What, Why: n.Why}
		if i := slices.IndexFunc(in.Cases, func(c repair.Case) bool { return c.Why == n.Why }); i >= 0 {
			x.Case = &in.Cases[i]
		}
		r.event(x)
	}
	if d.Hold == "" && hold != "" && d.GiveUp == "" {
		r.event(repair.Event{What: "the load may grow again"})
	}
	if d.GiveUp != "" && lame == "" {
		r.event(repair.Event{What: "the repair was given up", Why: d.GiveUp})
	}
	if d.Order != nil {
		r.event(repair.Event{What: "an order is sent", Why: fmt.Sprintf("%s %s", d.Order.Document, d.Order.Target), Order: d.Order})
	}
	return d
}

// treated keeps what was decided. It needs the mu of the run.
func (q *quest) treated(in repair.Input, d repair.Decision) {
	switch {
	case d.Hold != "" && q.hold == "":
		q.broken = search.Span{From: in.At}
		for _, c := range in.Cases {
			if c.Kind != repair.Overload {
				q.broken.From = min(q.broken.From, c.Since)
			}
		}
	case d.Hold == "" && q.hold != "":
		q.broken.To = in.At
	}
	q.hold = d.Hold
	if q.lame == "" && d.GiveUp != "" {
		q.lame, q.failed = d.GiveUp, in.Stop == ""
	}
}

// answered notes what has become of an order, if that is new.
func (r *run) answered(res repair.Result) {
	r.mu.Lock()
	known := r.quest.answer.Token == res.Token && r.quest.answer.Status == res.Status
	r.quest.answer = res
	r.mu.Unlock()
	if !known {
		r.event(repair.Event{What: "the order is " + string(res.Status), Why: res.Text, Result: &res})
	}
}

// event adds a line to RepairsFile, and to the decisions.
func (r *run) event(e repair.Event) {
	e.Time, e.Elapsed = time.Now(), r.elapsed().Seconds()
	r.out.line(RepairsFile, RepairLine{e, r.OperatorName})
	r.decide("repair: "+e.What, e.Why)
}

// calm reports whether the last ten seconds have met all goals.
func (r *run) calm() bool {
	r.mu.Lock()
	n := len(r.windows)
	last := slices.Clone(r.windows[max(n-1, 0):])
	r.mu.Unlock()
	if n == 0 || r.elapsed() > time.Duration(n+freshCalm)*stats.Width {
		return false
	}
	return len(gate.Failed(gate.Judge(last, r.want(last), r.Limits))) == 0
}

// lame says what is broken although it should have been repaired, or "".
func (r *run) lame() string {
	if r.quest == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.quest.failed {
		return ""
	}
	return "it was not repaired: " + r.quest.lame
}
