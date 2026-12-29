package search

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

const (
	enough   = 1.5 // times the reference rate: then it is an easy rate for the next axis
	easy     = 0.6 // of the best healthy rate, if not
	stepMost = 2.0 // times as many users in one step
)

// waves opens the first phase: rows 1 to 26.
func (s *Search) waves() {
	p := s.open(plan.Rising, plan.Level{})
	p.todo = rungs(s.table.phase(plan.Rising))
}

// hold opens the reference: the planned one, or the best load of the waves.
func (s *Search) hold() {
	w := s.partOf(plan.Rising)
	best, ok := s.best(w)
	planned, c, why := s.fit(plan.Reference, s.table.planned)
	room := c == "" || growth(best, planned) >= worthIt
	if s.failure(w) == nil && w.why == "" && room {
		p := s.open(plan.Reference, best)
		p.label = ""
		p.todo = rungs(s.table.phase(plan.Reference))
		return
	}
	if !ok || best.Users <= 2 {
		c, why = s.reason(w)
		s.recovery(c, "only the first two users were healthy: "+why)
		return
	}
	l, _, _ := s.fit(plan.Reference, best)
	p := s.open(plan.Reference, l)
	p.long = true
	if !room {
		p.beyond, p.beyondWhy = c, why
	}
	p.instead = "the crowd is smaller than planned, so its best healthy load is the reference"
	long := plan.Stage{Name: plan.StageName(p.phase, l, ""), Phase: p.phase, Level: l, Purpose: "the best healthy load of the waves for longer: the reference"}
	var r rung
	if now := s.load(); !equal(now, l) {
		ramp := s.step(p.phase, now, l, "to the best healthy load of the waves").Timeline[0]
		r.Timeline, long.Hold = append(r.Timeline, ramp), -ramp.Ramp
	}
	long.Hold = min(s.table.long, p.until-s.at+long.Hold)
	r.Timeline = append(r.Timeline, long)
	p.todo = []rung{r}
	s.note("the reference is "+said(p.phase, l), "%s", p.instead)
}

// messages opens the axis in which only the messages grow.
func (s *Search) messages() {
	s.reference = s.load()
	base, ok := s.anchor(plan.Throughput)
	if !ok {
		return
	}
	p := s.open(plan.Throughput, base)
	var rows plan.Timeline
	before := base
	for _, x := range s.table.phase(p.phase) {
		if x.Row >= slowerRamp {
			break
		}
		l := base
		switch {
		case equal(base, s.table.planned):
			l.Sends = x.Level.Sends
		case x.Level.Sends != s.table.planned.Sends:
			l.Sends = rounded(base.Sends * x.Level.Sends / s.table.planned.Sends)
		}
		l = staffed(l)
		if x.Ramp > 0 && !bigger(l, before) {
			p.beyond, p.beyondWhy = Tool, "so few users may not write more"
			break
		}
		if x.Ramp > 0 {
			before = l
		}
		rows = append(rows, remade(x, l))
	}
	if rows[0].Row == 0 {
		p.instead = "the crowd is smaller than planned, so the same steps start from its own rate"
	}
	s.enter(p, s.start(p), rungs(rows))
}

// connections opens the axis in which only the connected users grow. The rate is
// chosen here, and then it does not change.
func (s *Search) connections() {
	base, ok := s.anchor(plan.Connections)
	if !ok {
		return
	}
	rate, best := base.Sends, base.Sends
	if m := s.partOf(plan.Throughput); !m.lost && m.base.Users == base.Users {
		if l, ok := s.best(m); ok {
			best = l.Sends
		}
	}
	if best < enough*rate {
		base.Sends = max(rounded(easy*best), plan.Probe)
		base = staffed(base)
		s.note("the rate for the search with more users is "+said(plan.Throughput, base), "it is %.0f%% of the best healthy rate, because %s is less than %.1f times the reference rate", 100*easy, said(plan.Throughput, plan.Level{Sends: best}), enough)
	}
	p := s.open(plan.Connections, base)
	first := s.start(p)
	var list []int
	if base.Users == s.table.planned.Users {
		for _, x := range s.table.phase(p.phase) {
			if x.Ramp > 0 && x.Row < leaveRamp {
				list = append(list, x.Level.Users)
			}
		}
		if base.Sends != s.table.planned.Sends {
			p.instead = "the same crowds, but with " + said(plan.Throughput, base)
		}
	} else {
		list = s.ladder(p, first.length())
		p.instead = "the crowd is smaller than planned, so the steps are others"
	}
	ramps := slices.DeleteFunc(s.table.phase(p.phase), func(x plan.Stage) bool { return x.Row > confirmPeople-1 })
	var rows plan.Timeline
	from := base
	for i, users := range list {
		l := base
		l.Users, l.Active = users, base.Users
		n := min(2*i, len(ramps)-2)
		ramp, hold := remade(ramps[n], l), remade(ramps[n+1], l)
		ramp.Ramp = s.table.ramp(ramp.Ramp, from, l)
		rows = append(rows, ramp, hold)
		from = l
	}
	s.enter(p, first, rungs(rows))
}

// ladder are the crowds from a smaller one up to the highest of the plan: as many
// steps as fit into the time, each by the same factor.
func (s *Search) ladder(p *part, used time.Duration) (list []int) {
	from, top := p.base, p.base
	top.Users, top.Active = s.table.peak.Users, from.Users
	if most := s.room.Users; most > 0 && most < top.Users {
		_, p.beyond, p.beyondWhy = s.fit(p.phase, top)
		if top.Users = int(roundedDown(float64(most))); growth(from, top) < worthIt {
			return nil
		}
	}
	left := p.until - s.at - used - s.wayBack(p, top)
	hold := s.table.row(joinHold).Hold
	steps := func(n int, by float64) (list []int, long time.Duration) {
		now := from
		for i := 1; i <= n; i++ {
			next := top
			if x := rounded(float64(from.Users) * math.Pow(by, float64(i))); i < n || x < float64(top.Users) {
				next.Users = min(int(x), top.Users)
			}
			long += s.table.ramp(s.table.row(joinRamp).Ramp, now, next) + hold
			list, now = append(list, next.Users), next
		}
		return list, long
	}
	all := float64(top.Users) / float64(from.Users)
	for n := max(int(math.Log(all)/math.Log(closeTo)), 1); math.Pow(all, 1/float64(n)) <= stepMost; n-- {
		if list, long := steps(n, math.Pow(all, 1/float64(n))); long <= left {
			list[n-1] = top.Users
			return list
		}
		if n == 1 {
			break
		}
	}
	// The top is too far away for this time.
	p.beyond, p.beyondWhy = Clock, "there is no time for more steps, and a step of more than twice as many users says too little"
	for n := 1; ; n++ {
		next, long := steps(n, stepMost)
		if long > left || next[n-1] >= top.Users {
			return list
		}
		list = next
	}
}

// together opens the axis in which everything grows, each part only as far as it
// was healthy alone.
func (s *Search) together() {
	base, ok := s.anchor(plan.Combined)
	if !ok {
		return
	}
	most := base
	for _, a := range []*part{s.partOf(plan.Throughput), s.partOf(plan.Connections)} {
		if l, ok := s.best(a); ok && a.base.Users == base.Users {
			most.Users, most.Sends = max(most.Users, l.Users), max(most.Sends, l.Sends)
		}
	}
	p := s.open(plan.Combined, base)
	p.most = most
	planned := s.table.planned
	same := equal(base, planned)
	times := func(n, of, by float64) float64 {
		if same {
			return by
		}
		return rounded(n * by / of)
	}
	alone := fmt.Sprintf("alone, no more than %s and %s were healthy", said(plan.Connections, most), said(plan.Throughput, most))
	var rows plan.Timeline
	before := base
	for _, x := range rungs(s.table.phase(p.phase)) {
		to := x.level()
		l := plan.Level{GroupRooms: base.GroupRooms}
		l.Users = int(times(float64(base.Users), float64(planned.Users), float64(to.Users)))
		l.Sends = times(base.Sends, planned.Sends, to.Sends)
		// What has ended the growth of a part alone also ends it here.
		if l.Users > most.Users {
			p.beyond, _ = s.reason(s.partOf(plan.Connections))
		}
		if l.Sends > most.Sends+tiny {
			p.beyond, _ = s.reason(s.partOf(plan.Throughput))
		}
		l.Users, l.Sends = min(l.Users, most.Users), min(l.Sends, most.Sends)
		l.PairCalls = min(int(math.Ceil(times(float64(base.PairCalls), float64(planned.PairCalls), float64(to.PairCalls)))), s.table.peak.PairCalls)
		if !bigger(l, before) {
			p.drop(x, alone)
			continue
		}
		r := x.at(staffed(l))
		r.Timeline[0].Ramp = s.table.ramp(r.Timeline[0].Ramp, before, l)
		rows, before = append(rows, r.Timeline...), l
	}
	if !same {
		p.instead = "the crowd is smaller than planned, so the steps are others"
	}
	if p.beyond != "" {
		p.beyondWhy = alone
	}
	if len(rows) == 0 {
		s.close(p, p.beyond, alone)
		return
	}
	s.enter(p, s.start(p), rungs(rows))
}

// anchor is the load with which an axis begins, as far as there is room for it. It
// is false if the axis is left out.
func (s *Search) anchor(phase plan.Phase) (plan.Level, bool) {
	l, c, why := s.fit(plan.Reference, s.reference)
	switch {
	case s.room.Full != "" && s.room.Ceiling != Safety: // that can be over in a moment
		s.skip(phase, s.reference, s.room.Ceiling, s.room.Full)
		return l, false
	case l.Users <= 2:
		if c == "" {
			c, why = s.reason(s.partOf(plan.Rising))
		}
		s.skip(phase, l, c, "there is no healthy crowd to begin with: "+why)
		return l, false
	case c != "":
		s.note("the reference is lowered to "+said(plan.Reference, l), "%s", why)
		s.reference = l
	}
	return l, true
}

// enter gives an axis its steps, after a look whether the first one is possible at
// all: if not, there is no need to go to the load with which the axis begins.
func (s *Search) enter(p *part, start rung, todo []rung) {
	i := slices.IndexFunc(todo, func(r rung) bool { return !r.burst() })
	if i < 0 {
		s.close(p, p.beyond, p.beyondWhy)
		return
	}
	first := todo[i]
	if l, c, why := s.fit(p.phase, first.level()); c != "" && growth(p.base, l) < worthIt {
		s.close(p, c, why)
		return
	}
	if t := s.spoiler(first.level(), true); t != nil && !s.canNear(p, first.level(), t) {
		p.wall = t
		s.close(p, "", fmt.Sprintf("the first step would be %s, and %s has already failed (%s)", said(p.phase, first.level()), said(plan.Reference, t.reached()), t.Name))
		return
	}
	need := start.length() + first.length() + s.wayBack(p, first.level())
	if start.Timeline != nil {
		todo = append([]rung{start}, todo...)
	}
	if s.at+need > p.until+time.Duration(trims*float64(first.length())) {
		s.close(p, Clock, "there is no time for one step and the way back")
		return
	}
	p.todo = todo
	s.note(title(p.phase)+" begins", "%s", s.begins(p))
}

func (s *Search) begins(p *part) string {
	text := "from " + said(plan.Reference, p.base)
	if p.label != "" {
		text += "; " + p.label
	}
	return text
}

// close ends a phase before its first stage.
func (s *Search) close(p *part, c Ceiling, why string) {
	p.end(c, why)
	p.done = true
}

// start goes to the load with which an axis begins, and looks at it. It is empty
// if the run is already there. In the plan it always is, so the steps have no time
// for it: the axis gets that time if the run is ahead of the plan.
func (s *Search) start(p *part) rung {
	now := s.load()
	if equal(now, p.base) {
		return rung{}
	}
	const purpose = "the load with which this part begins"
	ramp, hold := s.table.row(slowerRamp), s.table.row(slowerHold)
	r := rung{plan.Timeline{
		{Name: plan.StageName(p.phase, p.base, "_start_ramp"), Phase: p.phase, Level: p.base, Ramp: s.table.ramp(ramp.Ramp, now, p.base), Purpose: purpose},
		{Name: plan.StageName(p.phase, p.base, "_start"), Phase: p.phase, Level: p.base, Hold: hold.Hold, Purpose: purpose},
	}}
	p.until = min(p.until+r.length(), s.latest(p))
	return r
}

// recovery opens the way back: rows 75 to 77. What has not begun yet is left out.
func (s *Search) recovery(c Ceiling, why string) {
	s.part().done = true
	s.leaveOut(c, why)
	now := s.load()
	p := s.open(plan.Recovery, plan.Level{})
	if why != "" {
		s.note("back to the first two users", "%s", why)
	}
	rows := s.table.phase(p.phase)
	left := s.end() + rows.Length() - s.at
	for _, x := range rows {
		if x.Row == lastPair {
			p.left = append(p.left, x)
			break
		}
		if x.Row == drain {
			l := x.Level
			if from := s.reference; from.Users != s.table.planned.Users {
				if from.Users == 0 {
					from = now
				}
				l = scaled(from, float64(l.Users)/float64(s.table.planned.Users))
			}
			if x = remade(x, l); x.Row == 0 {
				p.dropped[drain] = "the crowd is smaller than planned, so this step is smaller too"
			}
		}
		if !more(now, x.Level) || x.Row != toPair && (x.Level.Users <= 2 || more(x.Level, now) || !s.shown(x.Level)) {
			p.dropped[max(x.Row, drain)] = "there are too few users for this step"
			continue
		}
		x.Ramp = min(s.table.ramp(x.Ramp, now, x.Level), left-rows.Length()+x.Ramp)
		p.left = append(p.left, x)
		now = x.Level
	}
}
