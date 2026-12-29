package search

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

func must(t *testing.T, profile string) plan.Timeline {
	t.Helper()
	line, err := plan.New(profile, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return line
}

func TestIfEverythingIsHealthyTheRunIsThePlan(t *testing.T) {
	for _, profile := range []string{plan.Axes250, plan.AxesSmall} {
		line := must(t, profile)
		way := Model{}.Try(line)
		if got := way.Timeline(); !slices.Equal(got, line) {
			for i := range min(len(got), len(line)) {
				if got[i] != line[i] {
					t.Fatalf("%s: stage %d is %+v, want %+v", profile, i, got[i], line[i])
				}
			}
			t.Fatalf("%s: %d stages, want %d", profile, len(got), len(line))
		}
		if len(way.Axes) != 5 {
			t.Fatalf("%s: %d axes", profile, len(way.Axes))
		}
		for _, a := range way.Axes {
			if a.Ceiling != Top || a.Failed != nil || a.Best == nil || len(a.Skipped) != 0 || a.Label != "" {
				t.Errorf("%s: %s: %+v", profile, a.Phase, a)
			}
		}
	}
}

// random are backends and rooms from much too small to much too big.
func random(r *rand.Rand, peak plan.Level) Model {
	size := func(top float64) float64 { return top * math.Exp(-7*r.Float64()) * 1.5 }
	m := Model{Sends: size(peak.Sends)}
	if r.IntN(3) > 0 {
		m.Users = int(size(float64(peak.Users))) + 2
	}
	if r.IntN(2) == 0 {
		m.PerUser = 0.02 * r.Float64()
		m.PerActive = 0.02 * r.Float64()
	}
	if r.IntN(2) == 0 {
		m.Notice = 130 * time.Second
	}
	if r.IntN(3) == 0 {
		m.Room.Users = int(size(float64(peak.Users))) + 2
	}
	if r.IntN(3) == 0 {
		m.Room.Sends = size(peak.Sends) + plan.Probe
	}
	m.Extra = time.Duration(r.IntN(5)) * 30 * time.Minute
	if r.IntN(4) == 0 {
		m.Room.Calls = int(size(float64(peak.PairCalls))) + 1
	}
	return m
}

func TestAnyBackend(t *testing.T) {
	for profile, times := range map[string]int{plan.Axes250: 1500, plan.AxesSmall: 500} {
		line := must(t, profile)
		r := rand.New(rand.NewPCG(5, 250))
		for n := range times {
			m := random(r, line.Peak())
			way := m.Try(line)
			bad := append(rules(line, way, m.Room, m.Extra, true), careful(line, way)...)
			if profile == plan.Axes250 {
				bad = append(bad, near(line, way, m)...)
			}
			for _, a := range way.Axes {
				if a.Best != nil && !m.Healthy(a.Best.Level) {
					bad = append(bad, fmt.Sprintf("the best load of %s is not healthy: %+v", a.Phase, a.Best.Level))
				}
			}
			if len(bad) > 0 {
				t.Fatalf("%s, backend %d: %+v\n%v\n%s", profile, n, m, bad, tell(way))
			}
		}
	}
}

// The same if too much work waits until it is done, and if something breaks once.
func TestAnyBackendInWhichWorkWaits(t *testing.T) {
	for profile, times := range map[string]int{plan.Axes250: 2000, plan.AxesSmall: 500} {
		line := must(t, profile)
		r := rand.New(rand.NewPCG(9, 251))
		for n := range times {
			m := random(r, line.Peak())
			m.Waits, m.Notice, m.Extra = true, 130*time.Second, 2*time.Hour
			if n%3 == 0 {
				at := time.Duration(r.Int64N(int64(2*line.Length()/3/time.Second))) * time.Second
				m.Repairs = []Repair{{At: at, For: time.Duration(60+r.IntN(400)) * time.Second, Late: n%2 == 0}}
			}
			way := m.Try(line)
			bad := append(rules(line, way, m.Room, m.Extra, true), careful(line, way)...)
			if profile == plan.Axes250 {
				bad = append(bad, near(line, way, m)...)
			}
			for _, a := range way.Axes {
				if a.Best != nil && !m.Healthy(a.Best.Level) {
					bad = append(bad, fmt.Sprintf("the best load of %s is not healthy: %+v", a.Phase, a.Best.Level))
				}
			}
			if len(bad) > 0 {
				t.Fatalf("%s, backend %d: %+v\n%v\n%s", profile, n, m, bad, tell(way))
			}
		}
	}
}

// Ways up can miss a goal although their load is fine: a call that has just begun has
// no picture yet. The run goes on as if that had not happened.
func TestAnyBackendWithBadWaysUp(t *testing.T) {
	for profile, times := range map[string]int{plan.Axes250: 1000, plan.AxesSmall: 500} {
		line := must(t, profile)
		r := rand.New(rand.NewPCG(11, 252))
		bad := 0
		for n := range times {
			m := random(r, line.Peak())
			if n%2 == 0 {
				m.Waits, m.Notice = true, 130*time.Second
			}
			calm := m.Try(line)
			fails := map[string]Outcome{}
			for _, x := range calm.Ran {
				if x.Health == Healthy && x.Stage.Hold == 0 && more(x.Level, x.Before) && r.IntN(3) > 0 {
					fails[x.Stage.Name] = [...]Outcome{slow, busy}[r.IntN(2)]
				}
			}
			bad += len(fails)
			way := script{backend: m, correct: fails, after: 1 + n%3, extra: m.Extra}.play(t, line)
			if !slices.Equal(way.names(), calm.names()) {
				t.Fatalf("%s, backend %d: %+v\n%v have failed\n%s\nwithout that:\n%s", profile, n, m, fails, tell(way), tell(calm))
			}
			for i, a := range calm.Axes {
				b := way.Axes[i]
				if b.Ceiling != a.Ceiling || users(b) != users(a) || sends(b) != sends(a) || len(b.Skipped) != len(a.Skipped) {
					t.Fatalf("%s, backend %d: %+v\n%+v, and without the bad ways up %+v\n%s", profile, n, m, b, a, tell(way))
				}
			}
		}
		if bad < times {
			t.Errorf("%s: only %d ways up have failed", profile, bad)
		}
	}
}

// rules are true for each way. calm says that no load gets worse with the time.
func rules(line plan.Timeline, way Way, room Room, extra time.Duration, calm bool) (bad []string) {
	fail := func(format string, args ...any) { bad = append(bad, fmt.Sprintf(format, args...)) }
	table := newTable(line)
	peak := line.Peak()
	if way.Length() > line.Length()+extra {
		fail("%v is longer than the plan and %v", way.Length(), extra)
	}
	names := map[string]bool{}
	fixed := map[plan.Phase]plan.Level{}
	var healthy []plan.Level
	var stages plan.Timeline
	for i, x := range way.Ran {
		s, l := x.Stage, x.Stage.Level
		stages = append(stages, s)
		if names[s.Name] || s.Name == "" || s.Phase == plan.NoPhase || s.Purpose == "" {
			fail("%d: the stage has the name %q, the phase %q and the purpose %q", i, s.Name, s.Phase, s.Purpose)
		}
		names[s.Name] = true
		if l.Users > peak.Users || l.Sends > peak.Sends || l.PairCalls > peak.PairCalls || l.GroupRooms > peak.GroupRooms {
			fail("%s is above the peak of the plan", s.Name)
		}
		if up := x.Before; l.Users > up.Users && room.Users > 0 && l.Users > room.Users || l.Sends > up.Sends && room.Sends > 0 && l.Sends > room.Sends+tiny || l.PairCalls > up.PairCalls && room.Calls > 0 && l.PairCalls > room.Calls {
			fail("%s is above the room: %+v after %+v", s.Name, l, up)
		}
		if s.Phase != plan.Recovery && x.From+s.Length() > table.last+extra {
			fail("%s ends too late for the way back", s.Name)
		}
		if i > 0 {
			before := way.Ran[i-1]
			if s.Phase != before.Stage.Phase && slices.Contains(phasesBefore(way, i-1), s.Phase) {
				fail("%s goes back to an earlier phase", s.Name)
			}
			failed := before.Health == Missed && !before.Excused && before.Stage.Check != plan.CheckNone
			lowest := s.Phase == plan.Rising && covers(table.row(1).Level, l) // it may be held once more
			if calm && failed && !lowest && s.Phase != plan.Recovery && !slices.ContainsFunc(healthy, func(h plan.Level) bool { return covers(h, l) }) {
				fail("%s has more load than any healthy stage, directly after a failure", s.Name)
			}
		}
		if f, ok := fixed[s.Phase]; calm && ok {
			f.Users, f.Active, f.Sends, f.Senders = l.Users, l.Active, l.Sends, l.Senders
			old := fixed[s.Phase]
			less := !covers(l, old) && slices.ContainsFunc([]string{"_ease", "_settle", "_repair", "_wait"}, func(what string) bool { return plan.Named(s.Name, what) })
			switch {
			case less: // after a failure, there can be less of everything
			case s.Phase == plan.Throughput && (f != l || l.Users != old.Users || l.Crowd() != old.Crowd()):
				fail("%s changes more than the messages", s.Name)
			case s.Phase == plan.Connections && (f != l || l.Sends != old.Sends || l.Senders != old.Senders || l.Crowd() != old.Crowd()):
				fail("%s changes more than the connections", s.Name)
			}
		} else {
			fixed[s.Phase] = l
		}
		if x.Health == Healthy && s.Check != plan.CheckNone {
			healthy = append(healthy, l)
		}
	}
	if err := stages.Check(); err != nil {
		fail("%v", err)
	}
	if n := len(slices.DeleteFunc(stages, func(s plan.Stage) bool { return !strings.HasPrefix(s.Purpose, "the lowest load once more") })); n > againMost {
		fail("the lowest load was held once more %d times", n)
	}
	end := way.Ran[len(way.Ran)-1].Stage
	if end.Row != lastPair {
		fail("the way ends with %s", end.Name)
	}
	return append(bad, rowsOf(line, way)...)
}

func phasesBefore(w Way, i int) (list []plan.Phase) {
	for _, x := range w.Ran[:i] {
		if x.Stage.Phase != w.Ran[i].Stage.Phase {
			list = append(list, x.Stage.Phase)
		}
	}
	return list
}

// rowsOf looks for rows that neither ran nor were skipped, or both.
func rowsOf(line plan.Timeline, way Way) (bad []string) {
	count := map[int]int{}
	for _, x := range way.Ran {
		if x.Stage.Row > 0 && count[x.Stage.Row] == 0 {
			count[x.Stage.Row]++
		}
	}
	for _, a := range way.Axes {
		for _, s := range a.Skipped {
			count[s.Row]++
			if s.Why == "" {
				bad = append(bad, fmt.Sprintf("row %d was skipped without a reason", s.Row))
			}
		}
	}
	for _, s := range line {
		if count[s.Row] != 1 {
			bad = append(bad, fmt.Sprintf("row %d is there %d times", s.Row, count[s.Row]))
		}
	}
	return bad
}

// careful are the rules for the small steps: they stay below each load that has
// failed, nothing is shorter than in the rows of the axis, and all lengths are
// whole seconds.
func careful(line plan.Timeline, way Way) (bad []string) {
	table := newTable(line)
	rows := map[plan.Phase][2]plan.Stage{
		plan.Throughput:  {table.row(fasterRamp), table.row(fasterHold)},
		plan.Connections: {table.row(joinRamp), table.row(joinHold)},
		plan.Combined:    {table.row(65), table.row(togetherHold)},
	}
	for i, x := range way.Ran {
		s := x.Stage
		if strings.HasPrefix(s.Purpose, "something is being repaired") {
			continue
		}
		if s.Ramp%time.Second != 0 || s.Hold%time.Second != 0 {
			bad = append(bad, fmt.Sprintf("%s has a ramp of %v and a hold of %v", s.Name, s.Ramp, s.Hold))
		}
		if s.Purpose != "a small step towards the first failed load" && !strings.HasPrefix(s.Purpose, "the last healthy load once more") {
			continue
		}
		if row := rows[s.Phase]; s.Hold > 0 && s.Hold != row[1].Hold || s.Ramp > 0 && s.Ramp < row[0].Ramp {
			bad = append(bad, fmt.Sprintf("%s is shorter than its row: %v and %v", s.Name, s.Ramp, s.Hold))
		}
		for _, f := range way.Ran[:i] {
			if f.Stage.Phase == plan.Rising && covers(table.row(1).Level, f.Level) || f.Excused {
				continue // the lowest load may also fail at first
			}
			up := f.Stage.Hold > 0 || more(f.Level, f.Before)
			if f.Health == Missed && up && f.Stage.Check != plan.CheckNone && covers(s.Level, f.Level) {
				bad = append(bad, fmt.Sprintf("%s is not below %s, which has failed", s.Name, f.Stage.Name))
			}
		}
	}
	return bad
}

// near compares what was found with what the backend can really do.
func near(line plan.Timeline, way Way, m Model) (bad []string) {
	peak := line.Peak()
	late := way.told("there is no time")
	enough := func(a Axis, got, limit, share, step float64) {
		if step > 0 && !late {
			share = 0.94 // so much is lost if there is almost no room above a load
			if got >= limit-step-1 {
				return
			}
		}
		if got < share*limit {
			bad = append(bad, fmt.Sprintf("%s has found %.6g of %.6g", a.Phase, got, limit))
		}
	}
	for _, a := range way.Axes {
		if a.Best == nil || a.Ceiling == Clock {
			continue
		}
		l := a.Best.Level
		share := 0.94
		if late {
			share = 0.5 // a whole step of the plan can be missing
		}
		// highest is the highest value for which the backend and the room still have
		// room, up to the highest that was planned.
		highest := func(top float64, load func(float64) plan.Level) float64 {
			low, high := 0.0, top
			for range 50 {
				middle := (low + high) / 2
				x := load(middle)
				_, over, _ := (&Search{room: m.Room}).fit(a.Phase, x)
				if m.Healthy(x) && over == "" {
					low = middle
				} else {
					high = middle
				}
			}
			return low
		}
		switch a.Phase {
		case plan.Reference:
			together := func(u float64) plan.Level {
				return plan.Level{Users: int(u), Sends: max(u/25, plan.Probe), PairCalls: int(u / 200)}
			}
			// Two closer looks between steps that are up to 2.5 times apart.
			if limit := highest(250_000, together); limit >= 10_000 {
				enough(a, float64(l.Users), limit, 0.79, 0)
			}
		case plan.Throughput:
			top := min(peak.Sends, 6*a.Fixed.Sends)
			enough(a, l.Sends, highest(top, func(x float64) plan.Level { f := a.Fixed; f.Sends = x; return f }), share, a.Step.Sends)
		case plan.Connections:
			f := a.Fixed
			f.Active = f.Users
			enough(a, float64(l.Users), highest(float64(peak.Users), func(x float64) plan.Level { f.Users = int(x); return f }), share, float64(a.Step.Users))
		}
	}
	return bad
}

func tell(w Way) (text string) {
	i := 0
	for _, x := range w.Ran {
		for ; i < len(w.Notes) && w.Notes[i].At <= x.From; i++ {
			text += fmt.Sprintf("      %s: %s\n", w.Notes[i].What, w.Notes[i].Why)
		}
		text += fmt.Sprintf("%8v %8v %-34s %7d %8.6g %s %s\n", x.From, x.To-x.From, x.Stage.Name, x.Level.Users, x.Level.Sends, x.Health, x.Why)
	}
	return text
}

// weather is a backend that changes its mind, a controller that corrects itself
// and ends stages early, and a room that shrinks and grows.
type weather struct {
	r       *rand.Rand
	backend Model
	worse   float64 // the chance that a good stage is not healthy
	wrong   float64 // the chance that an outcome is corrected later
	full    float64 // the chance that nothing may grow
	died    bool    // there was wrong data
	breaks  float64 // the chance that something must be repaired
	until   time.Duration
	asked   []question
}

func (w *weather) play(line plan.Timeline) (way Way, bad []string) {
	s := New(line, w.backend.Extra)
	var now time.Duration
	var news []Outcome
	for range 400 {
		room := w.room(line.Peak())
		if w.r.Float64() < w.breaks && now >= w.until {
			w.until = now + time.Duration(w.r.IntN(800))*time.Second
		}
		if now < w.until {
			room.Hold = "a program is started again"
			for _, o := range news { // what was bad then does not count
				if x := &way.Ran[o.Index].Outcome; x.Health != Healthy {
					x.Why = "a program has ended"
				}
			}
		}
		before := plan.Level{Users: 2, Sends: plan.Probe}
		if n := len(way.Ran); n > 0 {
			before = way.Ran[n-1].Level
		}
		step := s.Next(now, news, room)
		w.asked = append(w.asked, question{now, slices.Clone(news), room, Step{slices.Clone(step.Stages), step.Notes}})
		for _, n := range step.Notes {
			way.Notes = append(way.Notes, Told{n, now})
		}
		if way.Axes = s.Axes(); len(step.Stages) == 0 {
			way.excuse(s)
			return way, bad
		}
		news = nil
		for i, x := range step.Stages {
			raises := x.Level.Users > before.Users || x.Level.Sends > before.Sends+tiny
			if i == 0 && raises && (room.Full != "" || room.Users > 0 && x.Level.Users > max(room.Users, before.Users) || room.Sends > 0 && x.Level.Sends > max(room.Sends, before.Sends)+tiny) {
				bad = append(bad, fmt.Sprintf("%s: %+v with the room %+v", x.Name, x.Level, room))
			}
			o := w.judge(len(way.Ran), x, before, now)
			way.Ran, news, now = append(way.Ran, Ran{Outcome: o, Before: before}), append(news, o), o.To
			before = o.Level
			if o.To-o.From < x.Length() {
				break
			}
		}
		if n := len(way.Ran) - 1 - w.r.IntN(4); n >= 0 && w.r.Float64() < w.wrong {
			o := &way.Ran[n].Outcome
			if o.Health == Healthy {
				o.Health, o.Ceiling, o.Why = Missed, Goal, "after all"
			} else if o.Health == Missed {
				o.Health, o.Ceiling, o.Why = Healthy, "", ""
			}
			news = append(news, *o)
		}
	}
	return way, append(bad, "the run does not end")
}

func (w *weather) room(peak plan.Level) (room Room) {
	if w.r.IntN(3) == 0 {
		room.Users, room.Sends = 2+w.r.IntN(2*peak.Users), plan.Probe+2*peak.Sends*w.r.Float64()
	}
	if w.r.Float64() < w.full {
		room.Full, room.Ceiling = "the numbers are old", Safety
		if w.r.IntN(20) == 0 {
			room.Full, room.Ceiling = "there is no money", Money
		}
	}
	return room
}

func (w *weather) judge(i int, s plan.Stage, before plan.Level, from time.Duration) Outcome {
	o := w.backend.Outcome(i, s, before, from)
	if o.Health != Healthy || w.r.Float64() >= w.worse {
		return o
	}
	o.Health, o.Ceiling, o.Why = Missed, Goal, "bad luck"
	switch w.r.IntN(12) {
	case 0:
		o.Health, o.Ceiling = Invalid, Tool
	case 1:
		o.Ceiling = Down
	case 2:
		o.Health, o.Ceiling = Healthy, ""
		end := time.Duration(w.r.Float64() * float64(s.Length())).Round(time.Second)
		o.To, o.Level = from+end, s.At(before, end)
	case 3:
		if w.r.IntN(10) == 0 {
			o.Health, w.died = Critical, true
		}
	}
	return o
}

func TestAnyWeather(t *testing.T) {
	for profile, times := range map[string]int{plan.Axes250: 2000, plan.AxesSmall: 1000} {
		line := must(t, profile)
		r := rand.New(rand.NewPCG(7, 77))
		for n := range times {
			some := func(most float64) float64 { return most * float64(r.IntN(2)) * r.Float64() }
			w := &weather{r: r, backend: random(r, line.Peak()), worse: some(0.4), wrong: some(0.3), full: some(0.3), breaks: some(0.2)}
			if r.IntN(3) == 0 {
				w.backend = Model{Extra: w.backend.Extra}
			}
			way, bad := w.play(line)
			if n%4 == 0 {
				if err := again(line, w.backend.Extra, w.asked); err != nil {
					bad = append(bad, err.Error())
				}
			}
			if w.wrong == 0 {
				bad = append(bad, careful(line, way)...)
			}
			for _, b := range append(rules(line, way, Room{}, w.backend.Extra, false), lengths(way)...) {
				if !w.died || b != "the way ends with "+way.Ran[len(way.Ran)-1].Stage.Name {
					bad = append(bad, b)
				}
			}
			for _, a := range way.Axes {
				if a.Best != nil && !slices.ContainsFunc(a.Best.Stages, func(i int) bool { return way.Ran[i].Health == Healthy }) {
					bad = append(bad, fmt.Sprintf("the best load of %s was not healthy", a.Phase))
				}
			}
			if len(bad) > 0 {
				t.Fatalf("%s, %d: %+v\n%v\n%s", profile, n, w, bad, tell(way))
			}
		}
	}
}

// lengths are whole seconds in any weather.
func lengths(way Way) (bad []string) {
	for _, x := range way.Ran {
		if x.Stage.Ramp%time.Second != 0 || x.Stage.Hold%time.Second != 0 || x.From%time.Second != 0 {
			bad = append(bad, fmt.Sprintf("%s: %v and %v from %v", x.Stage.Name, x.Stage.Ramp, x.Stage.Hold, x.From))
		}
	}
	return bad
}
