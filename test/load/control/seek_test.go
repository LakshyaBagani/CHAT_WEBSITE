package control

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

// script is a search whose answers are written down.
type script struct {
	next func(n int, done []search.Outcome, room search.Room) []plan.Stage // n counts the questions from 0

	asked int
	got   []search.Outcome
	rooms []search.Room
}

func (s *script) Next(_ time.Duration, done []search.Outcome, room search.Room) search.Step {
	s.got, s.rooms = append(s.got, done...), append(s.rooms, room)
	step := search.Step{Notes: []search.Note{{What: "a note of the search", Why: "to test it"}}}
	if s.next != nil {
		step.Stages = s.next(s.asked, done, room)
	}
	s.asked++
	return step
}

func (s *script) Axes() []search.Axis {
	return []search.Axis{{Phase: plan.Throughput, Label: "from the script"}}
}

// last is the last outcome of a stage.
func (s *script) last(name string) (o search.Outcome) {
	for _, x := range s.got {
		if x.Stage.Name == name {
			o = x
		}
	}
	return o
}

func hold(name string, phase plan.Phase, sends float64, d time.Duration) plan.Stage {
	// The fake backend does not ping, so a phone that hears nothing for 45 seconds
	// connects again: everybody writes.
	return plan.Stage{Name: name, Phase: phase, Hold: d, Level: level(20, 20, sends)}
}

func burst(sends float64, length, calm time.Duration) []plan.Stage {
	up, back := hold("burst", plan.Throughput, sends, length), hold("after", plan.Throughput, 2, calm)
	up.Check, back.Check, back.Chained = plan.CheckNone, plan.CheckLate, true
	return []plan.Stage{up, back}
}

var home = plan.Stage{Name: "home", Phase: plan.Recovery, Ramp: 5 * time.Second, Hold: 20 * time.Second, Level: level(4, 2, plan.Probe)}

// newSearch is a stand whose controller follows a script.
func newSearch(t *testing.T, s *script) *stand {
	highest := hold("highest", plan.Rising, 5, 10*time.Minute)
	highest.Level.Users = 40
	st := newStand(t, plan.Timeline{highest, home}, site.Chat)
	st.options.searcher = s
	st.options.Limits.TwoTicks = 5 * time.Second
	return st
}

func names(stages []StageResult) (list []string) {
	for _, s := range stages {
		list = append(list, s.Name)
	}
	return list
}

func TestASearchInWhichAllIsWell(t *testing.T) {
	t.Parallel()
	first := hold("first", plan.Rising, 3, 20*time.Second)
	t.Run("a ramp", func(t *testing.T) {
		t.Parallel()
		ramp := plan.Stage{Name: "ramp", Phase: plan.Rising, Row: 7, Ramp: 30 * time.Second, Level: level(40, 40, 6)}
		res := allIsWell(t, [][]plan.Stage{{first}, {ramp}}, Met, Met)
		if res.Stages[1].Row != 7 {
			t.Errorf("%+v", res.Stages[1])
		}
		if res.Best == nil || res.Best.Name == "ramp" {
			t.Errorf("best: %+v", res.Best) // a ramp has not held its load
		}
	})
	t.Run("a burst", func(t *testing.T) {
		t.Parallel()
		res := allIsWell(t, [][]plan.Stage{{first}, burst(10, 20*time.Second, 20*time.Second)}, Met, Watched, Met)
		b := res.Stages[1].Burst
		if b == nil || b.Planned != 10 || math.Abs(b.Offered-10) > 1.5 || math.Abs(b.Confirmed-10) > 1.5 || b.Delivered < 5 {
			t.Errorf("burst: %+v", b)
		}
	})
}

// allIsWell plays steps and wants these verdicts.
func allIsWell(t *testing.T, steps [][]plan.Stage, verdicts ...string) *Result {
	t.Helper()
	var want []string
	for _, step := range steps {
		want = append(want, stageNames(step)...)
	}
	s := &script{next: func(n int, _ []search.Outcome, _ search.Room) []plan.Stage {
		if n < len(steps) {
			return steps[n]
		}
		return nil
	}}
	st := newSearch(t, s)
	res, err := Run(t.Context(), st.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Pass || res.Stopped != "" || len(res.Axes) != 1 || res.Axes[0].Label != "from the script" {
		t.Errorf("%s: %v, stopped %q, axes %+v", res.Verdict, res.Why, res.Stopped, res.Axes)
	}
	if got := names(res.Stages); !slices.Equal(got, want) {
		t.Fatal(got)
	}
	for i, want := range verdicts {
		if x := res.Stages[i]; x.Verdict != want || x.Phase == "" {
			t.Errorf("%s: %s in %q, %s", x.Name, x.Verdict, x.Phase, x.Why)
		}
	}
	if len(s.got) != len(want) {
		t.Errorf("%d outcomes: %+v", len(s.got), s.got)
	}
	for _, o := range s.got {
		if o.Health != search.Healthy || o.Ceiling != "" {
			t.Errorf("%s: %s, %s, %s", o.Stage.Name, o.Health, o.Ceiling, o.Why)
		}
	}
	raw, _ := os.ReadFile(filepath.Join(st.options.Dir, DecisionsFile))
	if !strings.Contains(string(raw), "a note of the search") {
		t.Error("the notes of the search are not in the file")
	}
	return res
}

func stageNames(stages []plan.Stage) (list []string) {
	for _, s := range stages {
		list = append(list, s.Name)
	}
	return list
}

// The search hears where it has failed, goes back, and the run is still valid.
func TestAFailureInASearch(t *testing.T) {
	t.Parallel()
	ramp := plan.Stage{Name: "bad", Phase: plan.Throughput, Ramp: 25 * time.Second, Level: level(20, 20, 5)}
	after, never := burst(8, 10*time.Second, 20*time.Second), burst(8, 10*time.Second, 20*time.Second)
	after[1].Name, never[1].Name = "bad", "bad"
	never[1].Level.Sends = 5 // more than the load that is healthy later
	for name, c := range map[string]struct {
		stages  []plan.Stage
		verdict audit.Verdict
	}{
		"in a ramp":     {[]plan.Stage{ramp}, audit.Pass},
		"in a hold":     {[]plan.Stage{hold("bad", plan.Throughput, 5, 25*time.Second)}, audit.Pass},
		"after a burst": {after, audit.Pass}, // work still waited, and later more messages than these were healthy
		"never again":   {never, audit.Fail}, // it has not come back, which nobody has looked for
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			settle := hold("settle", plan.Throughput, 4, 15*time.Second)
			settle.Check = plan.CheckLate
			s := &script{}
			st := newSearch(t, s)
			s.next = func(n int, done []search.Outcome, _ search.Room) []plan.Stage {
				switch n {
				case 0:
					return []plan.Stage{hold("first", plan.Rising, 2, 20*time.Second)}
				case 1:
					// The question comes before the end of the first stage.
					time.AfterFunc(decideAhead+2*time.Second, func() { st.backend.Break(fake.Faults{Slow: 3 * time.Second}) })
					return c.stages
				case 2:
					st.backend.Break(fake.Faults{})
					if o := done[len(done)-1]; o.Stage.Name != "bad" || o.Health != search.Missed || !strings.Contains(o.Why, "first try") {
						t.Errorf("%+v", o)
					}
					return []plan.Stage{settle}
				}
				return nil
			}
			res, err := Run(t.Context(), st.options)
			if err != nil {
				t.Fatal(err)
			}
			if res.Verdict != c.verdict {
				t.Errorf("%s: %v", res.Verdict, res.Why)
			}
			if o := s.last("settle"); o.Health != search.Healthy {
				t.Errorf("it has not settled: %+v", o)
			}
		})
	}
}

// seer is a monitor that says something from a time on.
type seer struct {
	watcher

	mu    sync.Mutex
	state monitor.State
}

func (s *seer) State(context.Context) (monitor.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state, nil
}

func (s *seer) say(open ...monitor.Incident) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.Open = open
}

// purse has money until a time.
type purse struct{ until time.Time }

func (p purse) Forecast(time.Time, time.Time, budget.Used) float64 { return 1 }

func (p purse) Over(time.Time, time.Time, budget.Used) string { return "" }

func (p purse) Short(now, _ time.Time, _ budget.Used) string {
	if now.Before(p.until) {
		return ""
	}
	return "the forecast is 90 USD"
}

// The next stage begins as soon as this one cannot be saved, and no message is
// lost or written twice between them.
func TestAStageEndsEarly(t *testing.T) {
	t.Parallel()
	busy := monitor.Incident{Rule: "app_cpu", Text: "an app server uses more than 90% of its processors", Ceiling: search.Goal}
	for name, c := range map[string]struct {
		incident *monitor.Incident
		health   search.Health
		ceiling  search.Ceiling
	}{
		"a server is too busy": {&busy, search.Missed, search.Goal},
		"there is no money":    {nil, search.Invalid, search.Money},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, eye := &script{}, &seer{}
			st := newSearch(t, s)
			st.options.Watch = eye
			home := hold("home", plan.Recovery, plan.Probe, 10*time.Second)
			home.Ramp = 5 * time.Second
			s.next = func(n int, _ []search.Outcome, _ search.Room) []plan.Stage {
				switch n {
				case 0:
					if c.incident == nil {
						st.options.Money = nil
					} else {
						time.AfterFunc(31*time.Second, func() { eye.say(*c.incident) })
					}
					return []plan.Stage{hold("long", plan.Throughput, 5, 10*time.Minute)}
				case 1:
					eye.say()
					return []plan.Stage{home}
				}
				return nil
			}
			if c.incident == nil {
				st.options.Money = purse{time.Now().Add(32 * time.Second)}
			}
			res, err := Run(t.Context(), st.options)
			if err != nil {
				t.Fatal(err)
			}
			o := s.last("long")
			if o.Health != c.health || o.Ceiling != c.ceiling || o.To < 30*time.Second || o.To > 100*time.Second || o.Level != o.Stage.Level {
				t.Errorf("%+v", o)
			}
			if got := names(res.Stages); !slices.Equal(got, []string{"long", "home"}) || res.Stages[1].From != res.Stages[0].To {
				t.Errorf("%+v", res.Stages)
			}
			if res.Verdict != audit.Pass || res.Audit == nil || res.Audit.Missing != 0 {
				t.Errorf("%s: %v", res.Verdict, res.Why)
			}
			if want := 5*o.To.Seconds() + 2.6*5 + 10*plan.Probe; math.Abs(float64(res.Audit.Planned)-want) > 3 {
				t.Errorf("%d messages were written, but the plan has %.1f", res.Audit.Planned, want)
			}
			if c.incident == nil && s.rooms[1].Ceiling != search.Money {
				t.Errorf("room: %+v", s.rooms[1])
			}
		})
	}
}

// Wrong data and dangers end the run at once, whatever the search wants next.
func TestACriticalOutcomeEndsTheRun(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		start   func(st *stand, eye *seer)
		ceiling search.Ceiling
	}{
		"a message that nobody has written": {func(st *stand, _ *seer) { st.backend.Break(fake.Faults{Invent: 20}) }, search.Goal},
		"a disk is full": {func(_ *stand, eye *seer) {
			eye.say(monitor.Incident{Rule: "bookkeeper_disk", Text: "a disk of a bookie, or of the index of Chat, is 80% full", Ceiling: search.Safety})
		}, search.Safety},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, eye := &script{}, &seer{}
			st := newSearch(t, s)
			st.options.Watch = eye
			s.next = func(n int, _ []search.Outcome, _ search.Room) []plan.Stage {
				if n == 0 {
					time.AfterFunc(20*time.Second, func() { c.start(st, eye) })
				}
				return []plan.Stage{hold("more", plan.Throughput, 5, 5*time.Minute)}
			}
			res, err := Run(t.Context(), st.options)
			if err != nil {
				t.Fatal(err)
			}
			if res.Stopped == "" || res.Verdict != audit.Fail || res.Seconds > 150 || !slices.Equal(names(res.Stages), []string{"more", "stop"}) {
				t.Errorf("%s after %.0f s: %v, stopped %q, %v", res.Verdict, res.Seconds, res.Why, res.Stopped, names(res.Stages))
			}
			if o := s.last("more"); o.Health != search.Critical || o.Ceiling != c.ceiling || o.Why == "" {
				t.Errorf("%+v", o)
			}
		})
	}
}

// Nobody tells the workers to end the burst.
func TestTheControllerDiesInABurst(t *testing.T) {
	t.Parallel()
	st := newStand(t, nil, site.Chat, site.Chat)
	c := newCrew(st.options.Site, token)
	shape := fleet.Shape{Users: 20, Chats: 2}
	setup := worker.Setup{Run: 7, Shape: shape, Gateways: st.options.Site.Gateways, Codes: st.options.Site.OTP, PerSecond: 1000}
	if err := c.prepare(t.Context(), setup, func(string, int, int, string) {}); err != nil {
		t.Fatal(err)
	}
	r := goingOn(t, 0)
	r.GoOn, r.crew, r.start = false, c, time.Now().Add(time.Second)
	r.out.whole(ManifestFile, Manifest{RunID: "crashed", Run: 7, Shape: shape})
	// The step ends long after the test, so only the chain can end the burst.
	if _, _, err := r.place(t.Context(), append([]plan.Stage{hold("first", plan.Throughput, 2, 5*time.Second)}, burst(20, 10*time.Second, time.Hour)...)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(r.start.Add(35 * time.Second))) // without a word from the controller
	res, err := Rescue(t.Context(), st.options.Site, token, r.out.dir)
	if err != nil {
		t.Fatal(err)
	}
	// 2 x 5 s, 20 x 10 s and 2 x 20 s. A burst that goes on would have 610.
	if res.Audit == nil || res.Audit.Planned < 245 || res.Audit.Planned > 256 {
		t.Errorf("%+v", res.Audit)
	}
	if len(res.Stages) != 3 || res.Stages[1].Phase != plan.Throughput {
		t.Errorf("%+v", res.Stages)
	}
}

// What a search could not use is refused before anything happens.
func TestASearchDoesNotGoOnAfterEverything(t *testing.T) {
	st := newSearch(t, &script{})
	st.options.GoOn = true
	if _, err := Run(t.Context(), st.options); err == nil {
		t.Error("it has begun")
	}
}

// questing is a run without workers that began some time ago.
func questing(t *testing.T, s *script, ago time.Duration, stages ...plan.Stage) *run {
	t.Helper()
	r := goingOn(t, 0)
	r.GoOn, r.start, r.Limits, r.Site = false, time.Now().Add(-ago), gate.Goals, &site.Site{CatchUpPerSecond: 100}
	r.timeline = plan.Timeline{home}
	r.quest = newQuest(s, repair.New("test"), fleet.Shape{Users: 2}, plan.Level{})
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, x := range stages {
		if i == 0 {
			r.placed = append(r.placed, newStep(worker.Command{Stage: x, Start: r.start, Before: x.Level}))
			continue
		}
		r.placed = append(r.placed, r.placed[i-1].after(x))
	}
	return r
}

// seen adds ten seconds in which a share of the messages was confirmed at once.
func (r *run) seen(users int64, share float64) {
	r.mu.Lock()
	i := len(r.windows)
	r.mu.Unlock()
	n := int64(math.Round(r.planned(time.Duration(i)*stats.Width, time.Duration(i+1)*stats.Width)))
	good := int64(share * float64(n))
	r.window(stats.Window{Index: i, Counts: map[string]int64{phone.Due: n, phone.Sent: n, phone.FirstTry: good, phone.Confirmed: good}, Gauges: map[string]int64{"online": users}})
}

func TestAnOutcomeIsCorrectedOnce(t *testing.T) {
	r := questing(t, &script{}, 55*time.Second, hold("first", plan.Rising, 100, time.Minute))
	for range 5 {
		r.seen(20, 1)
	}
	if n := r.news(); len(n) != 1 || n[0].Health != search.Healthy || n[0].To != time.Minute {
		t.Fatalf("%+v", n)
	}
	if n := r.news(); len(n) != 0 {
		t.Errorf("nothing is new, but: %+v", n)
	}
	r.seen(20, 0.9)
	if n := r.news(); len(n) != 1 || n[0].Health != search.Missed || n[0].Ceiling != search.Goal {
		t.Errorf("%+v", n)
	}
	r.seen(20, 0.1)
	if n := r.news(); len(n) != 0 {
		t.Errorf("a third time: %+v", n)
	}
}

func TestTwoBadMinutesEndAStage(t *testing.T) {
	calm := hold("first", plan.Throughput, 100, 5*time.Minute)
	for name, c := range map[string]struct {
		stages  []plan.Stage
		good    int // windows before the bad ones
		bad     int
		share   float64
		ceiling search.Ceiling // "" if the stage goes on
	}{
		"bad for two minutes":    {[]plan.Stage{calm}, 3, 12, 0.9, search.Goal},
		"most are not confirmed": {[]plan.Stage{calm}, 3, 12, 0.2, search.Down},
		"not for long enough":    {[]plan.Stage{calm}, 6, 11, 0.9, ""},
		"in a burst": {func() []plan.Stage {
			b := burst(500, time.Minute, 4*time.Minute)
			b[1].Level.Sends = 100
			return b
		}(), 0, 20, 0.5, ""},
	} {
		t.Run(name, func(t *testing.T) {
			r := questing(t, &script{}, time.Duration(c.good+c.bad)*stats.Width, c.stages...)
			for range c.good {
				r.seen(20, 1)
			}
			for range c.bad {
				r.seen(20, c.share)
			}
			why := r.spoilt(0)
			if (why != "") != (c.ceiling != "") {
				t.Fatalf("%q", why)
			}
			if r.hurry() != "" {
				t.Errorf("the whole run ends: %s", r.hurry())
			}
			if why == "" {
				return
			}
			r.shorten(why)
			n := r.news()
			if len(n) != 1 || n[0].Health != search.Missed || n[0].Ceiling != c.ceiling || n[0].To > 4*time.Minute {
				t.Errorf("%+v", n)
			}
			// The old windows say nothing about the next stage.
			if first, _, err := r.place(t.Context(), []plan.Stage{hold("next", plan.Throughput, 50, 5*time.Minute)}); err != nil || first != 1 {
				t.Fatal(first, err)
			}
			r.seen(20, 0.5)
			r.seen(20, 0.5)
			if len(r.quest.marks[1]) != 0 {
				t.Errorf("%+v", r.quest.marks[1])
			}
		})
	}
}

// A ramp is compared with the plan of its last minute, not with its end.
func TestARampIsJudgedByItsLastMinute(t *testing.T) {
	up := plan.Stage{Name: "up", Phase: plan.Rising, Ramp: 2 * time.Minute, Level: level(1200, 600, 100)}
	first := hold("first", plan.Rising, 100, 10*time.Second)
	first.Level.Users = 0
	for name, c := range map[string]struct {
		share float64 // of the planned users that are online
		early float64 // share of the messages of the first minute
		want  search.Health
	}{
		"as planned":           {1, 1, search.Healthy},
		"a bad beginning":      {1, 0.5, search.Healthy},
		"too few users at all": {0.95, 1, search.Missed},
	} {
		r := questing(t, &script{}, 130*time.Second, first, up)
		r.seen(0, 1)
		for i := range 12 {
			share := 1.0
			if i < 5 {
				share = c.early
			}
			r.seen(int64(float64(100*i+50)*c.share), share)
		}
		if g := r.grade(r.placed[1]); g.health != c.want || g.Verdict != verdicts[c.want] {
			t.Errorf("%s: %s, %s", name, g.health, g.Why)
		}
	}
}

// The copy for a laptop has ramps of ten seconds. Their numbers come when the next
// stage has begun.
func TestAShortRamp(t *testing.T) {
	up := plan.Stage{Name: "up", Phase: plan.Rising, Ramp: 10 * time.Second, Level: level(40, 20, 200)}
	for name, c := range map[string]struct {
		share float64
		want  search.Health // in the end
	}{"good": {1, search.Healthy}, "bad": {0.5, search.Missed}} {
		// It is played from 25 to 35 s, so no window has only this ramp.
		r := questing(t, &script{}, 28*time.Second, hold("first", plan.Rising, 100, 25*time.Second), up, hold("next", plan.Rising, 200, time.Minute))
		r.placed[2].until = r.start.Add(29 * time.Second) // it must not be news in this test
		r.quest.told[2] = told{final: true}
		r.seen(20, 1)
		r.seen(20, 1)
		news := r.news()
		if len(news) != 2 || news[1].Health != search.Healthy || r.counted(2) != "" {
			t.Errorf("%s: %+v", name, news)
		}
		r.placed[2].until = r.start.Add(95 * time.Second)
		r.seen(20, 1)
		r.seen(40, c.share)
		if g := r.grade(r.placed[1]); g.health != c.want || g.Verdict == Watched {
			t.Errorf("%s: %s, %s", name, g.health, g.Why)
		}
		if news := r.news(); len(news) != map[search.Health]int{search.Missed: 1}[c.want] {
			t.Errorf("%s: %+v", name, news)
		}
	}
}

func TestMarksAndGoalsTogether(t *testing.T) {
	busy := mark{key: "busy", health: search.Invalid, ceiling: search.Tool, why: "worker a is too busy"}
	dead := mark{key: "dead", health: search.Missed, ceiling: search.Down, why: "a program has died"}
	full := mark{key: "full", ceiling: search.Setting, why: "the gateway is full"}
	late := hold("x", plan.Throughput, 100, time.Minute)
	late.Check = plan.CheckLate
	for name, c := range map[string]struct {
		stage   plan.Stage
		share   float64
		marks   []mark
		at      time.Duration
		health  search.Health
		ceiling search.Ceiling
	}{
		"healthy":                         {hold("x", plan.Throughput, 100, time.Minute), 1, nil, 0, search.Healthy, ""},
		"the worker was busy":             {hold("x", plan.Throughput, 100, time.Minute), 0.5, []mark{busy}, 5 * time.Second, search.Invalid, search.Tool},
		"a program has died, too":         {hold("x", plan.Throughput, 100, time.Minute), 0.5, []mark{busy, dead}, 5 * time.Second, search.Missed, search.Down},
		"a full gateway explains it":      {hold("x", plan.Throughput, 100, time.Minute), 0.9, []mark{full}, 5 * time.Second, search.Missed, search.Setting},
		"a full gateway without a miss":   {hold("x", plan.Throughput, 100, time.Minute), 1, []mark{full}, 5 * time.Second, search.Healthy, ""},
		"it was dead, but has come back":  {late, 1, []mark{dead}, 25 * time.Second, search.Healthy, ""},
		"it is dead in the second half":   {late, 1, []mark{dead}, 35 * time.Second, search.Missed, search.Down},
		"a burst has the same health":     {burst(100, time.Minute, time.Minute)[0], 0.5, nil, 0, search.Missed, search.Goal},
		"only a tenth has been confirmed": {hold("x", plan.Throughput, 100, time.Minute), 0.1, nil, 0, search.Missed, search.Down},
	} {
		r := questing(t, &script{}, time.Minute, c.stage)
		for range 6 {
			r.seen(20, c.share)
		}
		for _, m := range c.marks {
			r.mark(c.at, m)
		}
		if g := r.grade(r.placed[0]); g.health != c.health || g.ceiling != c.ceiling || (g.Why == "") != (c.health == search.Healthy) {
			t.Errorf("%s: %s, %q, %s", name, g.health, g.ceiling, g.Why)
		}
	}
}

func TestWhatIsLookedForIsNoFailure(t *testing.T) {
	back := hold("back", plan.Throughput, 1, time.Minute)
	back.Check = plan.CheckLate
	for name, c := range map[string]struct {
		stage   plan.Stage
		verdict string
		want    bool
	}{
		"the limit of the messages":       {hold("x", plan.Throughput, 1, time.Minute), Missed, true},
		"the limit of the workers":        {hold("x", plan.Connections, 1, time.Minute), Useless, true},
		"a healthy load":                  {hold("x", plan.Combined, 1, time.Minute), Met, false},
		"it does not recover":             {back, Missed, false},
		"the first wave that is too much": {hold("x", plan.Rising, 1, time.Minute), Missed, true},
		"and the reference":               {hold("x", plan.Reference, 1, time.Minute), Useless, true},
		"only the way up to a load":       {plan.Stage{Name: "waves_200_ramp", Phase: plan.Rising, Ramp: time.Minute}, Missed, true},
		"the time after a burst":          {hold("throughput_10000_recover_2", plan.Throughput, 1, time.Minute), Missed, true},
		"the way back":                    {hold("recovery_pair", plan.Recovery, 1, time.Minute), Missed, false},
		"another plan":                    {hold("x", plan.NoPhase, 1, time.Minute), Missed, false},
	} {
		if got := sought(c.stage, StageResult{Verdict: c.verdict}); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
	missed := StageResult{Verdict: Missed, Phase: plan.Throughput, Level: back.Level}
	well := missed
	well.Verdict = Met
	less, other := well, well
	less.Level.Sends /= 2
	other.Phase = plan.Connections
	if !overcome(back, missed, []StageResult{less, well}) {
		t.Error("the same load was healthy when no work waited any more")
	}
	if overcome(back, missed, []StageResult{less, other, missed}) || overcome(hold("x", plan.Throughput, 1, time.Minute), missed, []StageResult{well}) {
		t.Error("this load was not healthy again")
	}
}

// What the monitor says becomes a mark, an end, or nothing.
func TestWhatTheMonitorSays(t *testing.T) {
	for _, c := range []struct {
		ceiling search.Ceiling
		stop    bool
		early   bool
	}{{search.Safety, true, true}, {search.Down, false, true}, {search.Goal, false, true}, {search.Setting, false, false}, {"", false, false}} {
		r := questing(t, &script{}, time.Minute, hold("first", plan.Rising, 5, 5*time.Minute))
		r.heed([]monitor.Incident{{Rule: "x", Text: "something", Ceiling: c.ceiling}})
		r.heed([]monitor.Incident{{Rule: "x", Text: "something", Ceiling: c.ceiling}})
		if stop, early := r.hurry() != "", r.spoilt(0) != ""; stop != c.stop || early != c.early || len(r.quest.marks[0]) > 1 {
			t.Errorf("%q: stops %v, early %v, %+v", c.ceiling, stop, early, r.quest.marks[0])
		}
	}
}

func TestStagesThatHaveNotBegun(t *testing.T) {
	r := questing(t, &script{}, 5*time.Second)
	if _, _, err := r.place(t.Context(), append([]plan.Stage{hold("first", plan.Rising, 1, time.Minute)}, burst(5, time.Minute, time.Minute)...)); err != nil {
		t.Fatal(err)
	}
	r.shorten("a test")
	if _, _, err := r.place(t.Context(), []plan.Stage{home}); err != nil {
		t.Fatal(err)
	}
	_ = r.out.close()
	got, err := placed(filepath.Join(r.out.dir, StagesFile))
	if err != nil || !slices.Equal(names(got), []string{"first", "home"}) || got[0].To != got[1].From || got[1].Index != 1 {
		t.Errorf("%+v, %v", got, err)
	}
}

func TestNoStageForUsersWhoDoNotExist(t *testing.T) {
	shape := fleet.Shape{Users: 20, Pairs: 1}
	calls, rooms := hold("calls", plan.Combined, 1, time.Minute), hold("rooms", plan.Combined, 1, time.Minute)
	calls.Level.PairCalls, rooms.Level.GroupRooms = 2, 1
	for want, s := range map[string]plan.Stage{"": hold("fits", plan.Rising, 1, time.Minute), "calls": calls, "rooms": rooms, "ramp": {Name: "ramp", Level: level(21, 2, 1)}} {
		if got := misfit(search.Step{Stages: []plan.Stage{home, s}}, shape); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}

func TestUnpaidLoadIsRefused(t *testing.T) {
	r := questing(t, &script{}, time.Second, hold("first", plan.Rising, 5, time.Minute))
	more, less := search.Step{Stages: []plan.Stage{hold("more", plan.Throughput, 6, time.Minute)}}, search.Step{Stages: []plan.Stage{hold("less", plan.Throughput, 4, time.Minute)}}
	if why := r.unpaid(more); why != "" {
		t.Error(why)
	}
	r.quest.poor = "no money"
	if r.unpaid(more) == "" || r.unpaid(less) != "" || r.unpaid(search.Step{Stages: []plan.Stage{home}}) != "" {
		t.Error("only more load needs money")
	}
}
