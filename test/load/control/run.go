package control

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/calls"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

// Watcher is the monitor, as the controller sees it.
type Watcher interface {
	// Ready says why no run should begin now, or "".
	Ready(ctx context.Context) (string, error)
	// Alarm says why the run must end now, or "".
	Alarm(ctx context.Context) (string, error)
	// Backlog is how much work still waits in the backend.
	Backlog(ctx context.Context) (float64, error)
	// State is all of that and more, for a run that looks for limits.
	State(ctx context.Context) (monitor.State, error)
}

// Options say how a run is done.
type Options struct {
	Site   *site.Site
	Token  access.Token
	Dir    string // for everything that the run writes
	Limits gate.Limits
	// GoOn lets the load grow until the backend has failed for good, or End. All
	// else that would end the run is only noted.
	GoOn    bool
	End     time.Time // then no more load; zero: the end of the plan
	Seed    uint64
	Version string // of the code
	Watch   Watcher
	Log     *slog.Logger
	// Pause is called in the middle of the drill with a paused Chat master.
	Pause func(ctx context.Context) error
	Money Money // nil: nobody asks what the run costs
	// Extra is how much longer than the plan the load may last. Only a search for
	// limits uses it.
	Extra time.Duration
	// Operator repairs programs of the backend. nil: nothing is repaired. Only a
	// search for limits uses it.
	Operator     repair.Operator
	OperatorName string // for the report: ssm or command
	// Breakable are the programs that the operator may start again on purpose, by
	// their cluster. Only a plan with faults uses it.
	Breakable map[string]repair.Target

	timeline plan.Timeline // for tests
	searcher Searcher      // the same
	pace     pace          // the same
	mender   mender        // the same
	watched  func(e entry, written bool)
}

// mender decides what to repair. *repair.State does it.
type mender interface {
	Next(in repair.Input) repair.Decision
}

// pace is how long the controller waits for others. Tests are less patient.
type pace struct {
	start  time.Duration // before the first message
	stop   time.Duration // the last stage of a run that ends early
	alarm  time.Duration // between two looks at the monitor
	silent time.Duration // a worker that says nothing for so long is lost
	mend   time.Duration // between two looks at what can be repaired
	spend  time.Duration // between two looks at the money
}

var patient = pace{start: startIn, stop: stopFor, alarm: alarmEvery, silent: silentMost, mend: mendEvery, spend: spendEvery}

const (
	startIn     = 5 * time.Second
	decideAhead = 7 * time.Second // the next stage must reach the workers in time
	stopIn      = 3 * time.Second
	stopFor     = 20 * time.Second
	silentMost  = 20 * time.Second
	busyMost    = 0.70
	busyFor     = time.Minute
	pollLimit   = 5 * time.Second
	drainMost   = 2 * time.Minute
	backlogMost = 10 * time.Minute
	mendEvery   = 10 * time.Second
	catchUpMost = 20 * time.Minute
	finishMost  = 10 * time.Minute
	spare       = 2 * time.Minute // for a step that ends by itself
	alarmEvery  = 5 * time.Second
	healthyIn   = 5 * time.Minute                // a restart is forgotten after two
	minute      = int(time.Minute / stats.Width) // windows
	deadAfter   = 5                              // minutes in which less than half is confirmed
	lostMost    = 0.25                           // of the workers; with fewer, the load is not the planned one
)

// Names of the last steps.
const (
	drained = "drain"
	caught  = "catch up"
)

// Manifest says what was run.
type Manifest struct {
	RunID       string        `json:"run_id"`
	Run         uint16        `json:"run"`
	Profile     string        `json:"profile"`
	Options     plan.Options  `json:"options"`
	KeepHistory bool          `json:"keep_history,omitempty"`
	Version     string        `json:"version"`
	Go          string        `json:"go"`
	Arch        string        `json:"arch"` // of the controller: another kind of processor makes another schedule
	Start       time.Time     `json:"start"`
	Shape       fleet.Shape   `json:"shape"`
	Timeline    plan.Timeline `json:"timeline"`
	Limits      gate.Limits   `json:"limits"`
	Calls       calls.Options `json:"calls"`
	FirstNumber int           `json:"first_number"`
	Workers     []site.Worker `json:"workers"`
	Agents      []site.Agent  `json:"agents,omitempty"`
	// Only for a run that looks for limits: another controller must know them.
	Extra time.Duration `json:"extra_ns,omitempty"`
	End   time.Time     `json:"end,omitzero"`
}

// Result is the end of a run.
type Result struct {
	RunID   string        `json:"run_id"`
	Verdict audit.Verdict `json:"verdict"`
	Why     []string      `json:"why,omitempty"`
	Stopped string        `json:"stopped,omitempty"` // why it ended early
	Best    *StageResult  `json:"best,omitempty"`    // the most messages with all goals met
	Broke   *StageResult  `json:"broke,omitempty"`   // the wave that broke the backend, or the stage in which it failed for good
	Stages  []StageResult `json:"stages"`
	Axes    []search.Axis `json:"axes,omitempty"`  // what a search for more than one limit has found
	Signs   []Sign        `json:"signs,omitempty"` // what went wrong while the run went on, in order
	Whole   []gate.Check  `json:"whole,omitempty"` // what no stage can show
	Audit   *audit.Report `json:"audit,omitempty"`
	Goal    *Goal         `json:"goal,omitempty"` // only of a plan for the goal
	Seconds float64       `json:"seconds"`
}

// Sign is something that ends a run, but not one with Options.GoOn.
type Sign struct {
	Elapsed float64 `json:"elapsed_s"`
	Tool    bool    `json:"tool,omitempty"` // it is about the load tool, not the backend
	What    string  `json:"what"`
}

type run struct {
	Options

	crew     *crew
	timeline plan.Timeline
	manifest Manifest
	out      *output
	start    time.Time

	mu      sync.Mutex
	placed  []step
	windows []stats.Window // complete ones, from the first
	closed  bool           // no more windows come
	fault   string         // of the load tool: the run is not valid
	urgent  string         // why the run must end now
	undone  string         // what the plan has, but did not happen
	trouble string         // a request of a worker that has just gone wrong
	dead    string         // why the backend has failed for good
	died    time.Duration  // since the start: when that began
	signs   []Sign
	borne   map[string]bool // the keys of signs
	lost    map[int]bool    // workers without which the run goes on

	// Only for a run that looks for limits.
	quest   *quest
	journal *journal
	spot    spot // where another controller has stopped
}

// step is a stage that the workers know.
type step struct {
	worker.Command

	until time.Time // its end, or earlier if the run was stopped in it
	held  string    // what is repaired while it is played
}

func newStep(c worker.Command) step { return step{Command: c, until: c.Start.Add(c.Stage.Length())} }

// sent is how many messages it plans until a time.
func (s step) sent(at time.Time) float64 {
	if at.After(s.until) {
		at = s.until
	}
	return s.Stage.Sent(s.Before, at.Sub(s.Start))
}

func (s step) level(at time.Time) plan.Level { return s.Stage.At(s.Before, at.Sub(s.Start)) }

// after is a stage that begins at the end of this one.
func (s step) after(next plan.Stage) step {
	return newStep(worker.Command{Index: s.Index + 1, Stage: next, Start: s.until, Before: s.level(s.until), Base: s.Base + s.sent(s.until)})
}

// Run does everything from the accounts to the audit. When ctx ends, the run
// ends early, but in order: the evidence is still complete.
func Run(ctx context.Context, o Options) (*Result, error) {
	t := o.timeline
	if t == nil {
		var err error
		if t, err = plan.New(o.Site.Profile, o.Site.Options); err != nil {
			return nil, err
		}
	}
	shape := fleet.ShapeFor(t, o.Seed, o.Site.Count(site.Chat), o.Site.Count(site.Media))
	if err := shape.Check(); err != nil {
		return nil, err
	}
	looking := looks(t)
	if looking && o.GoOn {
		return nil, errors.New("a plan with phases decides by itself when to go on, so it cannot go on after everything")
	}
	if shape.Daily = t.Daily(); shape.Daily {
		o.Limits.TwoTicks = cmp.Or(o.Limits.TwoTicks, gate.TwoTicks)
	}
	if err := errors.Join(breakable(t, o), able(t, o.Site, shape)); err != nil {
		return nil, fmt.Errorf("control: %w", err)
	}
	if shape.Pairs+shape.Rooms > 0 && shape.Medias == 0 {
		return nil, errors.New("the plan has calls, but there is no worker for media")
	}
	out, err := newOutput(o.Dir)
	if err != nil {
		return nil, err
	}
	r := newRun(o, t, out)
	r.manifest = Manifest{
		RunID: o.Site.RunID, Run: uint16(1 + rand.IntN(1<<12-1)), Profile: o.Site.Profile, Options: o.Site.Options, KeepHistory: o.Site.KeepHistory, Version: o.Version, Go: runtime.Version(), Arch: runtime.GOARCH,
		Shape: shape, Timeline: t, Limits: o.Limits, Calls: o.Site.Calls, FirstNumber: rand.IntN(phone.Numbers/1000) * 1000,
		Workers: o.Site.Ordered(), Agents: o.Site.Agents,
	}
	if looking {
		r.quest = newQuest(o.searcher, r.menderFor(), shape, t.Peak())
		r.manifest.End = o.End
		if r.journal, _, _, err = openJournal(o.Dir); err != nil {
			return nil, errors.Join(err, out.close())
		}
		r.journal.watch = o.watched
		if err := r.lead(); err != nil {
			return nil, errors.Join(err, r.journal.close(), out.close())
		}
	}
	result, err := r.do(ctx)
	return result, errors.Join(err, r.journal.close(), out.close())
}

func newRun(o Options, t plan.Timeline, out *output) *run {
	if o.pace == (pace{}) {
		o.pace = patient
	}
	r := &run{Options: o, crew: newCrew(o.Site, o.Token), timeline: t, out: out, borne: map[string]bool{}, lost: map[int]bool{}}
	r.crew.silent = o.pace.silent
	return r
}

// menderFor is the one that decides what to repair. The number of the run comes
// first in the names of its orders: a machine does nothing for one that it knows.
func (r *run) menderFor() mender {
	if r.mender != nil {
		return r.mender
	}
	return repair.New(fmt.Sprintf("%d-%s", r.manifest.Run, r.manifest.RunID))
}

// lead makes this controller the one that the workers listen to.
func (r *run) lead() error {
	for _, w := range r.crew.clients {
		w.Generation = r.journal.generation
	}
	return r.journal.write(entry{Began: &began{r.journal.generation}}, true)
}

func (r *run) do(ctx context.Context) (*Result, error) {
	if err := r.crew.free(ctx); err != nil {
		return nil, err
	}
	if err := r.crew.clocks(ctx); err != nil {
		return nil, err
	}
	if err := r.healthy(ctx); err != nil {
		return nil, err
	}
	r.Log.Info("preparing", "accounts", r.manifest.Shape.Accounts(), "groups", r.manifest.Shape.Groups(), "workers", len(r.crew.clients))
	setup := worker.Setup{
		Run: r.manifest.Run, Shape: r.manifest.Shape, Gateways: r.Site.Gateways, Codes: r.Site.OTP,
		FirstNumber: r.manifest.FirstNumber, PerSecond: r.Site.AccountsPerSecond, Calls: r.Site.Calls,
	}
	if r.manifest.Shape.Daily {
		setup.Talk = talk.Daily(r.manifest.Shape.Seed)
		r.out.whole(WorkloadFile, setup.Talk)
	}
	if r.quest != nil && r.Money != nil {
		r.out.whole(PricesFile, r.Money)
	}
	say := sometimes(10*time.Second, func(step string, done, of int, trouble string) {
		r.Log.Info("preparing", "step", step, "done", done, "of", of, "trouble", trouble)
	})
	if err := r.crew.prepare(ctx, setup, say); err != nil {
		return nil, fmt.Errorf("prepare: %w", err)
	}

	r.begin()
	if over := r.start.Add(r.timeline.Length()).Sub(r.End); !r.End.IsZero() && over > 0 {
		r.decide("the time ends before the plan", fmt.Sprintf("the last %v of it will be missing", over.Round(time.Second)))
	}
	return r.perform(ctx)
}

// begin fixes the first second of the traffic.
func (r *run) begin() {
	r.start = time.Now().Add(r.pace.start)
	r.manifest.Start = r.start
	if r.quest != nil && r.quest.searcher == nil { // a later controller has one already
		r.manifest.Extra = r.extra()
		r.quest.searcher = search.For(r.timeline, r.manifest.Extra)
	}
	r.out.whole(ManifestFile, r.manifest)
}

// extra is how much longer than the plan the load may last: the end never moves.
func (r *run) extra() time.Duration {
	extra := r.Extra
	if !r.End.IsZero() {
		extra = min(extra, r.End.Sub(r.start)-r.timeline.Length())
	}
	return max(extra, 0).Truncate(time.Second)
}

// perform plays the run to its end. From here on, everything must end in order,
// also when ctx is over.
func (r *run) perform(ctx context.Context) (*Result, error) {
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	var polls sync.WaitGroup
	play := r.play
	if r.quest != nil {
		play = r.seek
	}
	stopped := play(ctx, work, &polls)
	if r.quest != nil {
		r.unload(stopped)
	}
	caughtUp := r.end(work)
	cancel()
	polls.Wait()
	return r.judge(context.WithoutCancel(ctx), stopped, caughtUp)
}

// healthy waits until the monitor has nothing against a run.
func (r *run) healthy(ctx context.Context) error {
	if r.Watch == nil {
		return nil
	}
	for end := time.Now().Add(healthyIn); ; sleep(ctx, pollLimit) {
		why, err := r.Watch.Ready(ctx)
		switch {
		case err == nil && why == "":
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case time.Now().After(end) && err != nil:
			return fmt.Errorf("nobody watches the backend: %w", err)
		case time.Now().After(end):
			return fmt.Errorf("the backend is not healthy, so there is no run: %s", why)
		}
	}
}

func sometimes(each time.Duration, f func(string, int, int, string)) func(string, int, int, string) {
	var last time.Time
	return func(step string, done, of int, trouble string) {
		if time.Since(last) >= each {
			last = time.Now()
			f(step, done, of, trouble)
		}
	}
}

func (r *run) elapsed() time.Duration { return time.Since(r.start) }

func (r *run) decide(what, why string) {
	r.Log.Info(what, "why", why, "at_s", int(r.elapsed().Seconds()))
	r.out.line(DecisionsFile, Decision{time.Now(), r.elapsed().Seconds(), what, why})
}

// broken notes the first problem of the load tool. It ends the run.
func (r *run) broken(why string) {
	if r.isNews(func() bool { return r.fault == "" || r.urgent == "" }) {
		_ = r.journal.write(entry{Known: &known{Fault: why}}, true) // it ends anyway
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fault == "" {
		r.fault = why
	}
	if r.urgent == "" {
		r.urgent = why
	}
}

// must notes why the run has to end now.
func (r *run) must(why string) {
	if r.isNews(func() bool { return r.urgent == "" }) {
		_ = r.journal.write(entry{Known: &known{Urgent: why}}, true)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.urgent == "" {
		r.urgent = why
	}
}

func (r *run) isNews(f func() bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return f()
}

// bear notes once for each key what a run with GoOn survives. It is false for
// all other runs: they must end.
func (r *run) bear(key, why string, tool bool) bool {
	if !r.GoOn {
		return false
	}
	if r.note(key, why, tool, r.elapsed()) {
		r.decide("going on although something is wrong", why)
	}
	return true
}

// note adds a sign, if there is none with this key.
func (r *run) note(key, why string, tool bool, at time.Duration) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.borne[key] {
		return false
	}
	r.borne[key] = true
	r.signs = append(r.signs, Sign{at.Seconds(), tool, why})
	return true
}

// lose goes on without a worker, but not without many. What it has written may
// be missing in the audit, so the run is not valid as a whole.
func (r *run) lose(i int, why string) {
	if !r.bear("worker "+r.crew.names[i], why, true) {
		r.broken(why)
		return
	}
	r.mu.Lock()
	r.lost[i] = true
	if r.fault == "" {
		r.fault = why
	}
	many := float64(len(r.lost)) > lostMost*float64(len(r.crew.names))
	r.mu.Unlock()
	if many {
		r.must("too many workers are lost: " + why)
	}
}

func (r *run) hurry() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.urgent
}

// play goes through the plan. It returns why it ended early, or "".
func (r *run) play(ctx, work context.Context, polls *sync.WaitGroup) (stopped string) {
	t := r.timeline
	drill, over := context.WithCancel(work)
	defer over()
	cut := func(why string) string {
		over()
		r.cut(work, why)
		return why
	}
	var last time.Time
	for i := 0; i < len(t); {
		j := i + 1
		for j < len(t) && t[j].Chained {
			j++
		}
		first, end, err := r.place(work, t[i:j])
		if err != nil {
			r.broken(err.Error())
		}
		last = end
		if i == 0 {
			polls.Go(func() { r.poll(work) })
			polls.Go(func() { r.alarms(work) })
		}
		if t[i].Drill == plan.Pause && r.Pause != nil {
			polls.Go(func() { r.pause(drill, end) })
		}
		if why := r.wait(ctx, end.Add(-decideAhead)); why != "" {
			return cut(why)
		}
		why := r.look(first)
		switch {
		case why == "":
			i = j
		case r.GoOn, t[i].Descent:
			r.decide("going on although a goal was missed", why)
			i = j
		default:
			i = t.DescentFrom(j - 1)
			r.decide("no more load is added", why)
		}
	}
	if why := r.wait(ctx, last); why != "" {
		return cut(why)
	}
	return ""
}

// place sends stages that follow the last one. It returns the number of the
// first, and when they are over.
func (r *run) place(ctx context.Context, stages []plan.Stage) (first int, end time.Time, err error) {
	var late time.Duration
	p := placing{}
	r.mu.Lock()
	if r.quest != nil {
		p.Held = r.quest.held
	}
	first = len(r.placed)
	for i, s := range stages {
		n := len(r.placed)
		if n == 0 {
			x := newStep(worker.Command{Stage: s, Start: r.start, Before: s.Level})
			x.held = p.Held
			r.placed = append(r.placed, x)
			continue
		}
		next := r.placed[n-1].after(s)
		if now := time.Now(); i == 0 && next.Start.Before(now) {
			// This machine stood still, or a lost worker took long to give up. The
			// workers would write all messages since then at once.
			late = now.Sub(next.Start)
			at := r.moment(now.Add(stopIn))
			if last := &r.placed[n-1]; r.quest != nil && shortened(*last) {
				// The workers did not know yet that it ends early, so it has gone on.
				last.until = earlier(at, last.Start.Add(last.Stage.Length()))
				next = last.after(s)
			}
			next.Start = at
			next = newStep(next.Command)
		}
		next.held = p.Held
		r.placed = append(r.placed, next)
	}
	placed := slices.Clone(r.placed[first:])
	if first > 0 {
		p.Until = r.placed[first-1].until
	}
	r.mu.Unlock()
	if err := r.intend(p, placed); err != nil {
		return first, placed[len(placed)-1].until, err
	}
	if late > 0 {
		r.decide("the next stage begins later", fmt.Sprintf("the controller is %v late", late.Round(time.Millisecond)))
	}
	return first, placed[len(placed)-1].until, r.send(ctx, placed)
}

// moment is the first whole second of the traffic from a time on. People who
// behave as on a real day write at random moments of a second, so in such a run no
// stage may begin inside of one.
func (r *run) moment(at time.Time) time.Time {
	if r.quest == nil {
		return at
	}
	since := at.Sub(r.start)
	if whole := since.Truncate(time.Second); whole < since {
		return r.start.Add(whole + time.Second)
	}
	return at
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// intend writes stages into the journal, before a worker is told about them.
func (r *run) intend(p placing, stages []step) error {
	for _, s := range stages {
		p.Stages = append(p.Stages, s.Command)
	}
	return r.keep(entry{Placed: &p})
}

func (r *run) send(ctx context.Context, placed []step) error {
	for _, s := range placed {
		r.out.line(StagesFile, Placed{s.Command, s.Start.Sub(r.start).Seconds()})
		l := s.Stage.Level
		r.decide("stage "+s.Stage.Name, fmt.Sprintf("from %s: %d users, %.4g messages/s, %d calls, %d group calls", s.Start.Sub(r.start).Round(time.Second), l.Users, l.Sends, l.PairCalls, l.GroupRooms))
	}
	return r.command(ctx, placed)
}

// command tells the workers. One that knows the stages already changes nothing.
func (r *run) command(ctx context.Context, placed []step) error {
	commands := make([]worker.Command, 0, len(placed))
	for _, s := range placed {
		commands = append(commands, s.Command)
	}
	errs := r.crew.each(ctx, func(ctx context.Context, _ int, w *worker.Client) error { return w.Follow(ctx, commands) })
	if !r.GoOn {
		err := errors.Join(errs...)
		if err == nil {
			r.jot(entry{Sent: &sent{placed[0].Index}})
		}
		return err
	}
	for i, err := range errs {
		if err != nil {
			r.lose(i, "worker "+err.Error())
		}
	}
	return nil
}

// cut takes the load away at once.
func (r *run) cut(ctx context.Context, why string) {
	r.decide("the run is stopped", why)
	_ = r.journal.write(entry{Halted: &halted{why}}, true) // the load must go in any case
	r.mu.Lock()
	last := r.trim(r.moment(time.Now().Add(stopIn)))
	stop := last.after(plan.Stage{Name: "stop", Hold: r.pace.stop, Descent: true, Check: plan.CheckNone, Level: plan.Level{Users: 2, Senders: 2, Sends: plan.Probe}})
	r.placed = append(r.placed, stop)
	r.mu.Unlock()
	_ = r.intend(placing{Until: last.until}, []step{stop})
	if err := r.send(ctx, []step{stop}); err != nil {
		r.broken(err.Error()) // the others have stopped
	}
	sleep(ctx, time.Until(stop.until))
}

// trim ends the last stage at a time, and forgets those that begin later. It
// returns the stage. It needs mu.
func (r *run) trim(at time.Time) step {
	for len(r.placed) > 1 && !r.placed[len(r.placed)-1].Start.Before(at) {
		r.placed = r.placed[:len(r.placed)-1]
	}
	last := &r.placed[len(r.placed)-1]
	if at.Before(last.Start) {
		at = last.Start.Add(time.Second)
	}
	if at.Before(last.until) {
		last.until = at
	}
	return *last
}

const (
	byHand    = "stopped by hand"
	outOfTime = "the time for the test is over"
)

// wait sleeps, but returns early when something is wrong.
func (r *run) wait(ctx context.Context, until time.Time) string {
	why, _ := r.waitOr(ctx, until, func() string { return "" })
	return why
}

// waitOr is wait, but it also ends when the stage must end early.
func (r *run) waitOr(ctx context.Context, until time.Time, early func() string) (stop, ended string) {
	every := time.NewTicker(200 * time.Millisecond)
	defer every.Stop()
	for time.Now().Before(until) {
		select {
		case <-ctx.Done():
			return byHand, ""
		case <-every.C:
		}
		if why := r.hurry(); why != "" {
			return why, ""
		}
		if why := early(); why != "" {
			return "", why
		}
		if !r.End.IsZero() && time.Now().After(r.End) {
			return outOfTime, ""
		}
	}
	return r.hurry(), ""
}

// poll asks all workers for their state and their numbers once a second.
func (r *run) poll(ctx context.Context) {
	n := len(r.crew.clients)
	next, heard, busy := make([]int, n), make([]time.Time, n), make([]time.Time, n)
	away := make([]bool, n) // nobody waits for the windows of these
	patience := r.pace.silent
	if r.GoOn {
		patience *= 3
	}
	for i := range n {
		heard[i] = time.Now()
	}
	r.mu.Lock()
	pending, done := map[int]*stats.Window{}, len(r.windows) // another controller can have got the first ones
	r.mu.Unlock()
	for i := range next {
		next[i] = done
	}
	every := time.NewTicker(pollEvery)
	defer every.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
		var g sync.WaitGroup
		var mu sync.Mutex
		began := time.Now()
		for i, w := range r.crew.clients {
			g.Go(func() {
				ctx, cancel := context.WithTimeout(ctx, pollLimit)
				defer cancel()
				s, err := w.Status(ctx)
				var windows []stats.Window
				if err == nil {
					windows, err = w.Windows(ctx, next[i])
				}
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					if time.Since(began) > 2*pollLimit { // no request takes so long: this process has stood still
						heard[i] = time.Now()
						return
					}
					if quiet := time.Since(heard[i]); quiet > patience && ctx.Err() == nil || quiet > patience+pollLimit {
						away[i] = true
						r.lose(i, fmt.Sprintf("worker %s is silent", r.crew.names[i]))
					}
					return
				}
				heard[i], away[i] = time.Now(), belongs(s, r.manifest.Run) != nil
				r.health(i, s, &busy[i])
				for _, x := range windows {
					next[i] = x.Index + 1
					if x.Index < done {
						continue // it was away for too long
					}
					if pending[x.Index] == nil {
						pending[x.Index] = &stats.Window{}
					}
					pending[x.Index].Merge(x)
				}
			})
		}
		g.Wait()
		complete := func(index int) bool {
			for i := range n {
				if !away[i] && next[i] <= index {
					return false
				}
			}
			return pending[index] != nil
		}
		for ; complete(done); done++ {
			r.window(*pending[done])
			delete(pending, done)
		}
	}
}

func (r *run) health(i int, s worker.Status, busy *time.Time) {
	name := r.crew.names[i]
	if s.Trouble != "" {
		r.mu.Lock()
		r.trouble = name + ": " + s.Trouble
		r.mu.Unlock()
	}
	switch gone := belongs(s, r.manifest.Run); {
	case gone != nil:
		r.lose(i, fmt.Sprintf("worker %s: %v", name, gone))
	case s.Error != "":
		r.lose(i, fmt.Sprintf("worker %s: %s", name, s.Error))
	case s.Halted != "":
		r.lose(i, fmt.Sprintf("worker %s has stopped writing: %s", name, s.Halted))
	case s.CPU < busyMost:
		*busy = time.Time{}
	case busy.IsZero():
		*busy = time.Now()
	case time.Since(*busy) > busyFor && r.quest != nil:
		r.mark(r.elapsed(), mark{key: "busy " + name, health: search.Invalid, ceiling: search.Tool, why: fmt.Sprintf("worker %s is too busy: %.0f%% of its processors", name, 100*s.CPU)})
	case time.Since(*busy) > busyFor:
		if why := fmt.Sprintf("worker %s is too busy: %.0f%% of its processors", name, 100*s.CPU); !r.bear("busy "+name, why, true) {
			r.broken(why)
		}
	}
	if len(s.Problems) > 0 {
		var list []string
		for what, n := range s.Problems {
			list = append(list, fmt.Sprintf("%s (%d)", what, n))
		}
		slices.Sort(list)
		if why := "the backend breaks the contract: " + strings.Join(list, ", "); r.quest != nil {
			r.critical(r.elapsed(), search.Goal, why)
		} else if !r.bear("contract", why, false) {
			r.must(why)
		}
	}
}

// window takes ten complete seconds.
func (r *run) window(w stats.Window) {
	r.mu.Lock()
	r.windows = append(r.windows, w)
	n := len(r.windows)
	trouble := r.trouble
	r.trouble = ""
	r.mu.Unlock()
	r.out.line(WindowsFile, w)
	l := r.brief(w)
	r.out.line(RunFile, l)
	r.Log.Info("ten seconds", "at_s", int(l.Elapsed), "stage", l.Stage, "users", l.Users, "send_rps", l.SendRPS, "copies_rps", l.CopiesRPS,
		"ack_p99_ms", l.AckP99, "failure_pct", l.FailurePct, "calls", l.AudioCalls+l.VideoCalls+l.GroupPeople, "trouble", trouble)

	if r.quest != nil {
		r.inspect(w)
		return
	}
	if why := gate.Breach([]stats.Window{w}); why != "" {
		if what, _, _ := strings.Cut(why, " ("); !r.bear(what, why, false) {
			r.must(why)
		}
	}
	// Two bad minutes in a row end the run. Waves and bursts have rules of
	// their own.
	if n%minute != 0 || n < 2*minute {
		return
	}
	if r.GoOn {
		r.failed(n)
	}
	r.mu.Lock()
	last := slices.Clone(r.windows[n-2*minute:])
	usual := !slices.ContainsFunc(last, func(w stats.Window) bool { return !r.usual(w) })
	r.mu.Unlock()
	if first, second := gate.Trouble(last[:minute]), gate.Trouble(last[minute:]); usual && first != "" && second != "" {
		if why := "two bad minutes: " + second; !r.bear("two bad minutes", why, false) {
			r.must(why)
		}
	}
}

// brief is the line of a window for the charts.
func (r *run) brief(w stats.Window) Line {
	from, to := time.Duration(w.Index)*stats.Width, time.Duration(w.Index+1)*stats.Width
	r.mu.Lock()
	stage, want := r.stageAt(from).Stage.Name, r.levelAt(to)
	r.mu.Unlock()
	return line(w, stage, want, r.planned(from, to))
}

// failed ends a run with GoOn when the backend does not come back: also between
// the waves, it confirms less than half of the messages.
func (r *run) failed(n int) {
	if n < deadAfter*minute {
		return
	}
	r.mu.Lock()
	last := slices.Clone(r.windows[n-deadAfter*minute:])
	r.mu.Unlock()
	for m := range slices.Chunk(last, minute) {
		if gate.Works(m) {
			return
		}
	}
	why := fmt.Sprintf("the backend has failed: for %d minutes it has confirmed less than half of the messages", deadAfter)
	r.mu.Lock()
	if r.dead == "" {
		// The middle of the first of these minutes: the stage that broke the backend
		// can have begun in it. The plan has gone on to more load since then.
		r.dead, r.died = why, time.Duration(n-deadAfter*minute)*stats.Width+time.Minute/2
	}
	r.mu.Unlock()
	r.must(why)
}

// stageAt is the stage at a time since the start. It needs mu.
func (r *run) stageAt(at time.Duration) step {
	for i := len(r.placed) - 1; i > 0; i-- {
		if !r.start.Add(at).Before(r.placed[i].Start) {
			return r.placed[i]
		}
	}
	return r.placed[0]
}

// levelAt is the load that the plan wants just before a time since the start. It
// needs mu.
func (r *run) levelAt(at time.Duration) plan.Level {
	return r.stageAt(at - time.Millisecond).level(r.start.Add(at))
}

// usual reports whether a window has neither more load than the backend must
// bear nor a drill. It needs mu.
func (r *run) usual(w stats.Window) bool {
	from := time.Duration(w.Index) * stats.Width
	for _, at := range []time.Duration{from, from + stats.Width - time.Millisecond} {
		if s := r.stageAt(at).Stage; !steady(s) || overloads(s) {
			return false
		}
	}
	return true
}

// steady reports whether a stage has a load that the backend must bear from the
// first second to the last.
func steady(s plan.Stage) bool {
	return s.Wave == 0 && s.Check == plan.CheckHold && s.Drill == plan.NoDrill
}

// planned is how many messages the plan has between two times since the start.
func (r *run) planned(from, to time.Duration) (n float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.placed {
		n += s.sent(r.start.Add(to)) - s.sent(r.start.Add(from))
	}
	return n
}

func (r *run) alarms(ctx context.Context) {
	if r.Watch == nil {
		return
	}
	every := time.NewTicker(r.pace.alarm)
	defer every.Stop()
	heard := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-every.C:
		}
		why, err := r.Watch.Alarm(ctx)
		switch {
		case err == nil:
			heard = time.Now()
			if why == "" {
				continue
			}
			if !r.GoOn {
				r.must(why)
				continue
			}
			for _, one := range strings.Split(why, "; ") {
				r.bear(one, one, false)
			}
		case time.Since(heard) > 3*r.pace.silent && ctx.Err() == nil:
			if why := "the monitor is silent, so nobody watches the backend"; !r.bear("monitor", why, true) {
				r.broken(why)
			}
		}
	}
}

func (r *run) pause(ctx context.Context, end time.Time) {
	length := time.Until(end)
	select {
	case <-ctx.Done():
		return
	case <-time.After(length / 4):
	}
	r.decide("a Chat master is paused", "")
	if err := r.Pause(ctx); err != nil && ctx.Err() == nil {
		r.decide("the pause did not work", err.Error())
		r.mu.Lock()
		r.undone = "no Chat master was paused: " + err.Error()
		r.mu.Unlock()
	}
}

// isClosed reports whether all windows have come that will ever come.
func (r *run) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

// between are the complete windows between two times since the start.
func (r *run) between(from, to time.Duration) []stats.Window {
	r.mu.Lock()
	defer r.mu.Unlock()
	first := int((from + stats.Width - 1) / stats.Width)
	last := min(int(to/stats.Width), len(r.windows))
	if first >= last {
		return nil
	}
	return slices.Clone(r.windows[first:last])
}

// look judges the stages from a number on, with the windows that are there, and
// once more the one before, whose last windows were not there yet. It returns
// why there should be no more load, or "".
func (r *run) look(first int) string {
	var why []string
	for _, g := range r.groups() {
		last := g[len(g)-1]
		if last.Index < first-1 {
			continue
		}
		s := r.score(g)
		if last.Index < first {
			s.Name += " at its end"
			if last.Stage.Descent {
				continue
			}
		} else if s.Verdict != Watched {
			r.decide(s.Name+": "+s.Verdict, s.Why)
		}
		switch s.Verdict {
		case Missed, string(gate.Broken):
			why = append(why, s.Name+": "+s.Why)
		case Useless:
			if why := s.Name + ": " + s.Why; !r.bear(useless(s), why, true) {
				r.broken(why)
			}
		}
	}
	return strings.Join(why, "; ")
}

// useless is the key of a sign: a stage is judged up to three times, each time
// with more windows and so with other numbers.
func useless(s StageResult) string { return fmt.Sprintf("stage %d", s.Index) }

// groups are the stages that are judged together: those of a wave. All others
// are alone.
func (r *run) groups() (all [][]step) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, s := range r.placed {
		if n := len(all); i > 0 && s.Stage.Wave > 0 && s.Stage.Wave == r.placed[i-1].Stage.Wave {
			all[n-1] = append(all[n-1], s)
		} else {
			all = append(all, []step{s})
		}
	}
	return all
}

// score judges a group with the windows that are there.
func (r *run) score(g []step) StageResult {
	first, last := g[0], g[len(g)-1]
	begin, end := first.Start.Sub(r.start), last.until.Sub(r.start)
	if first.Stage.Phase != plan.NoPhase {
		return r.grade(last).StageResult
	}
	s := StageResult{Name: first.Stage.Name, Index: first.Index, Wave: first.Stage.Wave, Level: first.Stage.Level, From: begin.Seconds(), To: end.Seconds(), Verdict: Watched}
	if s.Wave > 0 {
		r.wave(&s, begin, last, end)
		return s
	}
	from := begin + first.Stage.Ramp
	switch {
	case first.Stage.Check == plan.CheckNone:
		return s
	case first.Stage.Check == plan.CheckLate:
		from += first.Stage.Hold / 2
	case first.Stage.Hold >= 3*stats.Width:
		from += stats.Width // for the last users to connect, and the last calls
	}
	if first.until.Before(first.Start.Add(first.Stage.Length())) {
		return s // the run was stopped in it
	}
	windows := r.between(from, end)
	if len(windows) == 0 {
		if _, each := EachOf(r.manifest.Profile, first.Stage); each && r.isClosed() {
			s.Checks = gate.Judge(nil, gate.Want{}, r.Limits)
			s.Verdict, s.Why = sumUp(s.Checks)
		}
		return s
	}
	want := gate.Want{
		Level: s.Level, Messages: r.planned(time.Duration(windows[0].Index)*stats.Width, time.Duration(windows[len(windows)-1].Index+1)*stats.Width),
		Cohorts: fleet.Cohorts(s.Level.PairCalls, s.Level.GroupRooms, r.Site.Calls.Relay != calls.NoRelay, r.Site.Calls.Video),
	}
	s.Checks, s.Minutes = r.hold(first, windows, want)
	s.Verdict, s.Why = sumUp(s.Checks)
	return s
}

// sumUp makes one verdict of all checks.
func sumUp(checks []gate.Check) (verdict, why string) {
	var list []string
	for _, c := range gate.Failed(checks) {
		if c.Tool {
			return Useless, c.String()
		}
		list = append(list, c.String())
	}
	if len(list) > 0 {
		return Missed, strings.Join(list, ", ")
	}
	return Met, ""
}

// wave judges a wave together with its calm, which is the last stage.
func (r *run) wave(s *StageResult, begin time.Duration, calm step, end time.Duration) {
	s.Name = fmt.Sprintf("wave_%d", s.Wave)
	if calm.until.Before(calm.Start.Add(calm.Stage.Length())) || calm.Index == s.Index {
		s.Why = "the run was stopped in it"
		why := gate.Breach(r.between(begin, end))
		if why == "" {
			why = r.blame()
		}
		if why != "" {
			s.Verdict, s.Why = string(gate.Broken), why
		}
		return
	}
	quiet := calm.Start.Sub(r.start)
	wave, peak := r.between(begin, quiet+stats.Width-1), 0
	r.mu.Lock()
	for _, w := range wave { // what a window can have seen: the highest point can be between two
		peak = max(peak, r.levelAt(time.Duration(w.Index+1)*stats.Width).Users)
	}
	r.mu.Unlock()
	verdict, why := gate.Wave(wave, r.between(quiet+calm.Stage.Ramp+stats.Width, end), peak, calm.Stage.Level.Users, r.Limits)
	s.Verdict, s.Why = string(verdict), why
}

// blame is what the backend did wrong so that the run had to end, or "".
func (r *run) blame() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fault != "" {
		return ""
	}
	return r.urgent
}

// end waits for the last answers, lets everybody catch up and closes the
// evidence. It reports whether everybody who was away has tried to catch up. Who
// could not is in the evidence.
func (r *run) end(ctx context.Context) (caughtUp bool) {
	r.decide("the last answers", "")
	r.last(ctx, drained, worker.Drained, drainMost+spare, func(ctx context.Context, _ int, w *worker.Client) error { return w.Drain(ctx, drainMost) })
	r.mu.Lock()
	fault := r.fault
	r.mu.Unlock()
	if fault != "" && !r.GoOn {
		r.decide("nobody catches up", "the run is not valid anyway")
	} else {
		r.backlog(ctx)
		r.decide("everybody who was away catches up", "")
		paces := r.crew.paces(r.manifest.Shape, r.Site.CatchUpPerSecond)
		missing, ok := r.last(ctx, caught, worker.CaughtUp, catchUpMost+spare, func(ctx context.Context, i int, w *worker.Client) error {
			return w.CatchUp(ctx, paces[i], catchUpMost)
		})
		if caughtUp = ok; missing > 0 {
			r.decide("not everybody has caught up", fmt.Sprintf("%d users are missing", missing))
		}
	}
	r.last(ctx, "finish", worker.Finished, finishMost, func(ctx context.Context, _ int, w *worker.Client) error { return w.Finish(ctx) })
	sleep(ctx, 2*pollEvery+pollLimit/5) // for the last windows
	return caughtUp
}

// last does one of the last steps with all workers. One that fails does not stop
// the others: what they know can show why. It returns how much was not done.
func (r *run) last(ctx context.Context, name string, state worker.State, limit time.Duration, do action) (missing int, ok bool) {
	if before, known := r.spot.done[name]; known {
		return before.Missing, before.OK
	}
	errs := r.crew.each(ctx, do)
	n, of := r.crew.await(ctx, goal{state: state, run: r.manifest.Run, limit: limit}, errs, false)
	missing, ok = of-n, true
	if err := errors.Join(errs...); err != nil {
		r.broken(name + ": " + err.Error())
		ok = false
	}
	r.jot(entry{Done: &done{name, missing, ok}})
	return missing, ok
}

// backlog waits until the backend has delivered what it has taken.
func (r *run) backlog(ctx context.Context) {
	if r.Watch == nil {
		sleep(ctx, r.pace.start)
		return
	}
	end, zeros := time.Now().Add(backlogMost), 0
	var unknown error
	for time.Now().Before(end) && zeros < 3 {
		n, err := r.Watch.Backlog(ctx)
		if unknown = err; err != nil || n > 0 {
			zeros = 0
		} else {
			zeros++
		}
		sleep(ctx, r.pace.alarm)
	}
	switch why := fmt.Sprintf("the backend still has work waiting %v after the load: copies that are missing can be in it", backlogMost); {
	case zeros == 3:
	case unknown != nil:
		r.decide("nobody knows whether the backend still has work waiting", unknown.Error())
	case !r.bear("waiting", why, false):
		r.decide(why, "")
	}
}

// sum judges all stages once more, now with all windows, and calls fail for each that
// makes the run fail. fault is why nothing counts because the load tool did not do its
// part, or "".
func (r *run) sum(res *Result, fail func(why string)) (fault string) {
	groups := r.groups()
	for _, g := range groups {
		res.Stages = append(res.Stages, r.score(g))
	}
	for i, g := range groups {
		s, last := res.Stages[i], g[len(g)-1]
		stage := last.Stage
		if !r.strict(last, s.Verdict) && (sought(stage, s) || overcome(stage, s, res.Stages[i+1:]) || last.held != "" && s.Verdict != Met) {
			continue // it is an answer, or something was being repaired: no failure
		}
		switch s.Verdict {
		case Met, string(gate.Fine):
			if stage.Phase != plan.NoPhase && stage.Hold == 0 {
				continue // nobody has held it
			}
			if b := res.Best; b == nil || s.Level.Sends >= b.Level.Sends && s.Level.Users >= b.Level.Users {
				res.Best = &s
			}
		case Missed:
			fail(s.Name + ": " + s.Why)
		case Useless:
			if why := s.Name + ": " + s.Why; r.quest != nil {
				fail(why) // the other stages still say something
			} else if r.GoOn {
				r.note(useless(s), why, true, time.Duration(s.To*float64(time.Second)))
			} else if fault == "" {
				fault = why
			}
		case string(gate.Broken):
			if res.Broke == nil {
				res.Broke = &s
			}
		}
	}
	return fault
}

// judge collects the evidence and says how the run went.
func (r *run) judge(ctx context.Context, stopped string, caughtUp bool) (*Result, error) {
	if r.quest != nil {
		r.tell() // with the last windows
	}
	r.mu.Lock()
	r.closed = true
	fault, urgent, undone, dead, died := r.fault, r.urgent, r.undone, r.dead, r.died
	r.mu.Unlock()
	res := &Result{RunID: r.manifest.RunID, Verdict: audit.Pass, Stopped: stopped, Seconds: r.elapsed().Seconds()}
	fail := func(why string) {
		res.Why = append(res.Why, why)
		if res.Verdict == audit.Pass {
			res.Verdict = audit.Fail
		}
	}
	if why := r.sum(res, fail); fault == "" {
		fault = why
	}
	if r.quest != nil && (res.Best == nil || res.Best.Level.Users <= 2) {
		fail("no load with more than the first two users was healthy")
	}
	r.mu.Lock()
	if s := stageOf(res.Stages, died); dead != "" && s != nil { // this counts more than a wave after which it went on
		broke := *s
		broke.Why, broke.Level = dead, r.levelAt(died)
		res.Broke = &broke
	}
	res.Signs = slices.Clone(r.signs)
	r.mu.Unlock()
	slices.SortStableFunc(res.Signs, func(a, b Sign) int { return cmp.Compare(a.Elapsed, b.Elapsed) })
	for _, tool := range []bool{false, true} {
		who := map[bool]string{false: "the backend", true: "the load tool"}[tool]
		if i := slices.IndexFunc(res.Signs, func(s Sign) bool { return s.Tool == tool }); i >= 0 {
			fail(fmt.Sprintf("first problem of %s, after %.0f s: %s", who, res.Signs[i].Elapsed, res.Signs[i].What))
		}
	}
	for _, why := range []string{urgent, undone, r.lame()} {
		if why != "" && why != fault {
			fail(why)
		}
	}
	if stopped == byHand {
		fail(byHand)
	}

	summaries, err := r.crew.collect(ctx, filepath.Join(r.Dir, EvidenceDir))
	if err != nil && fault == "" {
		fault = err.Error()
	}
	r.out.whole(SummariesFile, Summaries{CaughtUp: caughtUp, Workers: summaries})
	r.decide("the audit begins", "")
	report, err := Audit(r.Dir)
	unsent := int64(0)
	if err != nil {
		if fault == "" {
			fault = "audit: " + err.Error()
		}
	} else {
		res.Audit, unsent = report, report.Unsent
		if report.Verdict != audit.Pass {
			fail("audit: " + strings.Join(report.Why, ", "))
		}
		if report.Verdict == audit.Invalid && fault == "" {
			fault = "the evidence is not complete"
		}
	}
	if r.quest != nil {
		res.Axes = r.quest.searcher.Axes()
	}
	res.Whole = r.whole(unsent)
	for _, c := range gate.Failed(res.Whole) {
		fail(c.String())
	}
	if fault != "" {
		res.Verdict = audit.Invalid
		res.Why = append([]string{fault}, res.Why...)
	}
	// A search takes a missed step as an answer. A plan for the goal has only one question,
	// so a run that has not held the goal is no good run.
	if res.Goal = GoalOf(r.manifest.Profile, res); res.Goal != nil && !res.Goal.Held {
		fail("the goal was " + res.Goal.Verdict + ": " + res.Goal.Why)
	}
	r.decide("the run is "+string(res.Verdict), strings.Join(res.Why, "; "))
	r.out.whole(ResultFile, res)
	return res, nil
}

// stageOf is the stage, or the wave, at a time since the start.
func stageOf(stages []StageResult, at time.Duration) *StageResult {
	for i, s := range slices.Backward(stages) {
		if s.From <= at.Seconds() {
			return &stages[i]
		}
	}
	return nil
}

// whole judges the run as one.
func (r *run) whole(unsent int64) []gate.Check {
	r.mu.Lock()
	defer r.mu.Unlock()
	all := gate.Run{All: r.windows, Unsent: unsent, Pair: calls.Probes(r.placed[len(r.placed)-1].until.Sub(r.start), r.Site.Calls.Video)}
	if r.Site.Count(site.Media) == 0 {
		all.Pair = nil // nobody can call
	}
	for _, w := range r.windows {
		if r.usual(w) {
			all.Usual = append(all.Usual, w)
		}
	}
	for _, s := range r.placed {
		all.Waves = all.Waves || s.Stage.Wave > 0 || overloads(s.Stage)
	}
	return gate.Whole(all)
}

// Rescue ends a run whose controller has crashed: it brings the evidence that the
// workers still have into the folder of the run. Such a run is never valid, but
// it can show what has happened.
func Rescue(ctx context.Context, s *site.Site, token access.Token, dir string) (*Result, error) {
	var m Manifest
	if err := read(filepath.Join(dir, ManifestFile), &m); err != nil {
		return nil, err
	}
	res := &Result{RunID: m.RunID, Verdict: audit.Invalid, Why: []string{"the controller has ended before the run"}}
	c := newCrew(s, token)
	j, err := fence(c, dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = j.close() }()
	errs := c.each(ctx, func(ctx context.Context, _ int, w *worker.Client) error { return w.Finish(ctx) })
	c.await(ctx, goal{state: worker.Finished, run: m.Run, limit: finishMost}, errs, false)
	if err := os.MkdirAll(filepath.Join(dir, EvidenceDir), 0o700); err != nil {
		return nil, err
	}
	summaries, err := c.collect(ctx, filepath.Join(dir, EvidenceDir))
	if err = errors.Join(errors.Join(errs...), err); err != nil {
		res.Why = append(res.Why, strings.Split(err.Error(), "\n")...)
	}
	if err := write(filepath.Join(dir, SummariesFile), Summaries{Workers: summaries}); err != nil { // nobody has caught up
		return nil, err
	}
	if res.Stages, err = placed(filepath.Join(dir, StagesFile)); err != nil {
		res.Why = append(res.Why, err.Error())
	}
	if res.Audit, err = Audit(dir); err != nil {
		res.Why = append(res.Why, "audit: "+err.Error())
	} else if res.Audit.Verdict != audit.Pass {
		res.Why = append(res.Why, "audit: "+strings.Join(res.Audit.Why, ", "))
	}
	if _, err := os.Stat(filepath.Join(dir, ResultFile)); err == nil {
		return res, nil // the controller has written one
	}
	return res, write(filepath.Join(dir, ResultFile), res)
}

// Audit checks the evidence of a run in its folder.
func Audit(dir string) (*audit.Report, error) {
	var m Manifest
	var s Summaries
	if err := errors.Join(read(filepath.Join(dir, ManifestFile), &m), read(filepath.Join(dir, SummariesFile), &s)); err != nil {
		return nil, err
	}
	return audit.Run(audit.Input{
		Dir: filepath.Join(dir, EvidenceDir), Scratch: dir, Run: m.Run, Shape: m.Shape, Summaries: s.Workers, CaughtUp: s.CaughtUp,
	})
}
