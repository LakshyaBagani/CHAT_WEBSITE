package control

import (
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
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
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
}

// Options say how a run is done.
type Options struct {
	Site    *site.Site
	Token   access.Token
	Dir     string // for everything that the run writes
	Limits  gate.Limits
	GoOn    bool // to the next stage also after missed goals; for a laptop
	Seed    uint64
	Version string // of the code
	Watch   Watcher
	Log     *slog.Logger
	// Pause is called in the middle of the drill with a paused Chat master.
	Pause func(ctx context.Context) error

	timeline plan.Timeline // for tests
}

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
	catchUpMost = 20 * time.Minute
	finishMost  = 10 * time.Minute
	spare       = 2 * time.Minute // for a step that ends by itself
	alarmEvery  = 5 * time.Second
	healthyIn   = 5 * time.Minute                // a restart is forgotten after two
	minute      = int(time.Minute / stats.Width) // windows
)

// Manifest says what was run.
type Manifest struct {
	RunID       string        `json:"run_id"`
	Run         uint16        `json:"run"`
	Profile     string        `json:"profile"`
	Options     plan.Options  `json:"options"`
	Version     string        `json:"version"`
	Go          string        `json:"go"`
	Start       time.Time     `json:"start"`
	Shape       fleet.Shape   `json:"shape"`
	Timeline    plan.Timeline `json:"timeline"`
	Limits      gate.Limits   `json:"limits"`
	Calls       calls.Options `json:"calls"`
	FirstNumber int           `json:"first_number"`
	Workers     []site.Worker `json:"workers"`
	Agents      []site.Agent  `json:"agents,omitempty"`
}

// Result is the end of a run.
type Result struct {
	RunID   string        `json:"run_id"`
	Verdict audit.Verdict `json:"verdict"`
	Why     []string      `json:"why,omitempty"`
	Stopped string        `json:"stopped,omitempty"` // why it ended early
	Best    *StageResult  `json:"best,omitempty"`    // the most messages with all goals met
	Broke   *StageResult  `json:"broke,omitempty"`   // the wave that broke the backend
	Stages  []StageResult `json:"stages"`
	Whole   []gate.Check  `json:"whole,omitempty"` // what no stage can show
	Audit   *audit.Report `json:"audit,omitempty"`
	Seconds float64       `json:"seconds"`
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
	fault   string         // of the load tool: the run is not valid
	urgent  string         // why the run must end now
	undone  string         // what the plan has, but did not happen
	trouble string         // a request of a worker that has just gone wrong
}

// step is a stage that the workers know.
type step struct {
	worker.Command

	until time.Time // its end, or earlier if the run was stopped in it
}

func newStep(c worker.Command) step { return step{c, c.Start.Add(c.Stage.Length())} }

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
	if shape.Pairs+shape.Rooms > 0 && shape.Medias == 0 {
		return nil, errors.New("the plan has calls, but there is no worker for media")
	}
	out, err := newOutput(o.Dir)
	if err != nil {
		return nil, err
	}
	r := &run{Options: o, crew: newCrew(o.Site, o.Token), timeline: t, out: out}
	r.manifest = Manifest{
		RunID: o.Site.RunID, Run: uint16(1 + rand.IntN(1<<12-1)), Profile: o.Site.Profile, Options: o.Site.Options, Version: o.Version, Go: runtime.Version(),
		Shape: shape, Timeline: t, Limits: o.Limits, Calls: o.Site.Calls, FirstNumber: rand.IntN(phone.Numbers/1000) * 1000,
		Workers: o.Site.Ordered(), Agents: o.Site.Agents,
	}
	result, err := r.do(ctx)
	return result, errors.Join(err, out.close())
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
	say := sometimes(10*time.Second, func(step string, done, of int, trouble string) {
		r.Log.Info("preparing", "step", step, "done", done, "of", of, "trouble", trouble)
	})
	if err := r.crew.prepare(ctx, setup, say); err != nil {
		return nil, fmt.Errorf("prepare: %w", err)
	}

	r.start = time.Now().Add(startIn)
	r.manifest.Start = r.start
	r.out.whole(ManifestFile, r.manifest)
	// From here on, everything must end in order, also when ctx is over.
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	var polls sync.WaitGroup
	stopped := r.play(ctx, work, &polls)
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
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.urgent == "" {
		r.urgent = why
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
		case r.GoOn && t[i].Wave == 0, t[i].Descent:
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
	r.mu.Lock()
	first = len(r.placed)
	for _, s := range stages {
		if n := len(r.placed); n > 0 {
			r.placed = append(r.placed, r.placed[n-1].after(s))
		} else {
			r.placed = append(r.placed, newStep(worker.Command{Stage: s, Start: r.start, Before: s.Level}))
		}
	}
	placed := slices.Clone(r.placed[first:])
	r.mu.Unlock()
	return first, placed[len(placed)-1].until, r.send(ctx, placed)
}

func (r *run) send(ctx context.Context, placed []step) error {
	commands := make([]worker.Command, 0, len(placed))
	for _, s := range placed {
		commands = append(commands, s.Command)
		r.out.line(StagesFile, Placed{s.Command, s.Start.Sub(r.start).Seconds()})
		l := s.Stage.Level
		r.decide("stage "+s.Stage.Name, fmt.Sprintf("from %s: %d users, %.4g messages/s, %d calls, %d group calls", s.Start.Sub(r.start).Round(time.Second), l.Users, l.Sends, l.PairCalls, l.GroupRooms))
	}
	return errors.Join(r.crew.each(ctx, func(ctx context.Context, _ int, w *worker.Client) error { return w.Follow(ctx, commands) })...)
}

// cut takes the load away at once.
func (r *run) cut(ctx context.Context, why string) {
	r.decide("the run is stopped", why)
	at := time.Now().Add(stopIn)
	r.mu.Lock()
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
	stop := last.after(plan.Stage{Name: "stop", Hold: stopFor, Descent: true, Check: plan.CheckNone, Level: plan.Level{Users: 2, Senders: 2, Sends: plan.Probe}})
	r.placed = append(r.placed, stop)
	r.mu.Unlock()
	if err := r.send(ctx, []step{stop}); err != nil {
		r.broken(err.Error()) // the others have stopped
	}
	sleep(ctx, time.Until(stop.until))
}

const byHand = "stopped by hand"

// wait sleeps, but returns early when something is wrong.
func (r *run) wait(ctx context.Context, until time.Time) string {
	every := time.NewTicker(200 * time.Millisecond)
	defer every.Stop()
	for time.Now().Before(until) {
		select {
		case <-ctx.Done():
			return byHand
		case <-every.C:
		}
		if why := r.hurry(); why != "" {
			return why
		}
	}
	return r.hurry()
}

// poll asks all workers for their state and their numbers once a second.
func (r *run) poll(ctx context.Context) {
	n := len(r.crew.clients)
	next, heard, busy := make([]int, n), make([]time.Time, n), make([]time.Time, n)
	for i := range n {
		heard[i] = time.Now()
	}
	pending := map[int]*waiting{}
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
					if quiet := time.Since(heard[i]); quiet > silentMost && ctx.Err() == nil || quiet > silentMost+pollLimit {
						r.broken(fmt.Sprintf("worker %s is silent", r.crew.names[i]))
					}
					return
				}
				heard[i] = time.Now()
				r.health(i, s, &busy[i])
				for _, x := range windows {
					next[i] = x.Index + 1
					if pending[x.Index] == nil {
						pending[x.Index] = &waiting{}
					}
					pending[x.Index].Merge(x)
					pending[x.Index].from++
				}
			})
		}
		g.Wait()
		r.mu.Lock()
		done := len(r.windows)
		r.mu.Unlock()
		for ; pending[done] != nil && pending[done].from == n; done++ {
			r.window(pending[done].Window)
			delete(pending, done)
		}
	}
}

// waiting is a window that not all workers have finished.
type waiting struct {
	stats.Window

	from int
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
		r.broken(fmt.Sprintf("worker %s: %v", name, gone))
	case s.Error != "":
		r.broken(fmt.Sprintf("worker %s: %s", name, s.Error))
	case s.Halted != "":
		r.broken(fmt.Sprintf("worker %s has stopped writing: %s", name, s.Halted))
	case s.CPU < busyMost:
		*busy = time.Time{}
	case busy.IsZero():
		*busy = time.Now()
	case time.Since(*busy) > busyFor:
		r.broken(fmt.Sprintf("worker %s is too busy: %.0f%% of its processors", name, 100*s.CPU))
	}
	if len(s.Problems) > 0 {
		var list []string
		for what, n := range s.Problems {
			list = append(list, fmt.Sprintf("%s (%d)", what, n))
		}
		slices.Sort(list)
		r.must("the backend breaks the contract: " + strings.Join(list, ", "))
	}
}

// window takes ten complete seconds.
func (r *run) window(w stats.Window) {
	from, to := time.Duration(w.Index)*stats.Width, time.Duration(w.Index+1)*stats.Width
	r.mu.Lock()
	r.windows = append(r.windows, w)
	n := len(r.windows)
	stage, want := r.stageAt(from).Stage.Name, r.levelAt(to)
	trouble := r.trouble
	r.trouble = ""
	r.mu.Unlock()
	r.out.line(WindowsFile, w)
	l := line(w, stage, want, r.planned(from, to))
	r.out.line(RunFile, l)
	r.Log.Info("ten seconds", "at_s", int(l.Elapsed), "stage", l.Stage, "users", l.Users, "send_rps", l.SendRPS, "copies_rps", l.CopiesRPS,
		"ack_p99_ms", l.AckP99, "failure_pct", l.FailurePct, "calls", l.AudioCalls+l.VideoCalls+l.GroupPeople, "trouble", trouble)

	if why := gate.Breach([]stats.Window{w}); why != "" {
		r.must(why)
	}
	// Two bad minutes in a row end the run. Waves and bursts have rules of
	// their own.
	if n%minute != 0 || n < 2*minute {
		return
	}
	r.mu.Lock()
	last := slices.Clone(r.windows[n-2*minute:])
	usual := !slices.ContainsFunc(last, func(w stats.Window) bool { return !r.usual(w) })
	r.mu.Unlock()
	if first, second := gate.Trouble(last[:minute]), gate.Trouble(last[minute:]); usual && first != "" && second != "" {
		if r.GoOn {
			r.decide("two bad minutes", second)
			return
		}
		r.must("two bad minutes: " + second)
	}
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
		if s := r.stageAt(at).Stage; s.Wave > 0 || s.Check != plan.CheckHold || s.Drill != plan.NoDrill {
			return false
		}
	}
	return true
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
	every := time.NewTicker(alarmEvery)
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
			if why != "" {
				r.must(why)
			}
		case time.Since(heard) > 3*silentMost && ctx.Err() == nil:
			r.broken("the monitor is silent, so nobody watches the backend")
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
			r.broken(s.Name + ": " + s.Why)
		}
	}
	return strings.Join(why, "; ")
}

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
		return s
	}
	want := gate.Want{
		Level: s.Level, Messages: r.planned(time.Duration(windows[0].Index)*stats.Width, time.Duration(windows[len(windows)-1].Index+1)*stats.Width),
		Cohorts: fleet.Cohorts(s.Level.PairCalls, s.Level.GroupRooms, r.Site.Calls.Relay != calls.NoRelay, r.Site.Calls.Video),
	}
	s.Checks, s.Verdict = gate.Judge(windows, want, r.Limits), Met
	var why []string
	for _, c := range gate.Failed(s.Checks) {
		if c.Tool {
			s.Verdict, s.Why = Useless, c.String()
			return s
		}
		s.Verdict = Missed
		why = append(why, c.String())
	}
	s.Why = strings.Join(why, ", ")
	return s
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
// evidence. It reports whether everybody has caught up.
func (r *run) end(ctx context.Context) (caughtUp bool) {
	r.decide("the last answers", "")
	r.last(ctx, "drain", worker.Drained, drainMost+spare, func(ctx context.Context, _ int, w *worker.Client) error { return w.Drain(ctx, drainMost) })
	r.mu.Lock()
	fault := r.fault
	r.mu.Unlock()
	if fault != "" {
		r.decide("nobody catches up", "the run is not valid anyway")
	} else {
		r.backlog(ctx)
		r.decide("everybody who was away catches up", "")
		paces := r.crew.paces(r.manifest.Shape, r.Site.CatchUpPerSecond)
		missing, ok := r.last(ctx, "catch up", worker.CaughtUp, catchUpMost+spare, func(ctx context.Context, i int, w *worker.Client) error {
			return w.CatchUp(ctx, paces[i], catchUpMost)
		})
		if caughtUp = ok && missing == 0; missing > 0 {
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
	errs := r.crew.each(ctx, do)
	done, of := r.crew.await(ctx, goal{state: state, run: r.manifest.Run, limit: limit}, errs, false)
	if err := errors.Join(errs...); err != nil {
		r.broken(name + ": " + err.Error())
		return of - done, false
	}
	return of - done, true
}

// backlog waits until the backend has delivered what it has taken.
func (r *run) backlog(ctx context.Context) {
	if r.Watch == nil {
		sleep(ctx, startIn)
		return
	}
	end, zeros := time.Now().Add(backlogMost), 0
	for time.Now().Before(end) && zeros < 3 {
		if n, err := r.Watch.Backlog(ctx); err != nil || n > 0 {
			zeros = 0
		} else {
			zeros++
		}
		sleep(ctx, alarmEvery)
	}
	if zeros < 3 {
		r.decide("the backend still has work waiting", "")
	}
}

// judge collects the evidence and says how the run went.
func (r *run) judge(ctx context.Context, stopped string, caughtUp bool) (*Result, error) {
	r.mu.Lock()
	fault, urgent, undone := r.fault, r.urgent, r.undone
	r.mu.Unlock()
	res := &Result{RunID: r.manifest.RunID, Verdict: audit.Pass, Stopped: stopped, Seconds: r.elapsed().Seconds()}
	fail := func(why string) {
		res.Why = append(res.Why, why)
		if res.Verdict == audit.Pass {
			res.Verdict = audit.Fail
		}
	}
	for _, g := range r.groups() {
		s := r.score(g)
		res.Stages = append(res.Stages, s)
		switch s.Verdict {
		case Met, string(gate.Fine):
			if b := res.Best; b == nil || s.Level.Sends >= b.Level.Sends && s.Level.Users >= b.Level.Users {
				res.Best = &s
			}
		case Missed:
			fail(s.Name + ": " + s.Why)
		case Useless:
			if fault == "" {
				fault = s.Name + ": " + s.Why
			}
		case string(gate.Broken):
			if res.Broke == nil {
				res.Broke = &s
			}
		}
	}
	for _, why := range []string{urgent, undone} {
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
	res.Whole = r.whole(unsent)
	for _, c := range gate.Failed(res.Whole) {
		fail(c.String())
	}
	if fault != "" {
		res.Verdict = audit.Invalid
		res.Why = append([]string{fault}, res.Why...)
	}
	r.decide("the run is "+string(res.Verdict), strings.Join(res.Why, "; "))
	r.out.whole(ResultFile, res)
	return res, nil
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
		all.Waves = all.Waves || s.Stage.Wave > 0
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
