// Package worker plays a part of the test users. It does what a controller
// tells it over HTTP: make the accounts, make the groups, follow the stages,
// wait for the last answers, let everybody catch up, and hand over the
// evidence.
//
// All workers know the whole plan, and each takes the messages of its own users
// out of it. So they need no contact with each other. If the controller is
// gone, a worker stops writing by itself, and later ends the run.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/calls"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/host"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// State is the step of a run that a worker has finished, or is in.
type State string

// The states, in order.
const (
	Idle     State = "idle"
	Accounts State = "accounts" // they exist
	Groups   State = "groups"   // they exist
	Ready    State = "ready"
	Playing  State = "playing"
	Drained  State = "drained" // all messages have an answer, or the time was over
	CaughtUp State = "caught_up"
	Finished State = "finished" // the evidence is complete
)

var inOrder = []State{Idle, Accounts, Groups, Ready, Playing, Drained, CaughtUp, Finished}

// After reports whether a state comes later in a run than another one.
func (s State) After(o State) bool { return slices.Index(inOrder, s) > slices.Index(inOrder, o) }

// InRun reports whether there are messages in the evidence that would be lost.
func (s State) InRun() bool { return s.After(Ready) && s != Finished }

// Setup is what a worker must know before it can start.
type Setup struct {
	Run         uint16        `json:"run"`
	Worker      int           `json:"worker"` // which one of the shape
	Shape       fleet.Shape   `json:"shape"`
	Gateways    []string      `json:"gateways"`
	Codes       []string      `json:"codes"`        // admin pages that show the login codes
	FirstNumber int           `json:"first_number"` // of the phone numbers
	PerSecond   float64       `json:"per_second"`   // accounts, and then groups
	Calls       calls.Options `json:"calls"`
	Talk        *talk.Profile `json:"talk,omitempty"` // nil: fixed texts and files, as in all older plans
	// Arch is the kind of processor of the controller. Client.Prepare fills it in.
	Arch string `json:"arch"`
}

// Command puts a stage on the track. Base is how many messages were planned
// before it. A command that starts before the end of the stage before cuts that
// one off.
type Command struct {
	Index  int        `json:"index"`
	Stage  plan.Stage `json:"stage"`
	Before plan.Level `json:"before"`
	Start  time.Time  `json:"start"`
	Base   float64    `json:"base"`
}

// Status is what a worker tells about itself.
type Status struct {
	State    State          `json:"state"`
	Run      uint16         `json:"run"`            // to which it belongs, 0 for none
	Busy     string         `json:"busy,omitempty"` // the step that it is doing
	Done     int            `json:"done"`           // of the step
	Of       int            `json:"of"`
	Error    string         `json:"error,omitempty"`
	Halted   string         `json:"halted,omitempty"`  // why it writes no messages
	Trouble  string         `json:"trouble,omitempty"` // a request that has just gone wrong
	Silence  float64        `json:"silence_s"`         // since the question before this one
	Now      time.Time      `json:"now"`
	Online   int            `json:"online"`
	Unsent   int            `json:"unsent"`
	CPU      float64        `json:"cpu"`
	Problems map[string]int `json:"problems,omitempty"`
}

// The controller must be heard from.
const (
	haltAfter = 60 * time.Second  // then no more messages are written
	endAfter  = 120 * time.Second // then the run ends
)

const (
	complainEvery = 10 * time.Second // about requests that go wrong
	troubleFor    = 15 * time.Second // the status shows the last one
)

// The names of the steps.
const (
	makeAccounts = "make accounts"
	makeGroups   = "make groups"
	draining     = "drain"
	catchingUp   = "catch up"
	finishing    = "finish"
)

// Worker plays users. Make it with New, and stop it with Close.
type Worker struct {
	data string
	log  *slog.Logger
	cpu  host.CPU

	haltAfter, endAfter time.Duration

	preparing sync.Mutex // held by Prepare

	mu     sync.Mutex
	closed bool
	run    uint16
	// generation is the number of the newest controller of the run. Each one that
	// takes over a run has a higher one.
	generation int
	state      State
	job        *job // the step that is running, or nil
	done, of   int
	err        error
	heard      time.Time     // from the controller
	silence    time.Duration // before that
	setup      Setup
	backend    *phone.Backend
	sessions   []*phone.Session // of the own users, by their number
	users      []uuid.UUID      // of everybody
	made       map[int]uuid.UUID
	groups     []uuid.UUID
	play       *play
	summary    evidence.Summary
	trouble    trouble
}

// job is a step that is running.
type job struct {
	name  string
	stop  context.CancelFunc
	ended chan struct{}
}

// trouble are the requests to the backend that went wrong.
type trouble struct {
	last   string
	at     time.Time
	logged time.Time
	silent int // since then
}

// New makes a worker that keeps its files in a folder.
func New(data string, log *slog.Logger) *Worker {
	return &Worker{data: data, log: log, haltAfter: haltAfter, endAfter: endAfter, state: Idle}
}

// Close ends everything. Evidence that is not finished is closed, so that it can
// still be read.
func (w *Worker) Close() {
	w.mu.Lock()
	w.closed = true // now no step can start any more
	w.mu.Unlock()
	w.interrupt(makeAccounts, makeGroups, draining, catchingUp, finishing)
	w.mu.Lock()
	p := w.play
	w.mu.Unlock()
	if p != nil {
		p.close()
	}
}

// interrupt ends the step that is running, if it is one of these, and waits.
func (w *Worker) interrupt(names ...string) {
	w.mu.Lock()
	j := w.job
	w.mu.Unlock()
	if j != nil && slices.Contains(names, j.name) {
		j.stop()
		<-j.ended
	}
}

// ErrOrder means that a command came at the wrong moment. The client also returns
// it for everything else that a worker refuses: a repeat does not help.
var ErrOrder = errors.New("not possible now")

// step runs a part of the work in the background, if the worker is in one of
// the right states. After it, the worker is in the state then.
func (w *Worker) step(name string, then State, do func(ctx context.Context) error, from ...State) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	busy := w.busy()
	if busy == name || w.state == then && busy == "" { // the same command again
		return nil
	}
	if busy != "" || w.closed || !slices.Contains(from, w.state) {
		return fmt.Errorf("%s: %w: the worker is %s %s", name, ErrOrder, w.state, busy)
	}
	ctx, stop := context.WithCancel(context.Background())
	j := &job{name: name, stop: stop, ended: make(chan struct{})}
	w.job, w.done, w.of, w.err = j, 0, 0, nil
	go func() {
		defer close(j.ended)
		defer stop()
		err := do(ctx)
		w.mu.Lock()
		if w.job, w.err = nil, err; err == nil {
			w.state = then
		}
		w.mu.Unlock()
		if err != nil {
			w.log.Error("a step has failed", "step", name, "err", err)
			return
		}
		w.log.Info("step done", "step", name)
	}()
	return nil
}

// busy needs mu.
func (w *Worker) busy() string {
	if w.job == nil {
		return ""
	}
	return w.job.name
}

// failed hears of the requests that went wrong. The log gets one of them from
// time to time: enough to find the reason, also when thousands fail.
func (w *Worker) failed(request, trace string, err error) {
	now := time.Now()
	w.mu.Lock()
	t := &w.trouble
	t.last, t.at = err.Error(), now
	others, say := t.silent, now.Sub(t.logged) >= complainEvery
	if t.silent++; say {
		t.silent, t.logged = 0, now
	}
	w.mu.Unlock()
	if say {
		w.log.Warn("a request has failed", "request", request, "trace_id", trace, "err", err, "others", others)
	}
}

func (w *Worker) progress(done, of int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.done, w.of = done, of
}

// touch notes that the controller is there.
func (w *Worker) touch() {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	w.heard, w.silence = now, now.Sub(w.heard)
}

func (w *Worker) quiet() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return time.Since(w.heard)
}

// Status says how far the worker is.
func (w *Worker) Status() Status {
	w.mu.Lock()
	s := Status{State: w.state, Run: w.run, Busy: w.busy(), Done: w.done, Of: w.of, Now: time.Now(), Silence: w.silence.Seconds()}
	if w.err != nil {
		s.Error = w.err.Error()
	}
	if s.Now.Sub(w.trouble.at) < troubleFor {
		s.Trouble = w.trouble.last
	}
	p := w.play
	w.mu.Unlock()
	s.CPU = w.cpu.Used()
	if p != nil {
		s.Halted = p.halted()
		s.Online, s.Unsent = p.count()
		s.Problems = p.world.Problems()
		if s.Busy == catchingUp || s.State == CaughtUp && s.Busy == "" {
			s.Done, s.Of = int(p.done.Load()), int(p.of.Load())
		}
		if err := p.world.Log.Err(); err != nil {
			s.Error = err.Error()
		}
	}
	return s
}

// Prepare makes the accounts of this worker's users. A worker that was prepared
// for another run forgets that one, because a controller can be gone before the
// first message.
func (w *Worker) Prepare(s Setup) error {
	if err := s.Shape.Check(); err != nil {
		return err
	}
	if s.Worker < 0 || s.Worker >= s.Shape.Workers() || len(s.Gateways) == 0 || len(s.Codes) == 0 || s.PerSecond <= 0 {
		return errors.New("the setup is not complete")
	}
	if s.Arch != runtime.GOARCH {
		return fmt.Errorf("the plan was made on %q, and this worker is %s: they round differently, so they would not have the same messages", s.Arch, runtime.GOARCH)
	}
	w.preparing.Lock()
	defer w.preparing.Unlock()
	if err := w.belong(s.Run); err != nil {
		return err
	}
	return w.step(makeAccounts, Accounts, func(ctx context.Context) error { return w.signUp(ctx, s) }, Idle, Finished)
}

// belong takes the worker out of the run before.
func (w *Worker) belong(run uint16) error {
	w.mu.Lock()
	before, state := w.run, w.state
	w.mu.Unlock()
	switch {
	case before == run: // the same command again
		return nil
	case state.InRun():
		return fmt.Errorf("prepare: %w: the run before has not ended", ErrOrder)
	}
	w.interrupt(makeAccounts, makeGroups)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.run, w.state, w.err, w.play = run, Idle, nil, nil
	return nil
}

// Own lists the users of this worker with their ids.
func (w *Worker) Own() ([]uuid.UUID, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sessions == nil || w.state == Idle {
		return nil, fmt.Errorf("list accounts: %w", ErrOrder)
	}
	ids := make([]uuid.UUID, len(w.sessions))
	for i, s := range w.sessions {
		ids[i] = s.UserID
	}
	return ids, nil
}

// Meet tells the worker who everybody is. It then makes the groups whose admins
// it plays.
func (w *Worker) Meet(users []uuid.UUID) error {
	w.mu.Lock()
	want := w.setup.Shape.Accounts()
	w.mu.Unlock()
	if len(users) != want {
		return fmt.Errorf("%d users were given, but the fleet has %d", len(users), want)
	}
	return w.step(makeGroups, Groups, func(ctx context.Context) error { return w.makeGroups(ctx, users) }, Accounts)
}

// Made lists the groups that this worker has made.
func (w *Worker) Made() (map[int]uuid.UUID, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state != Groups {
		return nil, fmt.Errorf("list groups: %w", ErrOrder)
	}
	return w.made, nil
}

// Join tells the worker which groups there are.
func (w *Worker) Join(groups []uuid.UUID) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case len(groups) != w.setup.Shape.Groups():
		return fmt.Errorf("%d groups were given, but the fleet has %d", len(groups), w.setup.Shape.Groups())
	case w.state == Ready:
		return nil
	case w.state != Groups || w.job != nil:
		return fmt.Errorf("join: %w", ErrOrder)
	}
	w.groups, w.state = groups, Ready
	return nil
}

// Follow adds stages to the track. The first command starts the run.
func (w *Worker) Follow(commands []Command) error {
	if len(commands) == 0 {
		return errors.New("no stages")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case w.state == Ready && w.job == nil:
		p, err := w.newPlay(commands[0].Start)
		if err != nil {
			return err
		}
		w.play, w.state = p, Playing
	case w.state != Playing || w.job != nil:
		return fmt.Errorf("follow: %w: the worker is %s", ErrOrder, w.state)
	}
	return w.play.track.add(commands)
}

// Drain writes no new messages and waits until the old ones have an answer.
func (w *Worker) Drain(longest time.Duration) error {
	return w.step(draining, Drained, func(ctx context.Context) error {
		w.play.track.end()
		return w.play.drain(ctx, longest)
	}, Playing)
}

// CatchUp connects everybody who has been away once more, until they have what
// was waiting for them. It ends without an error if some do not manage it, but
// then the status has fewer done than there were.
func (w *Worker) CatchUp(perSecond float64, longest time.Duration) error {
	return w.step(catchingUp, CaughtUp, func(ctx context.Context) error { return w.play.catchUp(ctx, perSecond, longest) }, Drained)
}

// Finish closes all apps and completes the evidence. It works in any state of a
// run, and does not wait for the end of a drain or of catching up.
func (w *Worker) Finish() error {
	w.interrupt(draining, catchingUp)
	return w.step(finishing, Finished, func(context.Context) error {
		summary, err := w.play.finish()
		w.mu.Lock()
		w.summary = summary
		w.mu.Unlock()
		return err
	}, Playing, Drained, CaughtUp)
}

// Summary is what the evidence must hold.
func (w *Worker) Summary() (evidence.Summary, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state != Finished {
		return evidence.Summary{}, fmt.Errorf("summary: %w", ErrOrder)
	}
	return w.summary, nil
}

// owned lists the numbers of the users that a worker plays, in order.
func owned(s fleet.Shape, worker int) []fleet.User {
	var users []fleet.User
	for u := range s.Accounts() {
		if s.Owner(fleet.User(u)) == worker {
			users = append(users, fleet.User(u))
		}
	}
	return users
}

// Merge puts the lists of all workers together: the opposite of what each has
// taken.
func Merge(s fleet.Shape, lists [][]uuid.UUID) ([]uuid.UUID, error) {
	all := make([]uuid.UUID, s.Accounts())
	for w, list := range lists {
		users := owned(s, w)
		if len(users) != len(list) {
			return nil, fmt.Errorf("worker %d has %d accounts and not %d", w, len(list), len(users))
		}
		for i, u := range users {
			all[u] = list[i]
		}
	}
	seen := make(map[uuid.UUID]bool, len(all))
	for u, id := range all {
		if id == uuid.Nil || seen[id] {
			return nil, fmt.Errorf("user %d has no account of its own", u)
		}
		seen[id] = true
	}
	return all, nil
}
