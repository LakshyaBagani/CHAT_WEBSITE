package actor

import (
	"container/list"
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	batchRequests = 32
	batchBytes    = 64 << 10
	internalLane  = 32

	helperLimit = 5 * time.Second // for one use of a store or service, beside their own limits
	firstWait   = 200 * time.Millisecond
	longestWait = 30 * time.Second
	checkAgain  = time.Minute // after User did not answer

	readPage = 256
)

// Actor owns everything about one user. All fields below "owned" belong to its
// goroutine.
type Actor struct {
	user     userlog.UserID
	registry *Registry
	log      *slog.Logger
	inbox    chan *job
	internal chan func() // results of helpers; read before the inbox
	evict    chan struct{}
	place    *list.Element // in Registry.order, guarded by Registry.mu

	ctx     context.Context // ends when the actor must stop
	stop    context.CancelFunc
	stopped chan struct{}
	helpers sync.WaitGroup // goroutines for pushes, Kafka and lookups

	waiting  atomic.Int64 // unfinished tasks
	oldestMs atomic.Int64

	// owned
	state     *userlog.State // nil: not loaded, or thrown away
	epoch     int64          // the number that the user was claimed with
	bytes     int
	published uint64
	hintEpoch int64 // number of the hint that this actor wrote
	hinted    bool  // there may be a hint
	fenced    bool  // a newer master owns the user
	lastUsed  time.Time
	own       []*job // operations that the actor gives to itself

	acks    userlog.Acks    // confirmed, but not saved
	done    map[string]bool // tasks that Kafka has, but that are not deleted
	flushAt time.Time
	retry   time.Duration // the last wait after a failure

	routes      map[userlog.DeviceID]*route
	ended       map[userlog.DeviceID]string // last connection that is known to be over
	lookingUp   bool
	routesKnown bool
	lookupAt    time.Time
	lookupWait  time.Duration

	sending  bool
	sendAt   time.Time // not before, after a failure
	sendWait time.Duration

	checking bool
	checkAt  time.Time
}

func newActor(r *Registry, u userlog.UserID) *Actor {
	ctx, stop := context.WithCancel(r.ctx)
	return &Actor{
		user: u, registry: r, log: r.deps.Logger.With(logging.KeyUserID, u),
		inbox: make(chan *job, r.config.Inbox), internal: make(chan func(), internalLane), evict: make(chan struct{}, 1),
		ctx: ctx, stop: stop, stopped: make(chan struct{}),
		acks: userlog.Acks{}, done: map[string]bool{},
		routes: map[userlog.DeviceID]*route{}, ended: map[userlog.DeviceID]string{},
		lastUsed: time.Now(),
	}
}

func (a *Actor) run() {
	defer a.end()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		timer.Reset(time.Until(a.nextWake()))
		var jobs []*job
		select {
		case <-a.ctx.Done():
			return
		case result := <-a.internal: // read first, so that a full inbox cannot block it
			result()
		default:
			select {
			case <-a.ctx.Done():
				return
			case result := <-a.internal:
				result()
			case j := <-a.inbox:
				jobs = a.collect(j)
			case <-timer.C:
			case <-a.evict:
				if a.quiet() && a.leave() {
					return
				}
			}
		}
		if len(a.own) > 0 {
			jobs = append(jobs, a.own...)
			a.own = nil
		}
		if len(jobs) > 0 {
			a.lastUsed = time.Now()
		}
		if len(jobs) > 0 || a.flushDue() {
			a.process(jobs)
		}
		if a.fenced {
			return
		}
		a.startWork()
		if a.idle() && a.leave() {
			return
		}
	}
}

// collect takes what waits in the inbox, up to the limits of one batch.
func (a *Actor) collect(first *job) []*job {
	jobs := []*job{first}
	bytes := first.op.size()
	for len(jobs) < batchRequests && bytes < batchBytes {
		select {
		case j := <-a.inbox:
			jobs = append(jobs, j)
			bytes += j.op.size()
		default:
			return jobs
		}
	}
	return jobs
}

// nextWake is when the actor has to act without being asked.
func (a *Actor) nextWake() time.Time {
	next := a.flushAt
	if !a.lookingUp {
		next = earliest(next, a.lookupAt)
	}
	if a.canIdle() {
		next = earliest(next, a.lastUsed.Add(a.registry.config.Idle))
	}
	if a.state == nil { // flushAt loads it again
		if next.IsZero() {
			return time.Now().Add(a.registry.config.Idle) // a helper's result comes first
		}
		return next
	}
	if !a.checking {
		next = earliest(next, a.checkAt)
	}
	for _, r := range a.routes {
		next = earliest(next, r.resendAt())
	}
	if !a.sending {
		next = earliest(next, a.nextSend())
	}
	if next.IsZero() {
		return time.Now().Add(a.registry.config.Idle)
	}
	return next
}

func (a *Actor) flushDue() bool { return !a.flushAt.IsZero() && !time.Now().Before(a.flushAt) }

// tryAgain plans another flush after a failure, which also loads the state.
func (a *Actor) tryAgain() {
	var wait time.Duration
	a.retry, wait = longer(a.retry)
	a.flushAt = time.Now().Add(wait)
}

func (a *Actor) flushSoon() {
	if a.flushAt.IsZero() {
		a.flushAt = time.Now().Add(a.registry.config.FlushDelay)
	}
}

// process saves the jobs in one batch, together with waiting acks and finished
// tasks, and answers them.
func (a *Actor) process(jobs []*job) {
	flushing := a.flushDue()
	jobs = a.stillWanted(jobs)
	if len(jobs) == 0 && !flushing {
		return
	}
	if _, ok := a.registry.term.Current(); !ok {
		a.failAll(jobs, ErrUnavailable)
		if flushing {
			a.tryAgain() // it may be allowed again later
		}
		return
	}
	for range 2 {
		again, err := a.attempt(jobs, flushing)
		if err != nil {
			a.failAll(jobs, ErrUnavailable)
			if flushing || a.state == nil {
				a.tryAgain()
			}
			if errors.Is(err, ErrNewerMaster) {
				a.registry.deps.Metrics.Fenced.Inc()
				a.fenced = true
			}
			a.log.Warn("a batch was not saved", "requests", len(jobs), "err", err)
			return
		}
		if !again {
			return
		}
	}
	a.forget() // refused twice in a row
	a.failAll(jobs, ErrUnavailable)
	a.tryAgain()
}

func (a *Actor) stillWanted(jobs []*job) []*job {
	var wanted []*job
	for _, j := range jobs {
		if !j.abandoned() {
			wanted = append(wanted, j)
		}
	}
	return wanted
}

func (a *Actor) failAll(jobs []*job, err error) {
	for _, j := range jobs {
		j.answer(nil, err)
	}
}

// attempt plans and writes once. again asks for another try, after the state has
// been brought up to date. On an error nobody was answered yet.
func (a *Actor) attempt(jobs []*job, flushing bool) (again bool, err error) {
	// A stop does not interrupt a write: its result is worth knowing. The
	// stores have limits of their own.
	ctx := context.WithoutCancel(a.ctx)
	if a.state == nil {
		if err := a.load(ctx); err != nil {
			return false, err
		}
	}
	b := a.state.NewBatch(time.Now())
	answers := make([]reply, len(jobs))
	for i, j := range jobs {
		answer, err := a.plan(ctx, j.op, b)
		if errors.Is(err, errRead) {
			return false, err
		}
		answers[i] = reply{answer, err}
	}
	if !b.Empty() || flushing {
		if err := a.planWaiting(ctx, b); err != nil {
			return false, err
		}
		b.Seal()
	}
	if b.Empty() {
		if flushing {
			a.flushed()
		}
		a.finish(jobs, answers)
		return false, nil
	}

	if b.AddsTasks() && a.hintEpoch != a.epoch {
		if err := a.registry.deps.Hints.PutHint(ctx, a.user, a.epoch); err != nil {
			return false, err
		}
		a.hintEpoch, a.hinted = a.epoch, true
	}
	m := a.registry.deps.Metrics
	m.BatchRequests.Observe(float64(len(jobs)))
	err = a.registry.deps.Log.Write(ctx, a.user, a.epoch, b)
	switch {
	case err == nil:
		m.BatchResults.WithLabelValues("saved").Inc()
		a.state.Apply(b)
		a.published = a.registry.deps.Slaves.Publish(a.state, b, a.published)
		a.flushed()
		a.measure()
		a.finish(jobs, answers)
		return false, nil
	case errors.Is(err, ErrConflict):
		m.BatchResults.WithLabelValues("conflict").Inc()
		return true, a.afterConflict(ctx, b)
	default:
		// It may still happen. The next load finishes or cancels it.
		m.BatchResults.WithLabelValues("unknown").Inc()
		a.forget()
		return false, err
	}
}

// finish answers the jobs of a batch that was saved.
func (a *Actor) finish(jobs []*job, answers []reply) {
	for i, j := range jobs {
		if answers[i].err == nil {
			j.op.saved(a)
		}
		j.answer(answers[i].answer, answers[i].err)
	}
}

// errRead wraps failures of the database while planning.
var errRead = errors.New("cannot read the log")

// plan plans one operation and reads the rows that it asks for.
func (a *Actor) plan(ctx context.Context, op Op, b *userlog.Batch) (any, error) {
	for {
		answer, err := op.plan(a, b)
		var need *userlog.NeedError
		if !errors.As(err, &need) {
			return answer, err
		}
		row, err := a.registry.deps.Log.Row(ctx, a.user, need.Key)
		if err != nil {
			return nil, errors.Join(errRead, err)
		}
		a.state.Remember(need.Key, row)
	}
}

// planWaiting adds acks and finished tasks.
func (a *Actor) planWaiting(ctx context.Context, b *userlog.Batch) error {
	older := userlog.Ticks{}
	from, to := a.state.Unread(a.acks)
	for from < to {
		page, err := a.registry.deps.Log.Messages(ctx, a.user, from, to, readPage)
		if err != nil {
			return errors.Join(errRead, err)
		}
		for _, e := range page {
			older.Add(a.user, e)
			from = e.Seq
		}
		if len(page) < readPage {
			break
		}
	}
	a.state.PlanAcks(b, a.acks, older)
	a.state.PlanDone(b, a.done)
	return nil
}

func (a *Actor) flushed() {
	clear(a.acks)
	clear(a.done)
	a.flushAt, a.retry = time.Time{}, 0
}

// load claims the user and fills the state, from this server's copy if that is
// up to date.
func (a *Actor) load(ctx context.Context) error {
	epoch, ok := a.registry.term.Current()
	if !ok {
		return ErrUnavailable
	}
	st, err := a.registry.deps.Log.Claim(ctx, a.user, epoch)
	if err != nil {
		return err
	}
	a.epoch = epoch
	m := a.registry.deps.Metrics
	if copied := a.registry.term.Warm(a.user); copied != nil && copied.Rev == st.Rev {
		copied.Static = st
		a.state = copied
		m.Cache.WithLabelValues("hit").Inc()
	} else {
		loaded, err := a.registry.deps.Log.Load(ctx, a.user)
		if err != nil {
			return err
		}
		a.state = userlog.NewState(a.user, a.registry.config.Limits, st, loaded, time.Now())
		m.Cache.WithLabelValues("miss").Inc()
	}
	if a.state.TaskCount() > 0 {
		a.hinted = true
	}
	a.published = 0
	if !a.routesKnown {
		a.findRoutes(0)
	}
	if a.state.DevicesDue(time.Now()) {
		a.checkAt = time.Now()
	}
	a.measure()
	return nil
}

// forget throws the state away. The next request loads it again.
func (a *Actor) forget() {
	a.state = nil
	a.measure()
}

// afterConflict finds out why a batch was refused. A nil error means that the
// state is good for another plan, or that it will be loaded again.
func (a *Actor) afterConflict(ctx context.Context, b *userlog.Batch) error {
	st, err := a.registry.deps.Log.Claim(ctx, a.user, a.epoch)
	if err != nil {
		a.forget()
		return err
	}
	if st.Rev != a.state.Rev {
		a.forget() // a late write of an earlier master, or of this one
		return nil
	}
	// The log is as we know it, so an id exists already. Cassandra names only
	// one of them.
	for _, id := range b.NewIDs() {
		key := userlog.RowKey{Kind: userlog.KindID, Sort: id}
		row, err := a.registry.deps.Log.Row(ctx, a.user, key)
		if err != nil {
			return errors.Join(errRead, err)
		}
		a.state.Remember(key, row)
	}
	return nil
}

func (a *Actor) measure() {
	bytes, tasks, oldest := 0, 0, int64(0)
	if a.state != nil {
		bytes, tasks = a.state.Bytes(), a.state.TaskCount()
		if tasks > 0 {
			oldest = createdMs(a.state.Tasks()[0].TaskRow)
		}
	}
	a.waiting.Store(int64(tasks))
	a.oldestMs.Store(oldest)
	change := bytes - a.bytes
	a.bytes = bytes
	a.registry.resize(change)
}

func createdMs(t *chatv1.TaskRow) int64 {
	switch work := t.Work.(type) {
	case *chatv1.TaskRow_Copy:
		return work.Copy.Meta.GetOccurredAtMs()
	case *chatv1.TaskRow_Receipts:
		return work.Receipts.Meta.GetOccurredAtMs()
	case *chatv1.TaskRow_MediaLink:
		return work.MediaLink.Meta.GetOccurredAtMs()
	}
	return t.GetPush().GetCommand().GetMeta().GetOccurredAtMs()
}

// quiet reports whether nothing would be lost or repeated by stopping now.
func (a *Actor) quiet() bool {
	return len(a.inbox) == 0 && len(a.own) == 0 && a.flushAt.IsZero() && !a.sending && !a.pushing()
}

// canIdle reports whether the actor may stop once it was not used for long.
func (a *Actor) canIdle() bool { return a.quiet() && (a.state == nil || a.state.TaskCount() == 0) }

func (a *Actor) idle() bool {
	return a.canIdle() && time.Since(a.lastUsed) >= a.registry.config.Idle
}

// leave stops the actor unless a request has just come in. The hint goes first:
// once the actor has left, another one could write the same hint. If tasks are
// left, the hint stays, and the sweep starts the user again.
func (a *Actor) leave() bool {
	if a.hinted && a.state != nil && a.state.TaskCount() == 0 {
		if err := a.registry.deps.Hints.DeleteHints(context.WithoutCancel(a.ctx), a.user, a.epoch); err != nil {
			a.log.Warn("a hint was not deleted; the sweep looks at the user again", "err", err)
		}
		a.hinted, a.hintEpoch = false, 0
	}
	return a.registry.leave(a, false)
}

// end runs when the actor stops for any reason.
func (a *Actor) end() {
	if len(a.acks)+len(a.done) > 0 && !a.fenced {
		if a.flushAt.IsZero() || time.Now().Before(a.flushAt) {
			a.flushAt = time.Now()
		}
		a.process(nil)
	}
	a.registry.leave(a, true)
	a.stop()
	for { // nobody can add a job after leave
		select {
		case j := <-a.inbox:
			j.answer(nil, ErrUnavailable)
			continue
		default:
		}
		break
	}
	a.failAll(a.own, ErrUnavailable)
	a.registry.resize(-a.bytes)
	close(a.stopped) // helpers that want to report a result give up
	a.helpers.Wait()
}

// help runs work beside the actor. result runs in the actor's goroutine.
func (a *Actor) help(work func(context.Context) (result func())) {
	a.helpers.Go(func() {
		result := work(a.ctx)
		select {
		case a.internal <- result:
		case <-a.stopped:
		}
	})
}

// longer returns the wait after one more failure, and a random part of it.
func longer(wait time.Duration) (next, now time.Duration) {
	next = min(max(2*wait, firstWait), longestWait)
	return next, next/2 + rand.N(next/2+1)
}
