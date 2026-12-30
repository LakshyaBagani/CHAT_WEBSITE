package actor

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const (
	batchRequests = 32
	batchBytes    = 64 << 10
	internalLane  = 32

	helperLimit = 5 * time.Second // for one use of a store or service, beside their own limits
	firstWait   = 200 * time.Millisecond
	longestWait = 30 * time.Second
	checkAgain  = time.Minute     // after User did not answer
	cleanAfter  = 5 * time.Minute // that a finished task may keep its row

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

	acks    userlog.Acks    // confirmed, but not saved in a batch
	done    map[string]bool // tasks that Kafka has, but that are not saved as finished
	flushAt time.Time       // when they need a batch
	retry   time.Duration   // the last wait after a failure
	// markAt is when finished tasks need a plain write, unless a batch comes first.
	markAt    time.Time
	markRetry time.Duration
	saving    *plainSave // nil: no plain write is on its way
	numbers   numbers    // of the actor before this one, until the first load
	// unclear: the result of the last batch is not known, and it can still arrive.
	unclear bool
	// cleanAt is when the rows of finished tasks need a batch that deletes them,
	// unless another one comes first. They have the text of messages.
	cleanAt  time.Time
	cleaning bool // that batch is due

	routes      map[userlog.DeviceID]*route
	ended       map[userlog.DeviceID]string // last connection that is known to be over
	lookingUp   bool
	routesKnown bool
	lookupAt    time.Time
	lookupWait  time.Duration
	// A device can have what was in the log at the last load, because an earlier
	// master may have sent it, and what it got from here. Nothing else.
	loadedTo int64
	givenTo  map[userlog.DeviceID]int64

	sending  bool
	sendAt   time.Time // not before, after a failure
	sendWait time.Duration
	delivery delivery // see settle.go

	checking bool
	checkAt  time.Time

	journal journal          // only with Split.Journal
	groups  groups           // only with Limits.Shared
	ticket  *ackbatch.Ticket // only with Deps.Acks, see acks.go; nil: no ack waits
}

func newActor(r *Registry, u userlog.UserID) *Actor {
	ctx, stop := context.WithCancel(r.ctx)
	return &Actor{
		user: u, registry: r, log: r.deps.Logger.With(logging.KeyUserID, u),
		inbox: make(chan *job, r.config.Inbox), internal: make(chan func(), internalLane), evict: make(chan struct{}, 1),
		ctx: ctx, stop: stop, stopped: make(chan struct{}),
		acks: userlog.Acks{}, done: map[string]bool{},
		routes: map[userlog.DeviceID]*route{}, ended: map[userlog.DeviceID]string{}, givenTo: map[userlog.DeviceID]int64{},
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
		case err := <-a.saving.over():
			a.plainSaved(err)
		case at := <-a.ticket.Called():
			a.placeFound(at)
		default:
			select {
			case <-a.ctx.Done():
				return
			case result := <-a.internal:
				result()
			case err := <-a.saving.over():
				a.plainSaved(err)
			case at := <-a.ticket.Called():
				a.placeFound(at)
			case j := <-a.inbox:
				jobs = a.collect(j)
			case <-timer.C:
			case <-a.evict:
				if a.quiet() && !a.hurry() && a.leave() {
					return
				}
			}
		}
		if len(a.own) > 0 {
			jobs = append(jobs, a.own...)
			a.own = nil
		}
		if len(jobs) > 0 {
			a.lastUsed, a.journal.hurried = time.Now(), 0
		}
		if a.state != nil && !a.cleanAt.IsZero() && !time.Now().Before(a.cleanAt) {
			a.clean()
		}
		if len(jobs) > 0 || a.flushDue() || a.markDue() {
			a.process(jobs)
		}
		if a.fenced {
			return
		}
		a.mindTicket()
		a.startWork()
		if (a.idle() || a.hurriedAll()) && a.leave() {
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
	if a.split().Journal {
		next = earliest(next, a.plainWake())
	} else if a.flushAt.IsZero() && a.saving == nil {
		next = earliest(next, a.markAt)
	}
	next = earliest(next, a.cleanAt)
	if !a.checking {
		next = earliest(next, a.checkAt)
	}
	for _, r := range a.routes {
		next = earliest(next, r.resendAt())
	}
	next = earliest(next, a.nextTask())
	next = earliest(next, a.groups.next)
	if next.IsZero() {
		return time.Now().Add(a.registry.config.Idle)
	}
	return next
}

func (a *Actor) flushDue() bool { return !a.flushAt.IsZero() && !time.Now().Before(a.flushAt) }

func (a *Actor) markDue() bool {
	return !a.split().Journal && a.saving == nil && a.flushAt.IsZero() && !a.markAt.IsZero() && !time.Now().Before(a.markAt)
}

// tryAgain plans another flush after a failure, which also loads the state.
func (a *Actor) tryAgain() {
	var wait time.Duration
	a.retry, wait = longer(a.retry)
	a.flushAt = time.Now().Add(wait)
}

// flushSoon plans a batch for acks and finished tasks. If finished tasks wait for
// a plain write already, the batch comes at that time and takes them along.
func (a *Actor) flushSoon() {
	if a.split().Journal { // acks need no batch
		if a.markAt.IsZero() {
			a.markAt = time.Now().Add(a.registry.config.FlushDelay)
		}
		return
	}
	if a.flushAt.IsZero() {
		a.flushAt = earliest(time.Now().Add(a.registry.config.FlushDelay), a.markAt)
	}
}

// markSoon plans to save which tasks are finished.
func (a *Actor) markSoon() {
	if !a.split().Tasks {
		a.flushSoon()
	} else if a.markAt.IsZero() {
		a.markAt = time.Now().Add(a.registry.config.FlushDelay)
	}
}

func (a *Actor) markLater() {
	if a.journal.hurried > 0 { // others need the memory now, not after more tries
		a.journal.hurried = maxHurried
	}
	if a.ticket != nil { // the scheduler knows when
		a.ticket.Failed()
		a.markAt = time.Time{}
		return
	}
	var wait time.Duration
	a.markRetry, wait = longer(a.markRetry)
	a.markAt = time.Now().Add(wait)
}

// cleanLater plans the end of the rows of finished tasks.
func (a *Actor) cleanLater() {
	if a.cleanAt.IsZero() && !a.split().Journal && a.state.FinishedRows() > 0 {
		a.cleanAt = time.Now().Add(cleanAfter)
	}
}

// clean makes the next flush delete the rows of finished tasks, even if there is
// nothing else to save.
func (a *Actor) clean() { a.cleanAt, a.cleaning, a.flushAt = time.Time{}, true, time.Now() }

func (a *Actor) split() userlog.Split { return a.registry.config.Limits.Split }

// process saves the jobs in one batch, together with waiting acks and finished
// tasks, and answers them.
func (a *Actor) process(jobs []*job) {
	flushing, marking := a.flushDue(), a.markDue()
	jobs = a.stillWanted(jobs)
	if a.split().Journal {
		jobs = a.enqueue(jobs)
		flushing = flushing || a.state == nil && len(a.journal.queue) > 0 // they need it
	}
	if len(jobs) == 0 && !flushing && !marking {
		return
	}
	a.save(jobs, flushing, marking)
	if a.state == nil {
		a.failQueue()
	}
}

// save saves the jobs in a batch, loads the state if there is none, and answers.
func (a *Actor) save(jobs []*job, flushing, marking bool) {
	epoch, ok := a.registry.term.Current()
	if !ok {
		a.failAll(jobs, ErrUnavailable)
		if flushing {
			a.tryAgain() // it may be allowed again later
		} else if marking {
			a.markLater()
		}
		return
	}
	if a.split().Journal && a.state != nil && epoch != a.epoch {
		a.forget() // perhaps the user belongs to another shard now
	}
	for range 2 {
		again, err := a.attempt(jobs, flushing, marking)
		if err != nil {
			a.failAll(jobs, ErrUnavailable)
			if flushing || a.state == nil || a.state.Unsure() {
				a.tryAgain()
			} else if marking {
				a.markLater()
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
func (a *Actor) attempt(jobs []*job, flushing, marking bool) (again bool, err error) {
	// A stop does not interrupt a write: its result is worth knowing. The
	// stores have limits of their own.
	ctx := context.WithoutCancel(a.ctx)
	if a.state == nil {
		a.settle() // what load reads must have these ticks, or they come again
		if err := a.load(ctx); err != nil {
			return false, err
		}
	}
	ticks, others := a.apart(jobs) // ticks need no batch of their own
	b := a.state.NewBatch(time.Now())
	answers := make([]reply, len(others))
	skipped := make([]bool, len(others))
	for i, j := range others {
		skips := b.Skips()
		answer, err := a.plan(ctx, j.op, b)
		if errors.Is(err, errRead) {
			return false, err
		}
		answers[i], skipped[i] = reply{answer, err}, b.Skips() > skips
	}
	var along []reply
	if a.split().Journal {
		if !b.Empty() || a.state.Unsure() { // Seal adds something
			if along, err = a.takeAlong(ctx, b); err != nil {
				return false, err
			}
			b.Seal()
		}
	} else if !b.Empty() || flushing || len(ticks) > a.state.Room() || len(ticks) > 0 && a.saving != nil {
		a.planTicks(b, ticks)
		if a.unclear || a.cleaning {
			b.Need()
		}
		if err := a.planWaiting(ctx, b); err != nil {
			return false, err
		}
		if !b.Empty() && a.saving != nil { // then no push has to wait for their own write
			a.planTicks(b, a.saving.jobs)
		}
		b.Seal()
	}
	if b.Empty() {
		if a.split().Journal {
			a.flushed()
		} else if flushing { // no device has confirmed anything new
			clear(a.acks)
			a.flushAt, a.retry = time.Time{}, 0
		}
		if a.saving == nil && !a.split().Journal && (len(ticks) > 0 || flushing || marking) {
			a.savePlain(ctx, ticks)
		}
		if b.Skips() > 0 && a.registry.config.Limits.Fixes.ConfirmSkips {
			others, answers = a.confirmSkips(others, answers, skipped)
		}
		a.finish(others, answers)
		return false, nil
	}

	if b.Static.Deleted && a.split().Read {
		// First, so that nothing is left if this server stops in between.
		if err := a.registry.deps.Plain.DropPlain(ctx, a.user); err != nil {
			return false, err
		}
	}
	if b.AddsTasks() && a.hintEpoch != a.epoch {
		if err := a.registry.deps.Hints.PutHint(ctx, a.user, a.epoch); err != nil {
			return false, err
		}
		a.hintEpoch, a.hinted = a.epoch, true
	}
	if numbers := b.GroupNumbers(); len(numbers) > 0 {
		if err := a.registry.deps.Plain.WritePlain(ctx, a.user, userlog.PlainWrite{Groups: numbers}); err != nil {
			return false, err
		}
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
		a.finish(others, answers)
		for _, j := range ticks {
			j.answer(nil, nil)
		}
		if a.split().Journal {
			a.tookAlong(along)
		} else if a.saving != nil {
			a.saving.taken(a.state)
		}
		a.measure()
		return false, nil
	case errors.Is(err, ErrConflict):
		m.BatchResults.WithLabelValues("conflict").Inc()
		return true, a.afterConflict(ctx, b)
	default:
		// It may still happen. The next load finishes or cancels it, unless
		// Cassandra has not even begun with it. Then only another batch keeps it
		// out, or collides with it. Without plain writes there nearly always is one.
		// With the journal, the next claim sets seqs aside, and that keeps it out.
		m.BatchResults.WithLabelValues("unknown").Inc()
		a.unclear = a.split().Read && !a.split().Journal
		a.forget()
		return false, err
	}
}

// apart returns the jobs that only add ticks, if a plain write can save these,
// and the others.
func (a *Actor) apart(jobs []*job) (ticks, others []*job) {
	if !a.split().Receipts || a.split().Journal || a.state.Deleted { // with the journal, only jobs for a batch are here
		return nil, jobs
	}
	for _, j := range jobs {
		if o, ok := j.op.(Append); ok && o.Entry.GetReceipts() != nil {
			ticks = append(ticks, j)
		} else {
			others = append(others, j)
		}
	}
	return ticks, others
}

func (a *Actor) planTicks(b *userlog.Batch, ticks []*job) {
	for _, j := range ticks {
		_ = a.state.PlanAppend(b, j.op.(Append).Entry, nil) // never fails for ticks
	}
}

// plainSave is a plain write on its way, with the check that follows it. It runs
// beside the actor, one at a time, so that no message waits for it. Its numbers
// are given out before it starts, and no device gets a higher one before it is
// over: see State.Settled. A batch that is saved meanwhile takes the ticks along
// with new numbers. Then they are answered, and nothing waits for the write.
type plainSave struct {
	write  userlog.PlainWrite
	jobs   []*job // with its ticks
	at     time.Time
	marks  bool       // finished tasks were waiting for it
	result chan error // gets one value; buffer 1

	// Only with the journal.
	state   *userlog.State // that the write belongs to
	batch   *userlog.Batch // what is new; nil: nothing, or a batch has taken it along
	answers []reply        // for jobs, once it is settled
	asks    bool           // ZooKeeper is asked after the write
	hints   int64          // the number of the hint that comes first, or 0
}

func (s *plainSave) over() <-chan error {
	if s == nil {
		return nil
	}
	return s.result
}

// taken is called when a batch with the ticks was saved.
func (s *plainSave) taken(state *userlog.State) {
	for _, j := range s.jobs {
		j.answer(nil, nil)
	}
	state.PlainFailed(s.write)
	s.jobs, s.write.Entries = nil, nil
}

// savePlain starts to save what needs no condition: ticks, finished tasks, and
// the ticks that devices have confirmed. plainSaved answers the jobs.
func (a *Actor) savePlain(ctx context.Context, ticks []*job) {
	entries := make([]*chatv1.LogEntry, len(ticks))
	for i, j := range ticks {
		entries[i] = j.op.(Append).Entry
	}
	w := a.state.PlanPlain(entries, a.acks, a.done)
	s := &plainSave{write: w, jobs: ticks, at: time.Now(), marks: !a.markAt.IsZero(), result: make(chan error, 1)}
	a.saving, a.markAt = s, time.Time{}
	if w.Empty() {
		a.plainSaved(nil)
		return
	}
	epoch := a.epoch
	a.helpers.Go(func() { s.result <- a.writePlain(ctx, epoch, w) })
}

// plainSaved handles the result of the plain write that was on its way.
func (a *Actor) plainSaved(err error) {
	s := a.saving
	a.saving = nil
	if a.split().Journal {
		a.journalSaved(s, err)
		return
	}
	if err != nil {
		if errors.Is(err, errReplaced) {
			a.doubt()
		} else if a.state != nil {
			a.state.PlainFailed(s.write)
		}
		if s.marks {
			a.markLater()
		}
		a.failAll(s.jobs, ErrUnavailable)
		a.log.Warn("a plain write was not saved", "requests", len(s.jobs), "err", err)
		return
	}
	a.markRetry = 0
	if a.state != nil { // otherwise the next load reads it
		a.state.ApplyPlain(s.write, s.at)
		a.cleanLater()
		maps.DeleteFunc(a.done, func(key string, _ bool) bool { return !a.state.HasTask(key) })
		a.measure()
	}
	for _, j := range s.jobs {
		j.answer(nil, nil)
	}
}

// settle waits until no plain write is on its way. The store and confirm limit
// the time.
func (a *Actor) settle() {
	if a.saving != nil {
		a.plainSaved(<-a.saving.result)
	}
}

// writePlain saves w. If it has ticks, it then checks that this server is still
// the master, because the database does not: a new master may have read the log
// before the ticks were there, and they must go to that master. A new master
// first takes a number, then claims the user, then reads. So if nobody had taken
// one when the ticks were saved, the next master reads them. It runs in a helper.
func (a *Actor) writePlain(ctx context.Context, epoch int64, w userlog.PlainWrite) error {
	results := a.registry.deps.Metrics.PlainWrites
	if err := a.registry.deps.Plain.WritePlain(ctx, a.user, w); err != nil {
		results.WithLabelValues("unknown").Inc()
		return err
	}
	if len(w.Entries) > 0 {
		if err := a.confirm(ctx, epoch); err != nil {
			results.WithLabelValues("not_confirmed").Inc()
			return err
		}
	}
	results.WithLabelValues("saved").Inc()
	return nil
}

var (
	// errReplaced means that this server may not be the master any more.
	errReplaced = errors.New("there may be a newer master")
	// errNotConfirmed means that ZooKeeper could not say it. Only with the journal:
	// then a user is not loaded again for that.
	errNotConfirmed = errors.New("nobody knows whether there is a newer master")
)

// confirm returns nil if, at some moment after the call, nobody had replaced this
// server as the master with the number epoch. Its errors are errReplaced and
// errNotConfirmed. It asks ZooKeeper, so it runs in a helper.
func (a *Actor) confirm(ctx context.Context, epoch int64) error {
	limit := helperLimit
	if a.split().Journal {
		limit = confirmLimit
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	if err := a.registry.term.Confirm(ctx, epoch); err != nil {
		if a.split().Journal && !errors.Is(err, shardroute.ErrReplaced) {
			return fmt.Errorf("%w: %w", errNotConfirmed, err)
		}
		return fmt.Errorf("%w: %w", errReplaced, err)
	}
	return nil
}

// doubt is called after confirm has failed. Loading the log again shows whether
// there is a newer master, and what it has saved.
func (a *Actor) doubt() {
	if a.state != nil {
		a.forget()
		a.tryAgain()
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

// confirmSkips takes the jobs out that saved nothing because something is not
// there. Nothing else tells an old master that it is wrong about that. They are
// answered as soon as it is sure that this server was still the master when it
// decided; the actor does not wait for it.
func (a *Actor) confirmSkips(jobs []*job, answers []reply, skipped []bool) (rest []*job, restAnswers []reply) {
	var waiting []*job
	var found []reply
	for i, j := range jobs {
		if skipped[i] {
			waiting, found = append(waiting, j), append(found, answers[i])
		} else {
			rest, restAnswers = append(rest, j), append(restAnswers, answers[i])
		}
	}
	epoch := a.epoch
	a.help(func(ctx context.Context) func() {
		err := a.confirm(ctx, epoch)
		for i, j := range waiting {
			if err != nil {
				j.answer(nil, ErrUnavailable)
			} else {
				j.answer(found[i].answer, found[i].err)
			}
		}
		return func() {
			if errors.Is(err, errReplaced) && a.epoch == epoch {
				a.doubt()
				return
			}
			for i, j := range waiting {
				if err == nil && found[i].err == nil {
					j.op.saved(a)
				}
			}
		}
	})
	return rest, restAnswers
}

// errRead wraps failures of the database while planning.
var errRead = errors.New("cannot read the log")

// plan plans one operation and reads the rows that it asks for.
func (a *Actor) plan(ctx context.Context, op Op, b *userlog.Batch) (any, error) {
	for {
		answer, err := op.plan(a, b)
		var inGroup *userlog.NeedGroupError
		if errors.As(err, &inGroup) {
			found, err := a.findInGroup(ctx, inGroup)
			if err != nil {
				return nil, errors.Join(errRead, err)
			}
			a.state.RememberGroupMessage(inGroup.ID, found)
			continue
		}
		var need *userlog.NeedError
		if !errors.As(err, &need) {
			return answer, err
		}
		if a.split().Journal && need.Key.Kind == userlog.KindID { // it can be in two tables
			ids := []string{need.Key.Sort}
			found, err := a.registry.deps.Plain.IDs(ctx, a.user, ids)
			if err != nil {
				return nil, errors.Join(errRead, err)
			}
			a.state.RememberIDs(ids, found)
			continue
		}
		row, err := a.registry.deps.Log.Row(ctx, a.user, need.Key)
		if err != nil {
			return nil, errors.Join(errRead, err)
		}
		a.state.Remember(need.Key, row)
	}
}

// finished notes that a task is done. Its row goes later.
func (a *Actor) finished(key string) {
	if a.split().Journal {
		if a.state != nil {
			a.state.Finish(key)
		}
		return
	}
	a.done[key] = true
	a.markSoon()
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
	if !b.Empty() || !a.split().Tasks { // finished tasks need no batch of their own
		a.state.PlanDone(b, a.done)
	}
	return nil
}

func (a *Actor) flushed() {
	if a.split().Journal { // acks and finished tasks go with a plain write
		a.flushAt, a.retry = time.Time{}, 0
		return
	}
	clear(a.acks)
	clear(a.done)
	a.flushAt, a.retry = time.Time{}, 0
	a.markAt, a.markRetry = time.Time{}, 0
	a.cleanAt, a.cleaning = time.Time{}, false
	a.unclear = false
}

// load claims the user and fills the state, from this server's copy if that is
// up to date.
func (a *Actor) load(ctx context.Context) error {
	term, limits := a.registry.term, a.registry.config.Limits
	epoch, ok := term.Current()
	if !ok {
		return ErrUnavailable
	}
	if !term.Owns(a.user, epoch) {
		return ErrNewerMaster // that of another shard; Confirm says nothing about it
	}
	since := time.Now()
	claimed, err := a.claim(ctx, epoch)
	if err != nil {
		return err
	}
	st := claimed.Static
	a.epoch = epoch
	copied := term.Warm(a.user)
	if copied != nil && copied.Rev != st.Rev {
		copied = nil
	}
	loaded, plain, err := a.read(ctx, copied == nil)
	if err != nil {
		return err
	}
	dirty := false
	if limits.Shared {
		if dirty, err = a.registry.deps.Groups.Hints.HasHint(ctx, a.user); err != nil {
			return err
		}
	}
	now, cache := time.Now(), a.registry.deps.Metrics.Cache
	if copied != nil {
		copied.Static = st
		a.state = copied
		cache.WithLabelValues("hit").Inc()
	} else {
		a.state = userlog.NewState(a.user, limits, st, loaded, now)
		cache.WithLabelValues("miss").Inc()
	}
	if limits.Split.Journal {
		lastSeq := claimed.LastSeq
		if a.keepsSeqs(epoch) {
			lastSeq = a.numbers.last
		}
		if err := a.addJournal(ctx, plain, lastSeq, since); err != nil {
			a.state = nil
			return err
		}
	} else if a.keepsSeqs(epoch) {
		a.state.Resume(a.numbers.last)
	}
	if dirty { // a message of a group was taken perhaps, and is in no number
		a.state.OpenGroups()
		a.hinted = true
	}
	a.numbers = numbers{}
	a.loadedTo = max(a.loadedTo, a.state.KnownTo())
	if limits.Split.Read && !limits.Split.Journal {
		a.state.AddPlain(plain, now)
		for device, seq := range a.state.Confirmed() {
			a.confirmed(device, seq, "")
		}
	}
	a.reconcileAcks()
	if a.unclear {
		a.flushSoon()
	}
	a.cleanLater()
	if !a.atRest() {
		a.hinted = true
	}
	a.published = 0
	if a.split().Read {
		for _, r := range a.routes {
			// Not further than what was sent: a batch that seemed to have failed can
			// have landed, with a number from below LogSeq.
			r.sent = max(r.acked, r.lastSent())
		}
	}
	if !a.routesKnown {
		a.findRoutes(0)
	}
	if a.state.DevicesDue(time.Now()) {
		a.checkAt = time.Now()
	}
	a.measure()
	return nil
}

// claim makes this server the owner of the user, and sets numbers aside for plain
// writes.
func (a *Actor) claim(ctx context.Context, epoch int64) (userlog.Claimed, error) {
	var o ClaimOptions
	if a.split().Journal && !a.keepsSeqs(epoch) {
		o.Reserve = reserveSeqs
	}
	return a.registry.deps.Log.Claim(ctx, a.user, epoch, o)
}

// read reads what the user has: the log, if there is no copy of it, and what plain
// writes have saved. Both must begin after the claim: only then nothing is missing
// that an earlier master has confirmed to somebody.
func (a *Actor) read(ctx context.Context, withLog bool) (log userlog.Loaded, plain userlog.PlainRows, err error) {
	deps := a.registry.deps
	g, ctx := errgroup.WithContext(ctx)
	if withLog {
		g.Go(func() (err error) {
			log, err = deps.Log.Load(ctx, a.user)
			return err
		})
	}
	if a.split().Read {
		g.Go(func() (err error) {
			plain, err = deps.Plain.LoadPlain(ctx, a.user)
			return err
		})
	}
	err = g.Wait()
	return log, plain, err
}

// forget throws the state away. The next request loads it again.
func (a *Actor) forget() {
	a.state, a.cleanAt = nil, time.Time{}
	a.measure()
}

// afterConflict finds out why a batch was refused. A nil error means that the
// state is good for another plan, or that it will be loaded again.
func (a *Actor) afterConflict(ctx context.Context, b *userlog.Batch) error {
	st, err := a.registry.deps.Log.Claim(ctx, a.user, a.epoch, ClaimOptions{})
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
			oldest = createdMs(a.state.Oldest())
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
	if len(a.inbox) > 0 || len(a.own) > 0 || !a.flushAt.IsZero() || a.saving != nil || a.sending || a.pushing() || !a.delivery.quiet() {
		return false
	}
	if a.split().Journal { // saveFacts comes last
		return len(a.journal.queue) == 0 && a.journal.round == nil && !a.journal.ticking && a.groups.quiet()
	}
	return a.markAt.IsZero()
}

// canIdle reports whether the actor may stop once it was not used for long.
func (a *Actor) canIdle() bool {
	if !a.quiet() || a.state != nil && !a.atRest() {
		return false
	}
	return !a.split().Journal || a.markAt.IsZero() && !a.unconfirmed()
}

func (a *Actor) idle() bool {
	return a.canIdle() && time.Since(a.lastUsed) >= a.registry.config.Idle
}

// leave stops the actor unless a request has just come in. The hint goes first:
// once the actor has left, another one could write the same hint. If tasks are
// left, the hint stays, and the sweep starts the user again. The rows of finished
// tasks go before it, so that a new master deletes them if this one cannot.
func (a *Actor) leave() bool {
	if a.split().Journal {
		a.saveFacts()
	} else {
		if a.state != nil && (a.state.FinishedRows() > 0 || a.split().Tasks && len(a.done) > 0) {
			a.clean()
			if a.process(nil); !a.flushAt.IsZero() {
				return a.fenced // it failed, and is tried again unless there is a newer master
			}
		}
		a.saveRest()
	}
	if a.hinted && a.state != nil && a.atRest() {
		if err := a.registry.deps.Hints.DeleteHints(context.WithoutCancel(a.ctx), a.user, a.epoch); err != nil {
			a.log.Warn("a hint was not deleted; the sweep looks at the user again", "err", err)
		}
		a.hinted, a.hintEpoch = false, 0
	}
	return a.registry.leave(a, false)
}

// saveRest saves what no batch and no plain write has taken along. It tries only
// once: without it, a few tasks and ticks are sent again.
func (a *Actor) saveRest() {
	if a.state != nil && (a.split().Tasks && len(a.done) > 0 || a.state.Unsaved(a.acks)) {
		a.markAt = time.Now()
		a.process(nil)
		a.settle()
	}
}

// end runs when the actor stops for any reason.
func (a *Actor) end() {
	a.settle() // its callers get the true answer
	switch {
	case a.fenced:
	case a.split().Journal:
		if a.ctx.Err() != nil { // otherwise leave has done it
			a.saveFacts()
		}
	case !a.flushAt.IsZero() && len(a.acks)+len(a.done) > 0:
		if time.Now().Before(a.flushAt) {
			a.flushAt = time.Now()
		}
		a.process(nil)
		a.settle()
	case a.ctx.Err() != nil: // otherwise leave has done it
		a.saveRest()
	}
	a.giveUpAcks()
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
	a.failAll(a.journal.round, ErrUnavailable)
	for _, jobs := range a.groups.opening {
		a.failAll(jobs, ErrUnavailable)
	}
	a.failQueue()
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
