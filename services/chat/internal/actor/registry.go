// Package actor runs one goroutine for each active user. It owns the user's log
// in memory, collects the requests that wait, and saves them in one batch.
package actor

import (
	"container/list"
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

var (
	// ErrBusy means that the user's inbox or task list is full, or that acks take
	// too much memory. Try again.
	ErrBusy = userlog.ErrBusy
	// ErrUnavailable means that the request may or may not have been carried
	// out. Try again, perhaps at another master.
	ErrUnavailable = errors.New("not available now")
)

// Config has the limits of the actors.
type Config struct {
	Inbox      int           // requests that can wait for one user
	Idle       time.Duration // an actor stops after this time without work
	FlushDelay time.Duration // how long acks and finished tasks wait for a write
	Limits     userlog.Limits
}

// Deps are what the actors work with.
type Deps struct {
	Log     LogStore
	Plain   PlainStore // used only with Limits.Split
	Hints   HintStore
	Devices Deliverer
	Routes  RouteSource
	Tasks   TaskSender
	Users   DeviceLister
	Slaves  Publisher
	Metrics *metrics.Metrics
	Logger  *slog.Logger
	// Acks decides for all shards of this server together when acks are saved, and
	// needs Metrics.Acks. It works only with Split.Journal. nil: each actor waits
	// for its own FlushDelay.
	Acks *ackbatch.Scheduler
	// Proves says that Plain takes a write only from the newest master, and that the
	// next one reads all that was saved before it took over. Then a plain write that
	// was saved shows that this server was still the master, and nobody has to ask
	// ZooKeeper. BookKeeper does that: a new master first closes the ledgers.
	Proves bool
}

// Budget limits the memory of all cached logs of one server, in all shards.
type Budget struct {
	limit int64
	used  atomic.Int64
	m     *metrics.Metrics
}

// NewBudget makes a budget of some bytes.
func NewBudget(limit int64, m *metrics.Metrics) *Budget { return &Budget{limit: limit, m: m} }

// Add changes the memory in use and reports whether it is over the limit.
func (b *Budget) Add(bytes int) (over bool) {
	used := b.used.Add(int64(bytes))
	b.m.CacheBytes.Set(float64(used))
	return used > b.limit
}

// Mastership is what one term as master gives to the registry.
type Mastership struct {
	// Current returns this master's number. It is false when the server must
	// not accept work.
	Current func() (epoch int64, ok bool)
	// Confirm returns nil if nobody had replaced this master, whose number was
	// epoch, at some moment after the call. It is used only with Split.Receipts
	// and Fixes.ConfirmSkips. shardroute.ErrReplaced: somebody may have; any other
	// error says nothing about it.
	Confirm func(ctx context.Context, epoch int64) error
	// Owns reports whether a user belongs to this shard in the ring that the
	// number epoch was given under. When the ring changes, actors of users that
	// move away still run for a moment. Whoever uses Confirm must not claim such a
	// user with the new number: that is good, but another shard has the user.
	Owns func(u userlog.UserID, epoch int64) bool
	// Warm takes the copy that this server had of a user as a slave, or nil.
	Warm func(userlog.UserID) *userlog.State
}

// Registry has the actors of one shard for one term as master. A user never has
// two actors in one registry.
type Registry struct {
	config Config
	deps   Deps
	term   Mastership
	budget *Budget

	ctx  context.Context // ends all actors; the registry is their owner
	stop context.CancelFunc
	wg   sync.WaitGroup

	mu      sync.Mutex
	closed  bool
	actors  map[userlog.UserID]*Actor
	order   *list.List // of *Actor, the most recently used first
	numbers map[userlog.UserID]numbers
}

// numbers says where the last actor of a user stopped giving out seqs, and as
// which master. Without it, all that were set aside count as used.
type numbers struct{ epoch, last int64 }

const maxNumbers = 1 << 17 // users, about 10 MB

// NewRegistry makes an empty registry. Close must be called.
func NewRegistry(c Config, d Deps, term Mastership, budget *Budget) *Registry {
	ctx, stop := context.WithCancel(context.Background())
	return &Registry{config: c, deps: d, term: term, budget: budget, ctx: ctx, stop: stop,
		actors: map[userlog.UserID]*Actor{}, order: list.New(), numbers: map[userlog.UserID]numbers{}}
}

// Do gives an operation to the user's actor and waits for the answer. Its errors
// are ErrBusy, ErrUnavailable, those of the operation, and ctx's.
func (r *Registry) Do(ctx context.Context, u userlog.UserID, op Op) (any, error) {
	wait, err := r.Start(ctx, u, op)
	if err != nil {
		return nil, err
	}
	return wait()
}

// Start gives an operation to the user's actor. Operations of one user are
// carried out in the order of the calls, but ticks can get a place after later
// ones. wait must be called for the answer.
func (r *Registry) Start(ctx context.Context, u userlog.UserID, op Op) (wait func() (any, error), err error) {
	if _, isSend := op.(Send); isSend && r.deps.Acks.Throttled() {
		r.deps.Metrics.Acks.SendsRefused.Inc()
		return nil, ErrBusy
	}
	j := &job{op: op, gone: ctx.Done(), reply: make(chan reply, 1)}
	if err := r.submit(u, j); err != nil {
		return nil, err
	}
	return func() (any, error) {
		select {
		case answer := <-j.reply:
			return answer.answer, answer.err
		case <-ctx.Done():
		}
		select { // whoever waits for several actors comes here late, also for a ready answer
		case answer := <-j.reply:
			return answer.answer, answer.err
		default:
			return nil, ctx.Err()
		}
	}, nil
}

// Tell gives an operation to the user's actor without waiting. It is lost if the
// inbox is full.
func (r *Registry) Tell(u userlog.UserID, op Op) { _ = r.submit(u, &job{op: op}) }

func (r *Registry) submit(u userlog.UserID, j *job) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrUnavailable
	}
	a := r.actors[u]
	if a == nil {
		a = newActor(r, u)
		a.numbers = r.numbers[u]
		delete(r.numbers, u)
		r.actors[u] = a
		a.place = r.order.PushFront(a)
		r.deps.Metrics.Actors.Inc()
		r.wg.Go(a.run)
	} else {
		r.order.MoveToFront(a.place)
	}
	select {
	case a.inbox <- j:
		return nil
	default:
		return ErrBusy
	}
}

// Has reports whether a user has an actor now.
func (r *Registry) Has(u userlog.UserID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.actors[u] != nil
}

// leave removes an actor that wants to stop. It fails if a request came in the
// meantime, unless force is set: then the actor must answer what is left.
func (r *Registry) leave(a *Actor, force bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(a.inbox) > 0 && !force {
		return false
	}
	if r.actors[a.user] == a {
		delete(r.actors, a.user)
		r.order.Remove(a.place)
		r.deps.Metrics.Actors.Dec()
		if a.state != nil && r.config.Limits.Split.Receipts && (!r.config.Limits.Split.Journal || a.state.Room() >= fewSeqs) {
			if len(r.numbers) == maxNumbers {
				for u := range r.numbers { // any one: it only costs him another batch
					delete(r.numbers, u)
					break
				}
			}
			r.numbers[a.user] = numbers{a.epoch, a.state.LastSeq()}
		}
	}
	return true
}

// resize accounts for the memory of one actor. Over the limit it asks the least
// recently used ones to stop. They do so only while they have nothing to do.
func (r *Registry) resize(change int) {
	const atOnce = 8
	if !r.budget.Add(change) || change <= 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.order.Back()
	for range atOnce {
		if e == nil {
			return
		}
		select {
		case e.Value.(*Actor).evict <- struct{}{}:
		default: // it was asked before
		}
		e = e.Prev()
	}
}

// Drop stops the actors of users for which lost is true, and waits for them.
func (r *Registry) Drop(lost func(userlog.UserID) bool) {
	r.mu.Lock()
	var leaving []*Actor
	for u, a := range r.actors {
		if lost(u) {
			leaving = append(leaving, a)
		}
	}
	r.mu.Unlock()
	for _, a := range leaving {
		a.stop()
	}
	for _, a := range leaving {
		<-a.stopped
	}
}

// Close stops all actors and waits for them. They save waiting acks first.
func (r *Registry) Close() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	r.stop()
	r.wg.Wait()
}

// Tasks returns the number of unfinished tasks and the time of the oldest.
func (r *Registry) Tasks() (waiting int, oldest time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, a := range r.actors {
		waiting += int(a.waiting.Load())
		if ms := a.oldestMs.Load(); ms > 0 {
			oldest = earliest(oldest, time.UnixMilli(ms))
		}
	}
	return waiting, oldest
}
