// Package shard runs this server's part in one shard: as master it owns the
// actors, and as slave it follows the master and keeps a copy of its cache.
package shard

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const (
	hintReaders = 32
	followAgain = 200 * time.Millisecond
	sweepRetry  = time.Second
)

// Hints finds users that may have unfinished tasks.
type Hints interface {
	// Hinted calls f for each of them in a slot. epoch is the number of this master: an
	// answer must have everything that the masters before it have saved.
	Hinted(ctx context.Context, slot shardroute.Slot, epoch int64, f func(userlog.UserID)) error
}

// Peers connects to other Chat servers.
type Peers interface {
	// Conn returns the connection to a server. It stays open until release.
	Conn(addr string) (conn *grpc.ClientConn, release func(), err error)
}

// Deps are what a shard needs. Actors.Slaves is set by New.
type Deps struct {
	Actors     actor.Config
	ActorDeps  actor.Deps
	Budget     *actor.Budget
	Hints      Hints
	Peers      Peers
	Watcher    *shardroute.Watcher
	SweepEvery time.Duration
	// This server asks for the shard of a server with more shards if no master has
	// changed for BalanceAfter (0: never) and Ready returns nil.
	BalanceAfter time.Duration
	Ready        func(context.Context) error
	// SameShards says whether the saved data was made with this ring. The shard works
	// only with a ring for which it returns nil. actor.ErrOtherShards ends Run.
	SameShards func(ctx context.Context, ring *shardroute.Ring) error
	Metrics    *metrics.Metrics
	Log        *slog.Logger
}

// Shard is this server's part in one shard.
type Shard struct {
	id     shardroute.ShardID
	self   shardroute.Server
	deps   Deps
	log    *slog.Logger
	copies *copies
	leader atomic.Pointer[leadership] // nil unless this server is master

	following     sync.WaitGroup
	stopFollowing context.CancelFunc
}

type leadership struct {
	term   *checkedTerm
	actors *actor.Registry
	hub    *Hub
}

// term is what the actors need of a *shardroute.Term.
type term interface {
	Current() (shardroute.Grant, bool)
	Changes() <-chan struct{}
	Confirm(ctx context.Context, epoch int64) error
}

// checkedTerm is a term for the actors: one that gives no rights for a ring before
// SameShards has accepted it.
type checkedTerm struct {
	term
	ring atomic.Pointer[shardroute.Ring] // nil: none yet
}

func (t *checkedTerm) Current() (shardroute.Grant, bool) {
	grant, ok := t.term.Current()
	if grant.Ring != t.ring.Load() {
		return shardroute.Grant{}, false
	}
	return grant, ok
}

// mastership is what the actors of a shard know about a term.
func mastership(id shardroute.ShardID, t term, warm func(userlog.UserID) *userlog.State) actor.Mastership {
	return actor.Mastership{
		Current: func() (int64, bool) {
			grant, ok := t.Current()
			return grant.Epoch, ok
		},
		Confirm: t.Confirm,
		Owns: func(u userlog.UserID, epoch int64) bool {
			grant, _ := t.Current()
			return grant.Epoch == epoch && shardOf(grant.Ring, u) == id
		},
		Warm: warm,
	}
}

func shardOf(ring *shardroute.Ring, u userlog.UserID) shardroute.ShardID {
	return ring.Owner(shardroute.SlotOf(uuid.UUID(u)))
}

// New makes a shard. Run starts it.
func New(id shardroute.ShardID, self shardroute.Server, d Deps) *Shard {
	d.Metrics.Master.WithLabelValues(string(id)).Set(0)
	return &Shard{id: id, self: self, deps: d, log: d.Log.With("shard", id), copies: newCopies(d.Actors.Limits, d.Budget)}
}

// ID is the shard's name.
func (s *Shard) ID() shardroute.ShardID { return s.id }

// Actors returns the actors for a user. It is false if this server is not the
// master for the user, or must not accept work now.
func (s *Shard) Actors(u userlog.UserID) (*actor.Registry, bool) {
	l := s.leader.Load()
	if l == nil {
		return nil, false
	}
	if grant, ok := l.term.Current(); !ok || shardOf(grant.Ring, u) != s.id {
		return nil, false
	}
	return l.actors, true
}

// Join adds a slave that follows this master. It is false if this server is not
// the master.
func (s *Shard) Join() (f *Follower, leave func(), ok bool) {
	l := s.leader.Load()
	if l == nil {
		return nil, nil, false
	}
	f = l.hub.Join()
	if s.leader.Load() != l { // the hub may have been closed before Join
		l.hub.Leave(f)
		return nil, nil, false
	}
	return f, func() { l.hub.Leave(f) }, true
}

// Tasks returns the number of unfinished tasks and the time of the oldest.
func (s *Shard) Tasks() (waiting int, oldest time.Time) {
	if l := s.leader.Load(); l != nil {
		return l.actors.Tasks()
	}
	return 0, time.Time{}
}

// Copies is the number of users in the slave's cache.
func (s *Shard) Copies() int { return s.copies.len() }

// Run takes part until ctx ends.
func (s *Shard) Run(ctx context.Context, session *shardroute.Session) error {
	s.follow(ctx)
	defer func() { s.unfollow() }()
	candidate := shardroute.NewCandidate(session, s.id, s.self, s.deps.Log)
	candidate.Balance(s.deps.Watcher, s.deps.BalanceAfter, s.deps.Ready)
	return candidate.Run(ctx, func(leadCtx context.Context, term *shardroute.Term) error {
		s.unfollow()
		err := s.lead(leadCtx, term)
		s.follow(ctx)
		return err
	})
}

// lead works as master until ctx ends, and then waits for all actors. An error means
// that this server can never lead the shard.
func (s *Shard) lead(ctx context.Context, granted term) error {
	start := time.Now()
	hub := NewHub(s.log)
	deps := s.deps.ActorDeps
	deps.Slaves = hub
	l := &leadership{term: &checkedTerm{term: granted}, hub: hub}
	l.actors = actor.NewRegistry(s.deps.Actors, deps, mastership(s.id, l.term, s.copies.take), s.deps.Budget)
	s.leader.Store(l)
	master := s.deps.Metrics.Master.WithLabelValues(string(s.id))
	master.Set(1)

	err := s.work(ctx, l, start)

	master.Set(0)
	s.leader.Store(nil)
	hub.Close()
	l.actors.Close()
	s.copies.clear()
	return err
}

// work keeps up with changes of the ring and looks for unfinished work.
func (s *Shard) work(ctx context.Context, l *leadership, start time.Time) error {
	sweep := time.NewTimer(0)
	defer sweep.Stop()
	epoch := s.deps.Metrics.Epoch.WithLabelValues(string(s.id))
	first := true
	var ring *shardroute.Ring
	for {
		if grant, ok := l.term.term.Current(); ok {
			epoch.Set(float64(grant.Epoch))
			if grant.Ring != ring {
				err := s.accept(ctx, grant.Ring)
				if errors.Is(err, actor.ErrOtherShards) {
					return err
				}
				if err == nil {
					l.term.ring.Store(grant.Ring)
					if ring != nil {
						l.actors.Drop(func(u userlog.UserID) bool { return shardOf(grant.Ring, u) != s.id })
					}
					ring = grant.Ring
					sweep.Reset(0) // for the slots that this shard has gained
				} else if ctx.Err() == nil { // the next sweep comes here again
					s.log.Warn("cannot check the list of shards, trying again", "err", err)
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-l.term.Changes():
		case <-sweep.C:
			next := s.deps.SweepEvery
			if err := s.sweep(ctx, l); err != nil {
				if ctx.Err() == nil {
					s.log.Warn("cannot look for unfinished work, trying again", "err", err)
				}
				next = min(next, sweepRetry)
			} else if first {
				first = false
				s.deps.Metrics.TakeoverSeconds.Observe(time.Since(start).Seconds())
			} else {
				s.copies.clear() // who was not active until now is not worth the memory
			}
			sweep.Reset(next)
		}
	}
}

// accept returns nil if this shard can work with a ring.
func (s *Shard) accept(ctx context.Context, ring *shardroute.Ring) error {
	if !slices.Contains(ring.Shards(), s.id) {
		return fmt.Errorf("%w: %s is not in %s", actor.ErrOtherShards, s.id, ring)
	}
	return s.deps.SameShards(ctx, ring)
}

// sweep starts the actors of all users of this shard that may have unfinished
// tasks.
func (s *Shard) sweep(ctx context.Context, l *leadership) error {
	grant, ok := l.term.Current()
	if !ok {
		return fmt.Errorf("sweep: %w", actor.ErrUnavailable)
	}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(hintReaders)
	for slot := range shardroute.Slot(shardroute.Slots) {
		if grant.Ring.Owner(slot) != s.id || ctx.Err() != nil {
			continue
		}
		g.Go(func() error {
			return s.deps.Hints.Hinted(ctx, slot, grant.Epoch, func(u userlog.UserID) {
				if !l.actors.Has(u) {
					l.actors.Tell(u, actor.Wake{})
				}
			})
		})
	}
	return g.Wait()
}

// follow starts to follow the master, whoever it is. Only Run's own calls start
// and stop it, one after the other.
func (s *Shard) follow(ctx context.Context) {
	ctx, s.stopFollowing = context.WithCancel(ctx)
	s.following.Go(func() {
		for ctx.Err() == nil {
			if err := s.followMaster(ctx); err != nil && ctx.Err() == nil {
				s.log.Debug("not following a master", "err", err)
			}
			select {
			case <-time.After(followAgain):
			case <-ctx.Done():
			}
		}
	})
}

func (s *Shard) unfollow() {
	s.stopFollowing()
	s.following.Wait()
}

// followMaster keeps the copies up to date until the stream ends. It returns
// nil if there is nobody to follow. The copies stay after the end, because this
// server may be the next master. They are cleared when it follows again.
func (s *Shard) followMaster(ctx context.Context) error {
	master, ok := s.deps.Watcher.Table().Master(s.id)
	if !ok || master.Addr == s.self.Addr {
		return nil
	}
	conn, release, err := s.deps.Peers.Conn(master.Addr)
	if err != nil {
		return err
	}
	defer release()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := chatv1.NewReplicaServiceClient(conn).Follow(ctx,
		&chatv1.FollowRequest{ShardId: string(s.id)}, grpc.MaxCallRecvMsgSize(maxUpdate+1<<20))
	if err != nil {
		return fmt.Errorf("follow: %w", err)
	}
	if _, err := stream.Header(); err != nil {
		return fmt.Errorf("follow: %w", err)
	}
	cleared := false
	for {
		update, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("follow: %w", err)
		}
		if !cleared {
			s.copies.clear()
			cleared = true
		}
		if err := s.copies.apply(update); err != nil {
			s.log.Error("an update of the master cannot be read", "err", err)
		}
	}
}
