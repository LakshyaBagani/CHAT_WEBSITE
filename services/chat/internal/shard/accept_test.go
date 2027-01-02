package shard

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// leader is a shard of this server that became master.
type leader struct {
	*Shard
	ended chan error
	stop  context.CancelFunc
}

func lead(t *testing.T, id shardroute.ShardID, granted term, same func(*shardroute.Ring) error) leader {
	m, o := metrics.New(prometheus.NewRegistry()), &outside{route: map[userlog.DeviceID]actor.Route{}}
	store := storetest.NewMemory(time.Now)
	s := New(id, shardroute.Server{Addr: "a", Instance: "a"}, Deps{
		Actors:    actor.Config{Inbox: 256, Idle: 5 * time.Minute, FlushDelay: 200 * time.Millisecond, Limits: limits},
		ActorDeps: actor.Deps{Log: store, Plain: store, Hints: store, Devices: o, Routes: o, Tasks: o, Users: o, Metrics: m, Logger: quiet},
		Budget:    actor.NewBudget(64<<20, m), Hints: store, SweepEvery: time.Minute, Metrics: m, Log: quiet,
		SameShards: func(_ context.Context, ring *shardroute.Ring) error { return same(ring) },
	})
	ctx, stop := context.WithCancel(t.Context())
	l := leader{s, make(chan error, 1), stop}
	go func() { l.ended <- s.lead(ctx, granted) }()
	synctest.Wait()
	return l
}

// save lets the shard save something for a user.
func (l leader) save(t *testing.T, u userlog.UserID) error {
	leads := l.leader.Load()
	if leads == nil {
		return errors.New("not the master")
	}
	_, err := leads.actors.Do(t.Context(), u, actor.RegisterDevice{Device: userlog.DeviceID(uuid.New()), Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})
	return err
}

// Nothing may be saved before it is known that the ledgers were made with this
// list, because the user may have the rest of his data in another shard.
func TestAShardWaitsForTheCheckOfTheList(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ring := newRing(t, 1, "s0", "s1")
		u := userOf(ring, "s0")
		var back atomic.Bool
		l := lead(t, "s0", &fakeTerm{shardroute.Grant{Epoch: 5, Ring: ring}, true}, func(*shardroute.Ring) error {
			if !back.Load() {
				return errors.New("the bridge is away")
			}
			return nil
		})
		if err := l.save(t, u); !errors.Is(err, actor.ErrUnavailable) {
			t.Errorf("without a check: %v", err)
		}
		time.Sleep(time.Minute)
		if err := l.save(t, u); !errors.Is(err, actor.ErrUnavailable) {
			t.Errorf("after a minute without a check: %v", err)
		}
		back.Store(true)
		time.Sleep(2 * sweepRetry)
		if err := l.save(t, u); err != nil {
			t.Errorf("after the check: %v", err)
		}
		l.stop()
		if err := <-l.ended; err != nil {
			t.Errorf("a normal stop returns %v", err)
		}
	})
}

func TestAShardRefusesAnotherList(t *testing.T) {
	t.Parallel()
	made := newRing(t, 1, "s0", "s1")
	same := func(ring *shardroute.Ring) error {
		if !slices.Equal(ring.Shards(), made.Shards()) {
			return actor.ErrOtherShards
		}
		return nil
	}
	for name, tt := range map[string]struct {
		id   shardroute.ShardID
		ring *shardroute.Ring
	}{
		"one more":                  {"s0", newRing(t, 2, "s0", "s1", "s2")},
		"one less":                  {"s0", newRing(t, 2, "s0")},
		"a shard that nobody knows": {"s2", made},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := lead(t, tt.id, &fakeTerm{shardroute.Grant{Epoch: 5, Ring: tt.ring}, true}, same)
				if err := <-l.ended; !errors.Is(err, actor.ErrOtherShards) {
					t.Errorf("it ends with %v", err)
				}
				if err := l.save(t, userOf(tt.ring, "s0")); err == nil {
					t.Error("something was saved")
				}
				l.stop()
			})
		})
	}
}

// The list changes while the shard works. From that moment it saves nothing.
func TestAListThatChangesEndsTheShard(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		made, other := newRing(t, 1, "s0", "s1"), newRing(t, 2, "s0", "s1", "s2")
		granted := &changingTerm{changes: make(chan struct{}, 1)}
		granted.set(shardroute.Grant{Epoch: 5, Ring: made})
		checked := make(chan struct{})
		l := lead(t, "s0", granted, func(ring *shardroute.Ring) error {
			if ring == made {
				return nil
			}
			<-checked
			return actor.ErrOtherShards
		})
		u := userOf(other, "s0")
		if err := l.save(t, u); err != nil {
			t.Fatal(err)
		}
		granted.set(shardroute.Grant{Epoch: 6, Ring: other})
		if err := l.save(t, u); !errors.Is(err, actor.ErrUnavailable) {
			t.Errorf("with a list that nobody has checked: %v", err)
		}
		close(checked)
		if err := <-l.ended; !errors.Is(err, actor.ErrOtherShards) {
			t.Errorf("it ends with %v", err)
		}
		l.stop()
	})
}

// numbers are hints that note with which number somebody asks for them.
type numbers struct{ seen sync.Map }

func (n *numbers) Hinted(_ context.Context, _ shardroute.Slot, epoch int64, _ func(userlog.UserID)) error {
	n.seen.Store(epoch, true)
	return nil
}

// The store can have an old state of the shard. Only the number of this master tells.
func TestASweepNamesItsNumber(t *testing.T) {
	t.Parallel()
	ring, asked := newRing(t, 1, "s0"), &numbers{}
	s := &Shard{id: "s0", deps: Deps{Hints: asked}}
	l := &leadership{term: &checkedTerm{term: &fakeTerm{shardroute.Grant{Epoch: 6, Ring: ring}, true}}}
	l.term.ring.Store(ring)
	if err := s.sweep(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	asked.seen.Range(func(epoch, _ any) bool {
		if epoch != int64(6) {
			t.Errorf("a sweep of master 6 asks with %d", epoch)
		}
		return true
	})
	if _, ok := asked.seen.Load(int64(6)); !ok {
		t.Error("the sweep asked for nothing")
	}
}
