package shard

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// fakeTerm is a term in which a test sets the grant.
type fakeTerm struct {
	grant shardroute.Grant // without a number: the term is over
	live  bool
}

func (f *fakeTerm) Current() (shardroute.Grant, bool) { return f.grant, f.live }
func (f *fakeTerm) Changes() <-chan struct{}          { return nil }

func (f *fakeTerm) Confirm(_ context.Context, epoch int64) error {
	if epoch != f.grant.Epoch {
		return shardroute.ErrReplaced
	}
	return nil
}

// changingTerm is a term whose grant changes while others use it.
type changingTerm struct {
	grant   atomic.Pointer[shardroute.Grant]
	changes chan struct{}
}

func (c *changingTerm) set(g shardroute.Grant) {
	c.grant.Store(&g)
	c.changes <- struct{}{}
}

func (c *changingTerm) Current() (shardroute.Grant, bool)    { return *c.grant.Load(), true }
func (c *changingTerm) Changes() <-chan struct{}             { return c.changes }
func (c *changingTerm) Confirm(context.Context, int64) error { return nil }

func newRing(t *testing.T, version int32, shards ...shardroute.ShardID) *shardroute.Ring {
	t.Helper()
	ring, err := shardroute.NewRing(version, shardroute.DefaultVNodes, shards)
	if err != nil {
		t.Fatal(err)
	}
	return ring
}

// userOf returns a user of this shard.
func userOf(ring *shardroute.Ring, shard shardroute.ShardID) userlog.UserID {
	for {
		if u := userlog.UserID(uuid.New()); shardOf(ring, u) == shard {
			return u
		}
	}
}

// Actors must not claim a user that has gone to another shard: ZooKeeper confirms
// the new number of this shard, but that says nothing about him.
func TestWhichUsersATermOwns(t *testing.T) {
	t.Parallel()
	one, two := newRing(t, 1, "s0"), newRing(t, 2, "s0", "s1")
	stays, goes := userOf(two, "s0"), userOf(two, "s1")
	term := &fakeTerm{}
	m := mastership("s0", term, nil)
	for _, tt := range []struct {
		name  string
		grant shardroute.Grant
		live  bool
		epoch int64 // that the actor has seen
		stays bool  // whether the term owns the one that stays, and the one that goes
		goes  bool
	}{
		{"one shard", shardroute.Grant{Epoch: 5, Ring: one}, true, 5, true, true},
		{"a second shard", shardroute.Grant{Epoch: 8, Ring: two}, true, 8, true, false},
		{"an actor that saw the number before", shardroute.Grant{Epoch: 8, Ring: two}, true, 5, false, false},
		{"ZooKeeper does not answer", shardroute.Grant{Epoch: 8, Ring: two}, false, 8, true, false},
		{"the term is over", shardroute.Grant{}, false, 8, false, false},
	} {
		term.grant, term.live = tt.grant, tt.live
		if s, g := m.Owns(stays, tt.epoch), m.Owns(goes, tt.epoch); s != tt.stays || g != tt.goes {
			t.Errorf("%s: owns %v and %v, want %v and %v", tt.name, s, g, tt.stays, tt.goes)
		}
		if epoch, ok := m.Current(); epoch != tt.grant.Epoch || ok != tt.live {
			t.Errorf("%s: current is %d, %v", tt.name, epoch, ok)
		}
		if err := m.Confirm(t.Context(), tt.epoch); (err == nil) != (tt.epoch == tt.grant.Epoch) || err != nil && !errors.Is(err, shardroute.ErrReplaced) {
			t.Errorf("%s: confirm returns %v", tt.name, err)
		}
	}
}
