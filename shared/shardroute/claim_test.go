//go:build integration

package shardroute

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// The transaction at the end of a handover must do nothing if anything has
// changed since the asking server looked. Such a server may have been paused for
// a long time.
func TestTakingAReleasedShard(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	ctx := t.Context()
	log := slog.New(slog.NewTextHandler(t.Output(), nil))
	open := func() *Session {
		s, err := Dial([]string{addr}, 10*time.Second, log)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		return s
	}
	old, next := open(), open()
	if err := CreateRing(ctx, next, []ShardID{"s0"}); err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	read := func(path string) node {
		t.Helper()
		n, err := readNode(ctx, next, path)
		must(err)
		return n
	}

	number := 0
	for name, change := range map[string]func(shard ShardID, was seen){
		"nothing": nil,
		"another shard took a number": func(_ ShardID, was seen) {
			must(transact(ctx, old, &zk.SetDataRequest{Path: epochPath, Data: was.counter.data, Version: was.counter.version}))
		},
		"the master took its shard back": func(shard ShardID, was seen) {
			must(transact(ctx, old, &zk.SetDataRequest{Path: masterPath(shard), Data: was.master.data, Version: was.master.version}))
		},
		"the master is gone": func(shard ShardID, was seen) {
			must(transact(ctx, old, &zk.DeleteRequest{Path: masterPath(shard), Version: was.master.version}))
		},
		// A new node starts with the same version as the old one. Only the
		// counter shows the difference.
		"there is another master": func(shard ShardID, was seen) {
			last, err := strconv.ParseInt(string(was.counter.data), 10, 64)
			must(err)
			must(transact(ctx, old,
				&zk.SetDataRequest{Path: epochPath, Data: []byte(strconv.FormatInt(last+1, 10)), Version: was.counter.version},
				&zk.DeleteRequest{Path: masterPath(shard), Version: was.master.version},
				&zk.CreateRequest{Path: masterPath(shard), Data: was.master.data, Acl: zk.WorldACL(zk.PermAll), Flags: zk.FlagEphemeral}))
			if now := read(masterPath(shard)); now.version != was.master.version {
				t.Fatalf("the new node has version %d, not %d; this test shows nothing", now.version, was.master.version)
			}
		},
		"the request is gone": func(_ ShardID, was seen) {
			must(transact(ctx, old, &zk.DeleteRequest{Path: handoverPath, Version: was.handover.version}))
		},
		"the candidate node is gone": func(_ ShardID, was seen) {
			must(transact(ctx, old, &zk.DeleteRequest{Path: was.own, Version: -1}))
		},
		"the ring has changed": func(_ ShardID, was seen) {
			must(ReplaceShards(ctx, old, was.ring, []ShardID{"s0", "s1"}))
		},
	} {
		number++
		shard := ShardID(fmt.Sprintf("test-%d", number))
		t.Run(name, func(t *testing.T) {
			master := NewCandidate(old, shard, Server{Addr: "old:1", Instance: "old"}, log)
			_, oldID, err := old.waitLive(ctx)
			must(err)
			st, _ := old.look()
			term, _, err := master.try(ctx, st, oldID)
			must(err)

			asking := NewCandidate(next, shard, Server{Addr: "next:1", Instance: "next"}, log)
			_, nextID, err := next.waitLive(ctx)
			must(err)
			own, before, err := asking.position(ctx, nextID)
			must(err)
			if own == "" || before == "" {
				t.Fatalf("candidate %q after %q", own, before)
			}
			if reserved, err := asking.reserve(ctx); !reserved || err != nil {
				t.Fatalf("reserve = %v, %v", reserved, err)
			}
			h := handover{Shard: shard, To: "next", Epoch: term.grant.Load().Epoch}
			must(h.write(ctx, next, 0))
			h.Released = true
			must(h.write(ctx, old, 1))

			ring, err := ReadRing(ctx, next)
			must(err)
			was := seen{counter: read(epochPath), ring: ring, own: own, master: read(masterPath(shard)), handover: read(handoverPath)}
			if change != nil {
				change(shard, was)
			}
			counter, holder := read(epochPath), read(masterPath(shard))
			epoch, err := asking.claim(ctx, was)
			now := read(masterPath(shard))
			if change == nil {
				got, _ := decodeMaster(shard, now.data)
				if err != nil || got != (Master{shard, "next:1", epoch}) || epoch <= h.Epoch || now.owner != nextID || read(handoverPath).exists {
					t.Errorf("claim = %d, %v, and the master is %+v of session %d", epoch, err, got, now.owner)
				}
			} else if !errors.Is(err, errConflict) || now.owner != holder.owner || string(now.data) != string(holder.data) ||
				string(read(epochPath).data) != string(counter.data) {
				t.Errorf("claim = %d, %v, and the master is %s", epoch, err, now.data)
			}
			must(asking.unreserve(context.WithoutCancel(ctx), nextID))
			if read(handoverPath).exists {
				t.Error("the request is still there")
			}
		})
	}
}
