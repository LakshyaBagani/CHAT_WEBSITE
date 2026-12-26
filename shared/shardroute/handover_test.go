//go:build integration

package shardroute_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

const handoverPath = "/chat/handover"

// member is a server with a candidate for several shards. As a real one, it has
// one session and one watcher for all of them.
type member map[shardroute.ShardID]*chatServer

type memberOptions struct {
	after  time.Duration               // 0: it never asks for a shard
	ready  func(context.Context) error // nil: always
	finish func()
}

func startMember(t *testing.T, s *shardroute.Session, name string, o memberOptions, shards ...shardroute.ShardID) member {
	t.Helper()
	if o.ready == nil {
		o.ready = func(context.Context) error { return nil }
	}
	w := watch(t, s)
	m := member{}
	for _, shard := range shards {
		m[shard] = &chatServer{finish: o.finish}
		m[shard].start(t, s, shard, name, func(c *shardroute.Candidate) { c.Balance(w, o.after, o.ready) })
	}
	return m
}

// masterOf returns how many shards the server is the master of.
func (m member) masterOf() (shards int) {
	for _, cs := range m {
		if cs.isMaster() {
			shards++
		}
	}
	return shards
}

// observer follows the masters as Connection does. A shard must never be without
// one, and its number must grow.
type observer struct {
	stop  func()
	moves []time.Time // to another server; read it after stop
}

func observe(t *testing.T, w *shardroute.Watcher) *observer {
	o := &observer{}
	o.stop = runUntilCleanup(t, func(ctx context.Context) error {
		last := w.Table()
		for ctx.Err() == nil {
			table := w.Table()
			for _, shard := range table.Ring().Shards() {
				before, _ := last.Master(shard)
				now, ok := table.Master(shard)
				if !ok || now.Epoch < before.Epoch {
					t.Errorf("shard %s went from %+v to %+v", shard, before, now)
				}
				if now.Addr != before.Addr {
					o.moves = append(o.moves, time.Now())
				}
			}
			last = table
			time.Sleep(time.Millisecond)
		}
		return nil
	})
	return o
}

func TestMastersSpreadOverTheServers(t *testing.T) {
	const after = 2 * time.Second
	left, right := []shardroute.ShardID{"s0", "s1", "s2"}, []shardroute.ShardID{"s3", "s4", "s5"}
	tests := map[string]struct {
		first     map[string][]shardroute.ShardID // the servers that become masters of everything
		others    map[string][]shardroute.ShardID
		handovers int
	}{
		"two shards on three servers": {
			map[string][]shardroute.ShardID{"chat-1": left[:2]},
			map[string][]shardroute.ShardID{"chat-2": left[:2], "chat-3": left[:2]},
			1,
		},
		"six shards on six servers": {
			map[string][]shardroute.ShardID{"chat-1": left, "chat-4": right},
			map[string][]shardroute.ShardID{"chat-2": left, "chat-3": left, "chat-5": right, "chat-6": right},
			4,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			addr := testkit.ZooKeeper(t)
			admin := dial(t, addr)
			var ring []shardroute.ShardID
			for _, shards := range tt.first {
				ring = append(ring, shards...)
			}
			createRing(t, admin, ring...)
			w := watch(t, admin)

			members := map[string]member{}
			start := func(servers map[string][]shardroute.ShardID) {
				for name, shards := range servers {
					members[name] = startMember(t, dial(t, addr), name,
						memberOptions{after: after, finish: func() { time.Sleep(100 * time.Millisecond) }}, shards...)
				}
			}
			start(tt.first)
			testkit.Eventually(t, soon, "the first servers to have every shard", func() bool {
				for name, shards := range tt.first {
					if members[name].masterOf() != len(shards) {
						return false
					}
				}
				for _, shard := range ring {
					if _, ok := w.Table().Master(shard); !ok {
						return false
					}
				}
				return true
			})
			seen := observe(t, w)
			start(tt.others)
			even := func() bool {
				total := 0
				for _, m := range members {
					if m.masterOf() > 1 {
						return false
					}
					total += m.masterOf()
				}
				return total == len(ring)
			}
			testkit.Eventually(t, 3*soon, "every master to be on its own server", even)
			time.Sleep(2 * after)
			if !even() {
				t.Error("it did not stay like that")
			}

			seen.stop()
			if len(seen.moves) != tt.handovers {
				t.Errorf("%d handovers, want %d", len(seen.moves), tt.handovers)
			}
			for i := 1; i < len(seen.moves); i++ {
				if gap := seen.moves[i].Sub(seen.moves[i-1]); gap < after {
					t.Errorf("only %v between two handovers, want %v", gap, after)
				}
			}
			for _, m := range members {
				for _, cs := range m {
					cs.stop()
				}
			}
			for _, shard := range ring {
				checkTerms(t, shard, members)
			}
		})
	}
}

// checkTerms looks at all terms of one shard: the next began only after the one
// before had finished, and soon after it had stopped to accept work.
func checkTerms(t *testing.T, shard shardroute.ShardID, members map[string]member) {
	t.Helper()
	var terms []endedTerm
	for name, m := range members {
		if m[shard] == nil {
			continue
		}
		terms = append(terms, m[shard].ended...)
		if m[shard].most > 1 {
			t.Errorf("%s had %d terms of shard %s at once", name, m[shard].most, shard)
		}
	}
	slices.SortFunc(terms, func(a, b endedTerm) int { return a.began.Compare(b.began) })
	for i := 1; i < len(terms); i++ {
		if before := terms[i-1]; terms[i].began.Before(before.ended) {
			t.Errorf("shard %s: a term began %v before the last one had ended", shard, before.ended.Sub(terms[i].began))
		} else if pause := terms[i].began.Sub(before.stopping); pause >= sessionTimeout {
			t.Errorf("shard %s accepted no work for %v, as long as after a crash", shard, pause)
		} else {
			t.Logf("shard %s accepted no work for %v; the old master needed %v of it to finish",
				shard, pause.Round(time.Millisecond), before.ended.Sub(before.stopping).Round(time.Millisecond))
		}
	}
}

func TestAServerThatIsNotReadyGetsNoShard(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	createRing(t, dial(t, addr), "s0", "s1")
	first := startMember(t, dial(t, addr), "chat-1", memberOptions{}, "s0", "s1")
	testkit.Eventually(t, soon, "one master for both", func() bool { return first.masterOf() == 2 })

	var works atomic.Bool
	var looked atomic.Int32
	second := startMember(t, dial(t, addr), "chat-2", memberOptions{after: time.Second, ready: func(context.Context) error {
		looked.Add(1)
		if !works.Load() {
			return errors.New("no database")
		}
		return nil
	}}, "s0", "s1")
	testkit.Eventually(t, soon, "the second server to look whether it is ready", func() bool { return looked.Load() >= 4 })
	if first.masterOf() != 2 {
		t.Fatal("a server without its database took a shard")
	}
	works.Store(true)
	testkit.Eventually(t, soon, "one shard on each server", func() bool { return first.masterOf() == 1 && second.masterOf() == 1 })
}

// rawConn is a client that does not follow the rules.
func rawConn(t *testing.T, addr string) *zk.Conn {
	t.Helper()
	raw, _, err := zk.Connect([]string{addr}, sessionTimeout, zk.WithLogInfo(false))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)
	return raw
}

func TestTheMasterGoesOnIfNobodyTakesTheShard(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	createRing(t, dial(t, addr), "s0")
	cs := startServer(t, dial(t, addr), "s0", "chat-1")
	testkit.Eventually(t, soon, "a master", cs.isMaster)
	before, _ := cs.grant()

	raw := rawConn(t, addr)
	request := fmt.Sprintf(`{"shard":"s0","to":"nobody","epoch":%d}`, before.Epoch)
	if _, err := raw.Create(handoverPath, []byte(request), zk.FlagEphemeral, zk.WorldACL(zk.PermAll)); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, soon, "the master to release the shard", func() bool {
		data, _, err := raw.Get(handoverPath)
		return err == nil && strings.Contains(string(data), `"released":true`)
	})
	if cs.isMaster() {
		t.Error("the shard was released before the term had ended")
	}
	testkit.Eventually(t, soon, "the master to go on", cs.isMaster)
	after, _ := cs.grant()
	if terms, most := cs.history(); after.Epoch <= before.Epoch || terms != 2 || most != 1 {
		t.Errorf("epoch %d -> %d, %d terms, %d at once", before.Epoch, after.Epoch, terms, most)
	}
	// The offer is gone, so that the other server cannot take the shard now.
	if exists, _, err := raw.Exists(handoverPath); exists || err != nil {
		t.Errorf("the offer is still there: %v, %v", exists, err)
	}
}

func TestOtherRequestsDoNotEndTheTerm(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	createRing(t, dial(t, addr), "s0")
	cs := startServer(t, dial(t, addr), "s0", "chat-1")
	testkit.Eventually(t, soon, "a master", cs.isMaster)
	grant, _ := cs.grant()

	raw := rawConn(t, addr)
	if _, err := raw.Create(handoverPath, nil, zk.FlagEphemeral, zk.WorldACL(zk.PermAll)); err != nil {
		t.Fatal(err)
	}
	set := func(request string) {
		t.Helper()
		if _, err := raw.Set(handoverPath, []byte(request), -1); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
	}
	for _, request := range []string{
		`not JSON`,
		`{"shard":"s0","to":"chat-2"}`, // only reserved
		fmt.Sprintf(`{"shard":"s0","to":"chat-2","epoch":%d}`, grant.Epoch-1),
		fmt.Sprintf(`{"shard":"s0","to":"chat-2","epoch":%d}`, grant.Epoch+1),
		fmt.Sprintf(`{"shard":"s1","to":"chat-2","epoch":%d}`, grant.Epoch),
		fmt.Sprintf(`{"shard":"s0","to":"chat-2","epoch":%d,"released":true}`, grant.Epoch),
	} {
		set(request)
		if terms, _ := cs.history(); terms != 1 || !cs.isMaster() {
			t.Fatalf("%s ended the term", request)
		}
	}
	set(fmt.Sprintf(`{"shard":"s0","to":"chat-2","epoch":%d}`, grant.Epoch)) // it still listens
	testkit.Eventually(t, soon, "the right request to end the term", func() bool {
		g, ok := cs.grant()
		return !ok || g.Epoch != grant.Epoch
	})
}

// slowMember is a master of s0 and s1 that needs long to finish a term. It
// returns when a second server has asked it for one of them.
func slowMember(t *testing.T, line, addr string) (first, second member, asked shardroute.ShardID, before shardroute.Grant, finish func()) {
	t.Helper()
	createRing(t, dial(t, addr), "s0", "s1")
	stopping, goOn := make(chan struct{}, 2), make(chan struct{})
	first = startMember(t, dial(t, line), "chat-1", memberOptions{finish: func() { stopping <- struct{}{}; <-goOn }}, "s0", "s1")
	var once atomic.Bool
	finish = func() {
		if once.CompareAndSwap(false, true) {
			close(goOn)
		}
	}
	t.Cleanup(finish)
	testkit.Eventually(t, soon, "one master for both", func() bool { return first.masterOf() == 2 })
	grants := map[shardroute.ShardID]shardroute.Grant{}
	for shard, cs := range first {
		grants[shard], _ = cs.grant()
	}
	second = startMember(t, dial(t, addr), "chat-2", memberOptions{after: time.Second}, "s0", "s1")
	select {
	case <-stopping:
	case <-time.After(soon):
		t.Fatal("the second server did not ask for a shard")
	}
	for shard, cs := range first {
		if !cs.isMaster() {
			asked = shard
		}
	}
	if first.masterOf() != 1 || second.masterOf() != 0 {
		t.Fatalf("the servers have %d and %d shards during the handover, want 1 and 0", first.masterOf(), second.masterOf())
	}
	return first, second, asked, grants[asked], finish
}

func TestTheAskingServerStopsDuringAHandover(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	first, second, shard, before, finish := slowMember(t, addr, addr)
	for _, cs := range second {
		cs.stop()
	}
	start := time.Now()
	finish()
	testkit.Eventually(t, soon, "the first server to be master again", first[shard].isMaster)
	if took := time.Since(start); took >= sessionTimeout {
		t.Errorf("the shard had no master for another %v", took)
	}
	if after, _ := first[shard].grant(); after.Epoch <= before.Epoch {
		t.Errorf("epoch %d -> %d, want a higher one", before.Epoch, after.Epoch)
	}
}

func TestTheMasterIsLostDuringAHandover(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	line := startProxy(t, addr)
	first, second, shard, before, finish := slowMember(t, line.addr, addr)
	line.setCut(true)
	// It does not wait until the lost server has finished.
	testkit.Eventually(t, soon, "the asking server to be master", second[shard].isMaster)
	after, _ := second[shard].grant()
	if after.Epoch <= before.Epoch {
		t.Errorf("epoch %d -> %d, want a higher one", before.Epoch, after.Epoch)
	}
	line.setCut(false)
	finish()
	time.Sleep(time.Second)
	if first[shard].isMaster() || !second[shard].isMaster() {
		t.Error("the lost server got its shard back when it had finished")
	}
}
