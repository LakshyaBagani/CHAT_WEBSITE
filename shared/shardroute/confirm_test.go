//go:build integration

package shardroute

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// transactions asks a ZooKeeper server for the number of its last transaction.
func transactions(t *testing.T, addr string) int64 {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := fmt.Fprint(conn, "srvr"); err != nil {
		t.Fatal(err)
	}
	for lines := bufio.NewScanner(conn); lines.Scan(); {
		if text, ok := strings.CutPrefix(lines.Text(), "Zxid: 0x"); ok {
			n, err := strconv.ParseInt(text, 16, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
	}
	t.Fatal("no number")
	return 0
}

// An old master has not noticed that it was replaced: nothing runs here that
// follows ZooKeeper for it. Confirm must find out all the same.
func TestConfirm(t *testing.T) {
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
	win := func(s *Session, shard ShardID, name string) (*Candidate, *Term) {
		t.Helper()
		c := NewCandidate(s, shard, Server{Addr: name, Instance: name}, log)
		st, id, err := s.waitLive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		term, _, err := c.try(ctx, st, id)
		if err != nil || term == nil {
			t.Fatalf("%s did not become the master of %s: %v", name, shard, err)
		}
		return c, term
	}
	confirm := func(what string, term *Term, epoch int64, want error) {
		t.Helper()
		if err := term.Confirm(ctx, epoch); !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", what, err, want)
		}
	}

	_, first := win(old, "s0", "old")
	epoch := first.grant.Load().Epoch
	confirm("the master", first, epoch, nil)
	confirm("an answer from an earlier number", first, epoch-1, ErrReplaced)

	// 1. Its cost: one transaction for each look, and not for each call.
	before := transactions(t, addr)
	confirm("again", first, epoch, nil)
	if n := transactions(t, addr) - before; n != 1 {
		t.Errorf("one look took %d transactions: it did not ask a majority", n)
	}
	before = transactions(t, addr)
	start := time.Now()
	var wg sync.WaitGroup
	for range 5000 {
		wg.Go(func() {
			if err := first.Confirm(ctx, epoch); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	n := transactions(t, addr) - before
	t.Logf("5000 calls at once: %d transactions, %v", n, time.Since(start))
	if n > 20 {
		t.Errorf("%d transactions", n)
	}

	// 2. The other shards take numbers. That changes nothing for this one.
	// The ring gets a second shard, and at first nobody has noticed.
	ring, err := ReadRing(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplaceShards(ctx, next, ring, []ShardID{"s0", "s1"}); err != nil {
		t.Fatal(err)
	}
	confirm("the ring is newer, but nobody works with it", first, epoch, nil)
	// Now the master of s1 begins, and has some of the users of s0. The number of
	// s0 is what it was, and the old master is still the only one of its shard.
	_, moved := win(next, "s1", "next")
	confirm("a new shard has taken users", first, epoch, ErrReplaced)
	confirm("the new shard", moved, moved.grant.Load().Epoch, nil)

	// The old master notices the ring, and goes on with another number.
	c := NewCandidate(old, "s0", Server{Addr: "old", Instance: "old"}, log)
	st, _ := old.look()
	if err := c.confirm(ctx, first, st, &watches{}); err != nil {
		t.Fatal(err)
	}
	confirm("an answer from before", first, epoch, ErrReplaced)
	epoch = first.grant.Load().Epoch
	confirm("with the new number", first, epoch, nil)
	confirm("another shard has taken a number", moved, moved.grant.Load().Epoch, nil)

	// 3. The session of the old master ends, as ZooKeeper sees it, and another
	// server becomes the master of s0.
	for _, path := range []string{first.own, masterPath("s0")} {
		n, err := readNode(ctx, next, path)
		if err != nil {
			t.Fatal(err)
		}
		if err := transact(ctx, next, &zk.DeleteRequest{Path: path, Version: n.version}); err != nil {
			t.Fatal(err)
		}
	}
	confirm("the node is gone, but there is no other master", first, epoch, nil)
	_, second := win(next, "s0", "next")
	confirm("there is another master", first, epoch, ErrReplaced)
	confirm("the other master", second, second.grant.Load().Epoch, nil)

	// 4. No answer is no proof.
	short, cancel := context.WithCancel(ctx)
	cancel()
	confirm("nobody waits", second, second.grant.Load().Epoch, nil)
	if err := second.Confirm(short, second.grant.Load().Epoch); err == nil {
		t.Error("an answer without a look")
	}
	next.Close()
	if err := second.Confirm(ctx, second.grant.Load().Epoch); err == nil {
		t.Error("an answer although the session is closed")
	}
}
