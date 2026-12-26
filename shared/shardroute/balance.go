package shardroute

import (
	"context"
	"time"

	"github.com/go-zookeeper/zk"
)

const (
	lookEvery    = time.Second     // how often a candidate looks whether to ask
	rankWait     = time.Second     // a handover that helps less starts this much later
	readyWait    = 2 * time.Second // for the check before asking
	maxDoublings = 5               // of the time until the next attempt, after failures
)

// Balance lets the candidate ask for the shard while its master has more shards
// than this server. Otherwise one server could stay the master of every shard
// after crashes. w shows the masters. The candidate asks when none of them has
// changed for the time after, and ready returns nil: a server that cannot work
// must not take a shard away from one that can. If after is 0, it never asks.
//
// Call it before Run. A master gives its shard away when it is asked, also
// without Balance.
func (c *Candidate) Balance(w *Watcher, after time.Duration, ready func(context.Context) error) {
	c.balance = balance{table: w.Table, after: after, ready: ready}
}

// balance decides when a candidate asks for its shard. Only Run uses it.
type balance struct {
	table func() *Table
	after time.Duration // 0: never ask
	ready func(context.Context) error

	tried    time.Time // when it asked the last time
	failures int       // since it worked the last time
	reserved bool      // /chat/handover may still be this candidate's
}

// wait returns when it is time to ask for the shard, with the table that says
// so. It returns nil when changed fires or ctx ends.
func (b *balance) wait(ctx context.Context, shard ShardID, addr string, changed <-chan zk.Event) *Table {
	var look <-chan time.Time
	if b.after > 0 {
		ticker := time.NewTicker(lookEvery)
		defer ticker.Stop()
		look = ticker.C
	}
	for {
		select {
		case <-changed:
			return nil
		case <-ctx.Done():
			return nil
		case <-look:
			if t := b.table(); b.due(t, shard, addr) {
				return t
			}
		}
	}
}

func (b *balance) due(t *Table, shard ShardID, addr string) bool {
	rank, helps := t.rank(shard, addr)
	if !helps {
		return false
	}
	since := t.since
	if b.tried.After(since) {
		since = b.tried
	}
	return time.Since(since) >= b.after<<min(b.failures, maxDoublings)+time.Duration(rank)*rankWait
}

func (b *balance) isReady(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, readyWait)
	defer cancel()
	return b.ready(ctx)
}

// rank says how much it would help if the server at addr became the master of a
// shard. 0 is best: from a server with the most shards to one that has none. It
// is false if it would not help, because the server would not have fewer shards
// then than the master has now. So every handover makes the shares more even,
// and shards cannot move back and forth.
func (t *Table) rank(shard ShardID, addr string) (rank int, helps bool) {
	master, ok := t.masters[shard]
	if !ok {
		return 0, false
	}
	shards := map[string]int{} // by the address of the server
	most := 0
	for _, m := range t.masters {
		shards[m.Addr]++
		most = max(most, shards[m.Addr])
	}
	mine, theirs := shards[addr], shards[master.Addr]
	return most - theirs + mine, mine+1 < theirs
}
