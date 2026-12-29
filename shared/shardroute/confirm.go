package shardroute

import (
	"context"
	"errors"
	"time"

	"github.com/go-zookeeper/zk"
)

// confirmPause is the time between two looks of one term, so that many calls
// share one.
const confirmPause = 20 * time.Millisecond

// ErrReplaced means that another server can be the master by now, or that the
// ring has changed.
var ErrReplaced = errors.New("shardroute: the term may be over")

// confirmation is one look at ZooKeeper, for all calls that came before it began.
type confirmation struct {
	done  chan struct{}
	epoch int64 // the number that is still good
	err   error
}

// Confirm returns nil if, at some moment after the call, no other server had
// become the master of this shard, and none worked with a newer ring. Current
// cannot tell that: it knows only what this server has noticed.
//
// So it proves an answer that was found without a write to the database, and a
// write that the database did not check, if it is called afterwards: the next
// master will read what was there by then. epoch is the number that the answer was
// found with. It says nothing about users who belong to another shard in the ring
// of this number: the caller must not have claimed them. Its cost is shared: there
// is one transaction in ZooKeeper for all calls that wait.
func (t *Term) Confirm(ctx context.Context, epoch int64) error {
	t.mu.Lock()
	c := t.next
	if c == nil {
		c = &confirmation{done: make(chan struct{})}
		if !t.confirming {
			if !t.session.begin() {
				t.mu.Unlock()
				return zk.ErrClosing
			}
			t.confirming = true
			go t.confirmAll()
		}
		t.next = c
	}
	t.mu.Unlock()
	select {
	case <-c.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if c.err == nil && c.epoch != epoch {
		return ErrReplaced
	}
	return c.err
}

// confirmAll serves the calls of Confirm until nobody waits. Session.Close waits
// for it.
func (t *Term) confirmAll() {
	defer t.session.calls.Done()
	for {
		t.mu.Lock()
		c := t.next
		t.next, t.confirming = nil, c != nil
		t.mu.Unlock()
		if c == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), t.session.timeout)
		c.epoch, c.err = t.stillMaster(ctx)
		cancel()
		close(c.done)
		time.Sleep(confirmPause)
	}
}

// stillMaster returns the number of this term if nobody has replaced it. Every
// server that becomes master, or that goes on with a newer ring, first takes a
// number. So while the counter stays the same, nobody did. The check is a
// transaction, because a plain read can come from a server that is behind.
func (t *Term) stillMaster(ctx context.Context) (epoch int64, err error) {
	for range 3 {
		held := t.grant.Load()
		if held == nil {
			return 0, ErrReplaced
		}
		if t.checked == held {
			err := transact(ctx, t.session, &zk.CheckVersionRequest{Path: epochPath, Version: t.counter})
			if err == nil {
				return held.Epoch, nil
			}
			if !errors.Is(err, errConflict) {
				return 0, err
			}
		}
		// Somebody has taken a number, for any shard. The counter is read first:
		// what is read later is not older, so it shows everybody who is in this
		// count.
		counter, err := readNode(ctx, t.session, epochPath)
		if err != nil {
			return 0, err
		}
		master, err := readNode(ctx, t.session, masterPath(t.shard))
		if err != nil {
			return 0, err
		}
		ring, err := readNode(ctx, t.session, ringPath)
		if err != nil {
			return 0, err
		}
		now, err := decodeMaster(t.shard, master.data)
		if !master.exists || master.owner != t.id || err != nil || now.Epoch != held.Epoch || ring.version != held.Ring.Version {
			return 0, ErrReplaced
		}
		t.checked, t.counter = held, counter.version
	}
	return 0, errConflict
}
