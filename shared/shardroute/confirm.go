package shardroute

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"
)

const (
	// confirmPause is the time between two looks of one session, so that many
	// calls share one.
	confirmPause = 5 * time.Millisecond
	// confirmLimit is how long one look may take. Then the next calls get a new one.
	confirmLimit = 2 * time.Second
)

// ErrReplaced means that another server can be the master by now, or that the
// ring has changed.
var ErrReplaced = errors.New("shardroute: the term may be over")

// Confirm returns nil if, at some moment after the call, no other server had
// become the master of this shard, and none worked with a newer ring. Current
// cannot tell that: it knows only what this server has noticed.
//
// So it proves an answer that was found without a write to the database, and a
// write that the database did not check, if it is called afterwards: the next
// master will read what was there by then. epoch is the number that the answer was
// found with. It says nothing about users who belong to another shard in the ring
// of this number: the caller must not have claimed them. Its cost is shared: there
// is one transaction in ZooKeeper for all calls that wait, of all terms of the
// session.
//
// With ErrReplaced the state of the caller can be old. Any other error means only
// that ZooKeeper gave no answer in time.
func (t *Term) Confirm(ctx context.Context, epoch int64) error {
	if held := t.grant.Load(); held == nil || held.Epoch != epoch {
		return ErrReplaced
	}
	if !t.session.begin() {
		return zk.ErrClosing
	}
	defer t.session.calls.Done()
	l := t.session.confirms.join(t)
	select {
	case <-l.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if l.err != nil {
		return fmt.Errorf("shardroute: confirm the term: %w", l.err)
	}
	if held := l.terms[t]; held == nil || held.Epoch != epoch {
		return ErrReplaced
	}
	return nil
}

// look is one look at ZooKeeper, for all calls that came before it began.
type look struct {
	done  chan struct{}
	terms map[*Term]*heldGrant // the grants that are still good; nil: replaced
	err   error                // there was no answer
}

// confirmer looks at ZooKeeper for all terms of a session.
type confirmer struct {
	session *Session
	source  confirmSource

	mu      sync.Mutex
	next    *look // for the calls that wait; guarded by mu
	running bool  // run is active; guarded by mu

	// Only run uses these: the grants that were good at this version of the
	// counter.
	checked map[*Term]*heldGrant
	counter int32
}

// confirmSource is what a confirmer needs from ZooKeeper.
type confirmSource interface {
	read(ctx context.Context, path string) (node, error)
	// checkCounter fails with errConflict if the counter has another version.
	checkCounter(ctx context.Context, version int32) error
}

type zooKeeper struct{ session *Session }

func (z zooKeeper) read(ctx context.Context, path string) (node, error) {
	return readNode(ctx, z.session, path)
}

// checkCounter is a transaction, because a plain read can come from a server that
// is behind.
func (z zooKeeper) checkCounter(ctx context.Context, version int32) error {
	return transact(ctx, z.session, &zk.CheckVersionRequest{Path: epochPath, Version: version})
}

// join returns the next look, which has not begun. The caller has called begin.
func (c *confirmer) join(t *Term) *look {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.next == nil {
		c.next = &look{done: make(chan struct{}), terms: map[*Term]*heldGrant{}}
	}
	c.next.terms[t] = nil
	if !c.running {
		c.running = true
		c.session.calls.Go(c.run)
	}
	return c.next
}

// run serves the calls until nobody waits. Session.Close waits for it.
func (c *confirmer) run() {
	for {
		c.mu.Lock()
		l := c.next
		c.next, c.running = nil, l != nil
		c.mu.Unlock()
		if l == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), confirmLimit)
		l.err = c.ask(ctx, l.terms)
		cancel()
		close(l.done)
		time.Sleep(confirmPause)
	}
}

// ask fills in the grants of the terms that nobody has replaced. Every server that
// becomes master, or that goes on with a newer ring, first takes a number. So
// while the counter stays the same, nobody did.
func (c *confirmer) ask(ctx context.Context, terms map[*Term]*heldGrant) error {
	for {
		var unknown []*Term
		good := 0
		for t := range terms {
			held := t.grant.Load()
			terms[t] = held
			if held == nil {
				continue
			}
			good++
			if c.checked[t] != held {
				unknown = append(unknown, t)
			}
		}
		if len(unknown) > 0 {
			replaced, err := c.learn(ctx, unknown, terms)
			if err != nil {
				return err
			}
			good -= replaced
		}
		if good == 0 {
			return nil
		}
		err := c.source.checkCounter(ctx, c.counter)
		if err == nil {
			return nil
		}
		if !errors.Is(err, errConflict) {
			return err
		}
		// Somebody has taken a number, for any shard.
		c.checked = nil
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// learn reads who the masters of these terms are. It notes the grants that are
// good, and sets the others to nil in held.
func (c *confirmer) learn(ctx context.Context, terms []*Term, held map[*Term]*heldGrant) (replaced int, err error) {
	// The counter is read first: what is read later is not older, so it shows
	// everybody who is in this count.
	counter, err := c.source.read(ctx, epochPath)
	if err != nil {
		return 0, err
	}
	if c.checked == nil || counter.version != c.counter {
		c.checked, c.counter = map[*Term]*heldGrant{}, counter.version
	}
	var (
		ring    node
		ringErr error
		masters = make([]node, len(terms))
		errs    = make([]error, len(terms))
		reads   sync.WaitGroup
	)
	// At the same time: a server can have many shards, and the counter must not
	// move until all are read.
	reads.Go(func() { ring, ringErr = c.source.read(ctx, ringPath) })
	for i, t := range terms {
		reads.Go(func() { masters[i], errs[i] = c.source.read(ctx, masterPath(t.shard)) })
	}
	reads.Wait()
	if err := errors.Join(append(errs, ringErr)...); err != nil {
		return 0, err
	}
	// In a new session "not older" does not hold. The master nodes of the old
	// one are gone then, or will be.
	now, _ := c.session.look()
	for i, t := range terms {
		master, err := decodeMaster(t.shard, masters[i].data)
		if now.expiries != t.expiries || !masters[i].exists || masters[i].owner != t.id || err != nil ||
			master.Epoch != held[t].Epoch || ring.version != held[t].Ring.Version {
			held[t] = nil
			replaced++
			continue
		}
		c.checked[t] = held[t]
	}
	return replaced, nil
}
