package shardroute

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/go-zookeeper/zk"
)

// The node /chat/handover moves a shard from its master to a server that asks
// for it:
//
//  1. The asking server makes the node. There is only one, so there is only one
//     handover at a time in the whole cluster.
//  2. If no master has changed meanwhile, it adds the number of the term that
//     shall end.
//  3. That master stops accepting work, finishes its writes, and adds
//     "released".
//  4. In one transaction, the asking server takes the next number, replaces the
//     master node and deletes /chat/handover.
//
// The old master node stays until step 4. So no other candidate steps in, and
// nobody sees a shard without a master. If step 4 does not come, the old master
// deletes /chat/handover. After every failure the usual election goes on, and
// the database refuses old numbers as always.
const handoverPath = "/chat/handover"

const (
	finishWait = 30 * time.Second // for the master to finish its writes
	takeWait   = 2 * time.Second  // for the asking server to take the shard
	takeAgain  = 20 * time.Millisecond
)

// handover is the content of /chat/handover.
type handover struct {
	Shard    ShardID `json:"shard"`
	To       string  `json:"to"`                 // the instance that asks
	Epoch    int64   `json:"epoch,omitempty"`    // the term that shall end; 0 before step 2
	Released bool    `json:"released,omitempty"` // that term has ended
}

// readHandover returns the zero value if there is no node that can be read:
// nobody is asked then.
func readHandover(n node) (h handover) {
	if !n.exists || json.Unmarshal(n.data, &h) != nil {
		return handover{}
	}
	return h
}

func (h handover) write(ctx context.Context, s *Session, version int32) error {
	data, err := json.Marshal(h)
	if err != nil {
		return err
	}
	return transact(ctx, s, &zk.SetDataRequest{Path: handoverPath, Data: data, Version: version})
}

// ask tries to take the shard over from the master that the table names. If it
// returns no term and no error, the usual election goes on.
func (c *Candidate) ask(ctx context.Context, table *Table) (*Term, error) {
	st, id, err := c.session.waitLive(ctx)
	if err != nil {
		return nil, err
	}
	own, _, err := c.find(ctx, id)
	if err != nil {
		return nil, err
	}
	if own == "" {
		return nil, errConflict
	}
	if err := c.balance.isReady(ctx); err != nil {
		c.balance.tried = time.Now()
		c.log.Warn("this server has fewer shards but is not ready for another", "err", err)
		return nil, nil
	}
	if reserved, err := c.reserve(ctx); err != nil || !reserved {
		return nil, err // another handover is going on: look again soon
	}
	c.balance.tried = time.Now()
	// The table can be older than the end of the last handover.
	if same, err := c.unchanged(ctx, table); err != nil || !same {
		return nil, err
	}

	master := table.masters[c.shard]
	c.log.Info("asking for the shard, because its master has more", "master", master.Addr, "epoch", master.Epoch)
	c.balance.failures++
	term, err := c.handOver(ctx, st, id, own, handover{Shard: c.shard, To: c.self.Instance, Epoch: master.Epoch})
	if err != nil {
		if ctx.Err() == nil {
			c.log.Warn("did not get the shard", "err", err)
		}
		return nil, nil
	}
	c.balance.failures, c.balance.reserved = 0, false
	return term, nil
}

// reserve makes /chat/handover. It is false if there is one.
func (c *Candidate) reserve(ctx context.Context) (bool, error) {
	data, err := json.Marshal(handover{Shard: c.shard, To: c.self.Instance})
	if err != nil {
		return false, err
	}
	_, err = call(ctx, c.session, func(conn *zk.Conn) (string, error) {
		return conn.Create(handoverPath, data, zk.FlagEphemeral, zk.WorldACL(zk.PermAll))
	})
	if errors.Is(err, zk.ErrNodeExists) {
		return false, nil
	}
	c.balance.reserved = true // perhaps also after an error
	if err != nil {
		return false, fmt.Errorf("create %s: %w", handoverPath, err)
	}
	return true, nil
}

// unreserve deletes /chat/handover if this candidate made it.
func (c *Candidate) unreserve(ctx context.Context, id int64) error {
	if !c.balance.reserved {
		return nil
	}
	n, err := readNode(ctx, c.session, handoverPath)
	if err != nil {
		return err
	}
	// The other candidates of this server have the same session.
	if n.owner == id && readHandover(n).Shard == c.shard {
		if err := transact(ctx, c.session, &zk.DeleteRequest{Path: handoverPath, Version: n.version}); err != nil {
			return err
		}
	}
	c.balance.reserved = false
	return nil
}

// unchanged reads all masters and compares them with a table.
func (c *Candidate) unchanged(ctx context.Context, t *Table) (bool, error) {
	for _, shard := range t.ring.shards {
		n, err := readNode(ctx, c.session, masterPath(shard))
		if err != nil {
			return false, err
		}
		var now Master
		if n.exists {
			if now, err = decodeMaster(shard, n.data); err != nil {
				return false, err
			}
		}
		if now != t.masters[shard] {
			return false, nil
		}
	}
	return true, nil
}

// handOver asks the master to stop, waits until it has finished, and takes the
// shard.
func (c *Candidate) handOver(ctx context.Context, st status, id int64, own string, h handover) (*Term, error) {
	if err := h.write(ctx, c.session, 0); err != nil {
		return nil, err
	}
	released, err := c.waitForRelease(ctx, id, h.Epoch)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, takeWait)
	defer cancel()
	for {
		// The counter comes first. If anybody becomes master after that, the claim
		// fails. The version of the master node alone does not show that, because
		// each new node starts with the same version.
		now := seen{own: own, handover: released}
		if now.counter, err = readNode(ctx, c.session, epochPath); err != nil {
			return nil, err
		}
		if now.master, err = readNode(ctx, c.session, masterPath(c.shard)); err != nil {
			return nil, err
		}
		if !c.isTerm(now.master, h.Epoch) {
			return nil, errMasterChanged
		}
		if now.ring, err = ReadRing(ctx, c.session); err != nil {
			return nil, err
		}
		epoch, err := c.claim(ctx, now)
		if err == nil {
			return newTerm(c.session, st, id, own, c.shard, Grant{Epoch: epoch, Ring: now.ring}), nil
		}
		// A conflict can also mean that another shard took a number just now.
		if !errors.Is(err, errConflict) {
			return nil, err
		}
		if !pause(ctx, takeAgain) {
			return nil, ctx.Err()
		}
	}
}

var errMasterChanged = errors.New("the master has changed")

// isTerm says whether a master node is that of the term epoch.
func (c *Candidate) isTerm(n node, epoch int64) bool {
	m, err := decodeMaster(c.shard, n.data)
	return n.exists && err == nil && m.Epoch == epoch
}

// waitForRelease returns /chat/handover when the master of the term epoch has
// finished.
func (c *Candidate) waitForRelease(ctx context.Context, id, epoch int64) (node, error) {
	ctx, cancel := context.WithTimeout(ctx, finishWait)
	defer cancel()
	for {
		// If the master is gone, this server may be the first in line.
		master, err := watchNode(ctx, c.session, masterPath(c.shard))
		if err != nil {
			return node{}, err
		}
		if !c.isTerm(master, epoch) {
			return node{}, errMasterChanged
		}
		n, err := watchNode(ctx, c.session, handoverPath)
		if err != nil {
			return node{}, err
		}
		h := readHandover(n)
		if n.owner != id || h.Shard != c.shard {
			return node{}, errConflict
		}
		if h.Released {
			return n, nil
		}
		select {
		case <-n.changed:
		case <-master.changed:
		case <-ctx.Done():
			return node{}, fmt.Errorf("the master did not finish: %w", ctx.Err())
		}
	}
}

// asked returns /chat/handover if another server asks for this term.
func (c *Candidate) asked(ctx context.Context, term *Term, w *watches) (request node, err error) {
	if w.handover != nil {
		return node{}, nil // not changed since the last look
	}
	n, err := watchNode(ctx, c.session, handoverPath)
	if err != nil {
		return node{}, err
	}
	w.handover = n.changed
	h := readHandover(n)
	if h.Shard != c.shard || h.Epoch != term.grant.Load().Epoch || h.Released {
		return node{}, nil
	}
	return n, nil
}

// release tells the server that asked that this one has finished. It returns nil
// when that server has taken the shard. After an error, the usual election goes
// on, and this server may become master again.
func (c *Candidate) release(ctx context.Context, request node) error {
	err := c.offer(ctx, request)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeWait)
	defer cancel()
	if err != nil {
		// Take the offer back. Otherwise the other server could still replace the
		// master node, just when this server is about to remove it.
		offered := request.version + 1
		back := transact(ctx, c.session, &zk.DeleteRequest{Path: handoverPath, Version: offered})
		if back != nil && !errors.Is(back, errConflict) {
			return errors.Join(err, back)
		}
	}
	n, readErr := readNode(ctx, c.session, masterPath(c.shard))
	if readErr != nil {
		return errors.Join(err, readErr)
	}
	var master masterData
	if n.exists && json.Unmarshal(n.data, &master) == nil && master.Instance == readHandover(request).To {
		return nil
	}
	if err == nil {
		err = errors.New("it gave up")
	}
	return err
}

// offer releases the shard to the server that asked, and waits until that has
// deleted the node.
func (c *Candidate) offer(ctx context.Context, request node) error {
	ctx, cancel := context.WithTimeout(ctx, takeWait)
	defer cancel()
	h := readHandover(request)
	h.Released = true
	if err := h.write(ctx, c.session, request.version); err != nil {
		return err
	}
	for {
		n, err := watchNode(ctx, c.session, handoverPath)
		if err != nil || readHandover(n) != h {
			return err
		}
		select {
		case <-n.changed:
		case <-ctx.Done():
			return fmt.Errorf("no answer: %w", ctx.Err())
		}
	}
}
