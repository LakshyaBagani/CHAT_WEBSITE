package shardroute

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-zookeeper/zk"
)

const startSpread = time.Second

// Server is how a Chat server presents itself.
type Server struct {
	Addr     string // where other servers reach it
	Instance string // its name, different for each server
}

// Grant is the permission to be master.
type Grant struct {
	Epoch int64 // goes into every write to the database
	Ring  *Ring // the ring the epoch was given under
}

// Term is the time in which this server is master of one shard.
type Term struct {
	session  *Session
	expiries int64 // the session it belongs to, as status.expiries
	id       int64 // the same session's id
	own      string
	shard    ShardID

	grant   atomic.Pointer[heldGrant] // nil once the term is lost
	changes chan struct{}

	mu         sync.Mutex
	next       *confirmation // for the calls of Confirm that wait; guarded by mu
	confirming bool          // confirmAll runs; guarded by mu
	// Only confirmAll uses these: the grant that was good at this version of the
	// counter.
	checked *heldGrant
	counter int32
}

type heldGrant struct {
	Grant
	drops int64 // valid only while status.drops is the same
}

// Current returns the grant to use for the next piece of work. It is false
// while the connection to ZooKeeper is interrupted: accept nothing then. It
// can become true again with the same number.
//
// A paused server cannot notice in time that it was replaced. Only the epoch in
// each write protects the data.
func (t *Term) Current() (Grant, bool) {
	held := t.grant.Load()
	if held == nil {
		return Grant{}, false
	}
	st, _ := t.session.look()
	return held.Grant, st.live && st.drops == held.drops
}

// Changes gets a value when Current may answer something new: another ring and
// number, or work is allowed again after an interruption.
func (t *Term) Changes() <-chan struct{} { return t.changes }

func newTerm(s *Session, st status, id int64, own string, shard ShardID, g Grant) *Term {
	t := &Term{session: s, expiries: st.expiries, id: id, own: own, shard: shard, changes: make(chan struct{}, 1)}
	t.grant.Store(&heldGrant{g, st.drops})
	return t
}

func (t *Term) hold(g Grant, drops int64) {
	t.grant.Store(&heldGrant{g, drops})
	select {
	case t.changes <- struct{}{}:
	default:
	}
}

// Candidate tries to become master of one shard, again and again.
type Candidate struct {
	session *Session
	shard   ShardID
	self    Server
	log     *slog.Logger
	balance balance
}

// NewCandidate makes a candidate. Run starts it.
func NewCandidate(s *Session, shard ShardID, self Server, log *slog.Logger) *Candidate {
	return &Candidate{session: s, shard: shard, self: self, log: log.With("shard", shard)}
}

// Run is a candidate until ctx ends. Each time this server becomes master, Run
// calls lead. The context of lead ends when the term is lost or ctx ends. Run
// waits for lead to return before it tries again, so two terms never overlap.
//
// When ctx ends, lead can still finish its writes: the nodes in ZooKeeper are
// removed only after it has returned. If lead returns earlier by itself, Run
// gives the shard up and returns lead's error. The caller must then close the
// Session: if ZooKeeper cannot be reached at that moment, only the end of the
// session frees the shard.
func (c *Candidate) Run(ctx context.Context, lead func(context.Context, *Term) error) error {
	if c.self.Addr == "" || c.self.Instance == "" {
		return errors.New("shardroute: a candidate needs an address and an instance name")
	}
	defer c.leave(ctx)
	// Servers that start together wait differently, so that one of them does
	// not become master of every shard.
	if !pause(ctx, time.Duration(spread(c.self.Instance+"/"+string(c.shard))*float64(startSpread))) {
		return nil
	}
	for {
		term, err := c.win(ctx)
		if err != nil {
			return nil // ctx has ended
		}
		held := term.grant.Load()
		c.log.Info("became master", "epoch", held.Epoch, "ring_version", held.Ring.Version)
		if ended, err := c.serve(ctx, term, lead); ended {
			return err
		}
	}
}

// win returns when this server has become master. Its only error is ctx's.
func (c *Candidate) win(ctx context.Context) (*Term, error) {
	for {
		st, id, err := c.session.waitLive(ctx)
		if err != nil {
			return nil, err
		}
		term, changed, err := c.try(ctx, st, id)
		if err == nil && term == nil {
			// changed also fires when the session expires.
			if table := c.balance.wait(ctx, c.shard, c.self.Addr, changed); table != nil {
				term, err = c.ask(ctx, table)
			}
		}
		switch {
		case ctx.Err() != nil:
			// The term, if there is one, ends with leave.
			return nil, ctx.Err()
		case err != nil:
			if !errors.Is(err, errConflict) {
				c.log.Warn("election failed, trying again", "err", err)
			}
			if !pause(ctx, retryWait) {
				return nil, ctx.Err()
			}
		case term != nil:
			return term, nil
		}
	}
}

// try makes one attempt. Without a term and an error, it returns the event to
// wait for.
func (c *Candidate) try(ctx context.Context, st status, id int64) (*Term, <-chan zk.Event, error) {
	if err := c.unreserve(ctx, id); err != nil {
		return nil, nil, err
	}
	own, before, err := c.position(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	if before != "" {
		// A master whose candidate node is gone starts again at the end of the
		// line. The first in line waits until the master node is gone too.
		if err := c.remove(ctx, masterPath(c.shard), id); err != nil {
			return nil, nil, err
		}
		// Each candidate watches only the one before it, so that the end of a
		// master wakes one server and not all.
		n, err := watchNode(ctx, c.session, before)
		if err != nil {
			return nil, nil, err
		}
		if !n.exists {
			return nil, nil, errConflict
		}
		return nil, n.changed, nil
	}

	master, err := watchNode(ctx, c.session, masterPath(c.shard))
	if err != nil {
		return nil, nil, err
	}
	if master.exists && master.owner != id {
		return nil, master.changed, nil
	}
	ringNode, err := watchNode(ctx, c.session, ringPath)
	if err != nil {
		return nil, nil, err
	}
	if !ringNode.exists {
		c.log.Warn("the shard ring does not exist yet", "path", ringPath)
		return nil, ringNode.changed, nil
	}
	ring, err := decodeRing(ringNode.version, ringNode.data)
	if err != nil {
		c.log.Error("the shard ring is not valid", "err", err)
		return nil, ringNode.changed, nil
	}
	counter, err := readNode(ctx, c.session, epochPath)
	if err != nil {
		return nil, nil, err
	}
	epoch, err := c.claim(ctx, seen{counter: counter, ring: ring, own: own, master: master})
	if err != nil {
		return nil, nil, err
	}
	return newTerm(c.session, st, id, own, c.shard, Grant{Epoch: epoch, Ring: ring}), nil, nil
}

// position finds this server's candidate node, or makes it. before is the
// candidate in front, or empty if this server is first.
func (c *Candidate) position(ctx context.Context, id int64) (own, before string, err error) {
	if err := c.prepare(ctx); err != nil {
		return "", "", err
	}
	own, before, err = c.find(ctx, id)
	if err != nil || own != "" {
		return own, before, err
	}
	data, err := json.Marshal(masterData{Addr: c.self.Addr, Instance: c.self.Instance})
	if err != nil {
		return "", "", err
	}
	if _, err := call(ctx, c.session, func(conn *zk.Conn) (string, error) {
		return conn.Create(candidatesPath(c.shard)+"/n_", data, zk.FlagEphemeral|zk.FlagSequence, zk.WorldACL(zk.PermAll))
	}); err != nil {
		return "", "", fmt.Errorf("create candidate: %w", err)
	}
	own, before, err = c.find(ctx, id)
	if err == nil && own == "" {
		err = errConflict
	}
	return own, before, err
}

// find looks for this session's candidate node. It goes by the owner and not by
// a remembered name, because the answer to a create can get lost. If there are
// two for that reason, the first one counts.
func (c *Candidate) find(ctx context.Context, id int64) (own, before string, err error) {
	names, err := c.candidates(ctx)
	if err != nil {
		return "", "", err
	}
	for _, name := range names {
		path := candidatesPath(c.shard) + "/" + name
		n, err := readNode(ctx, c.session, path)
		if err != nil {
			return "", "", err
		}
		if !n.exists {
			continue
		}
		if n.owner == id {
			return path, before, nil
		}
		before = path
	}
	return "", "", nil
}

// candidates returns the names of the nodes, the oldest first.
func (c *Candidate) candidates(ctx context.Context) ([]string, error) {
	names, err := call(ctx, c.session, func(conn *zk.Conn) ([]string, error) {
		names, _, err := conn.Children(candidatesPath(c.shard))
		return names, err
	})
	if err != nil && !errors.Is(err, zk.ErrNoNode) {
		return nil, fmt.Errorf("list candidates: %w", err)
	}
	slices.Sort(names) // ZooKeeper adds a number with leading zeros
	return names, nil
}

// prepare makes the permanent nodes.
func (c *Candidate) prepare(ctx context.Context) error {
	shard := shardsPath + "/" + string(c.shard)
	for _, path := range []string{"/chat", shardsPath, shard, candidatesPath(c.shard)} {
		if err := createNode(ctx, c.session, path, nil); err != nil {
			return err
		}
	}
	return createNode(ctx, c.session, epochPath, []byte("0"))
}

// seen is what a claim is based on, as it was read.
type seen struct {
	counter  node
	ring     *Ring
	own      string // the candidate node
	master   node   // missing, or this server's, or released to it
	handover node   // only if the master was released
}

// claim takes the next number and writes the master node, in one transaction.
// It fails with errConflict if anything that was seen has changed.
func (c *Candidate) claim(ctx context.Context, s seen) (int64, error) {
	if !s.counter.exists {
		return 0, errConflict // prepare makes it at the next try
	}
	last, err := strconv.ParseInt(string(s.counter.data), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("content of %s: %w", epochPath, err)
	}
	epoch := last + 1
	data, err := json.Marshal(masterData{Addr: c.self.Addr, Instance: c.self.Instance, Epoch: epoch})
	if err != nil {
		return 0, err
	}
	const anyVersion = -1 // the node only has to exist
	ops := []any{
		&zk.CheckVersionRequest{Path: ringPath, Version: s.ring.Version},
		&zk.CheckVersionRequest{Path: s.own, Version: anyVersion},
		&zk.SetDataRequest{Path: epochPath, Data: []byte(strconv.FormatInt(epoch, 10)), Version: s.counter.version},
	}
	path := masterPath(c.shard)
	create := &zk.CreateRequest{Path: path, Data: data, Acl: zk.WorldACL(zk.PermAll), Flags: zk.FlagEphemeral}
	switch {
	case s.handover.exists:
		// The node belongs to the session of the old master. So make a new one.
		ops = append(ops, &zk.DeleteRequest{Path: path, Version: s.master.version}, create,
			&zk.DeleteRequest{Path: handoverPath, Version: s.handover.version})
	case s.master.exists:
		ops = append(ops, &zk.SetDataRequest{Path: path, Data: data, Version: s.master.version})
	default:
		ops = append(ops, create)
	}
	if err := transact(ctx, c.session, ops...); err != nil {
		return 0, fmt.Errorf("claim shard: %w", err)
	}
	return epoch, nil
}

// serve runs lead until the term is lost, another server asks for the shard, or
// ctx ends. ended is true if this candidate must stop: ctx has ended, or lead
// returned by itself with err.
func (c *Candidate) serve(ctx context.Context, term *Term, lead func(context.Context, *Term) error) (ended bool, err error) {
	leadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		err = lead(leadCtx, term)
	}()

	lost, request := c.guard(ctx, term, done)
	start, held := time.Now(), term.grant.Load()
	if lost || request.exists {
		term.grant.Store(nil)
	}
	cancel()
	<-done
	switch {
	case ctx.Err() != nil:
		if errors.Is(err, context.Canceled) {
			err = nil // a normal stop
		}
		return true, err
	case lost:
		c.log.Warn("no longer master", "epoch", held.Epoch)
		return false, nil
	case request.exists:
		log := c.log.With("epoch", held.Epoch, "to", readHandover(request).To)
		if err := c.release(ctx, request); err == nil {
			log.Info("handed the shard over", "duration_ms", time.Since(start).Milliseconds())
		} else if ctx.Err() == nil {
			log.Warn("the server that asked for the shard did not take it", "err", err)
		}
		return false, nil
	}
	return true, err
}

var errLost = errors.New("the master node belongs to another session")

// guard watches over a term. It returns when the term is lost, when another
// server asks for the shard, and, without either, when ctx ends or lead is done.
func (c *Candidate) guard(ctx context.Context, term *Term, done <-chan struct{}) (lost bool, request node) {
	var watches watches
	for {
		st, changed := c.session.look()
		if st.expiries != term.expiries {
			return true, node{}
		}
		var retry <-chan time.Time
		if st.live {
			err := c.confirm(ctx, term, st, &watches)
			if errors.Is(err, errLost) {
				return true, node{}
			}
			if err == nil {
				request, err = c.asked(ctx, term, &watches)
			}
			if request.exists {
				return false, request
			}
			if err != nil && ctx.Err() == nil {
				c.log.Warn("cannot confirm the term, trying again", "err", err)
				retry = time.After(retryWait)
			}
		}
		select {
		case <-ctx.Done():
			return false, node{}
		case <-done:
			return false, node{}
		case <-changed:
		case <-watches.ring:
			watches.ring = nil
		case <-watches.master:
			watches.master = nil
		case <-watches.handover:
			watches.handover = nil
		case <-retry:
		}
	}
}

// watches are the ones that have not fired yet. They live through a reconnect,
// so they are only set again after they fired.
type watches struct {
	ring, master, handover <-chan zk.Event
	latest                 node // the ring node, as read when the watch was set
}

// confirm checks that the nodes are still ours and follows changes of the ring.
// Afterwards the grant is good for the connection that st describes.
func (c *Candidate) confirm(ctx context.Context, term *Term, st status, w *watches) error {
	read := readNode
	if w.master == nil {
		read = watchNode
	}
	master, err := read(ctx, c.session, masterPath(c.shard))
	if err != nil {
		return err
	}
	if w.master == nil {
		w.master = master.changed
	}
	own, err := readNode(ctx, c.session, term.own)
	if err != nil {
		return err
	}
	if !master.exists || master.owner != term.id || !own.exists {
		return errLost
	}
	if w.ring == nil {
		if w.latest, err = watchNode(ctx, c.session, ringPath); err != nil {
			return err
		}
		w.ring = w.latest.changed
	}

	held := term.grant.Load()
	ring := held.Ring
	if w.latest.exists && w.latest.version != ring.Version {
		next, err := decodeRing(w.latest.version, w.latest.data)
		if err != nil {
			c.log.Error("the shard ring is not valid; keeping the old one", "err", err)
		} else {
			ring = next
		}
	}
	// The node can have another number if the answer to a claim got lost.
	written, err := decodeMaster(c.shard, master.data)
	if ring != held.Ring || err != nil || written.Epoch != held.Epoch {
		counter, err := readNode(ctx, c.session, epochPath)
		if err != nil {
			return err
		}
		epoch, err := c.claim(ctx, seen{counter: counter, ring: ring, own: term.own, master: master})
		if errors.Is(err, errConflict) {
			w.ring = nil // perhaps an even newer ring: read it again
		}
		if err != nil {
			return err
		}
		c.log.Info("new number for the same term", "epoch", epoch, "ring_version", ring.Version)
		term.hold(Grant{Epoch: epoch, Ring: ring}, st.drops)
		return nil
	}
	if held.drops != st.drops {
		term.hold(held.Grant, st.drops)
	}
	return nil
}

// leave removes this server's nodes, so that the next candidate takes over at
// once. If ZooKeeper cannot be reached, the end of the session does the same.
func (c *Candidate) leave(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeWait)
	defer cancel()
	if st, _ := c.session.look(); !st.live {
		return
	}
	id := c.session.conn.SessionID()
	paths := []string{masterPath(c.shard)} // first, so that it is gone when the next candidate looks
	names, err := c.candidates(ctx)
	for _, name := range names {
		paths = append(paths, candidatesPath(c.shard)+"/"+name)
	}
	for _, path := range paths {
		err = errors.Join(err, c.remove(ctx, path, id))
	}
	if err := errors.Join(err, c.unreserve(ctx, id)); err != nil {
		c.log.Warn("could not give up the shard; it moves when the session ends", "err", err)
	}
}

// remove deletes a node if the session id made it.
func (c *Candidate) remove(ctx context.Context, path string, id int64) error {
	n, err := readNode(ctx, c.session, path)
	if err != nil || !n.exists || n.owner != id {
		return err
	}
	_, err = call(ctx, c.session, func(conn *zk.Conn) (struct{}, error) {
		return struct{}{}, conn.Delete(path, n.version)
	})
	if err != nil && !errors.Is(err, zk.ErrNoNode) {
		return fmt.Errorf("delete %s: %w", path, err)
	}
	return nil
}
