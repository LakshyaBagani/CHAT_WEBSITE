package shardroute

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"
)

const (
	ringPath   = "/chat/ring"
	epochPath  = "/chat/epoch"
	shardsPath = "/chat/shards"

	retryWait = 200 * time.Millisecond
	closeWait = 2 * time.Second
)

func masterPath(s ShardID) string     { return shardsPath + "/" + string(s) + "/master" }
func candidatesPath(s ShardID) string { return shardsPath + "/" + string(s) + "/candidates" }

// Session is one connection to ZooKeeper. A server needs only one, shared by its
// Watcher and all its Candidates. It reconnects by itself.
type Session struct {
	conn     *zk.Conn
	events   <-chan zk.Event
	timeout  time.Duration
	calls    sync.WaitGroup // calls in progress, also those nobody waits for any more
	confirms confirmer

	mu      sync.Mutex
	closed  bool
	status  status
	changed chan struct{} // closed and replaced when status changes
}

// status says how the connection is. The counters show what happened between
// two looks at it.
type status struct {
	live     bool
	drops    int64 // times the connection was lost
	expiries int64 // times the session ended, and with it all our nodes
}

// Dial starts connecting to ZooKeeper and returns at once; a server also starts
// while ZooKeeper is away. Call Close when the watcher and candidates have
// stopped.
func Dial(servers []string, timeout time.Duration, log *slog.Logger) (*Session, error) {
	s := &Session{timeout: timeout, changed: make(chan struct{})}
	s.confirms = confirmer{session: s, source: zooKeeper{s}}
	conn, events, err := zk.Connect(servers, timeout,
		zk.WithEventCallback(s.onEvent),
		zk.WithHostProvider(&hostList{}),
		zk.WithDialer(func(network, addr string, wait time.Duration) (net.Conn, error) {
			c, err := net.DialTimeout(network, addr, wait)
			if err != nil {
				return nil, err
			}
			return &limitedConn{Conn: c, limit: timeout}, nil
		}),
		zk.WithLogInfo(false),
		zk.WithLogger(zkLog{log}),
	)
	if err != nil {
		return nil, fmt.Errorf("shardroute: connect: %w", err)
	}
	s.conn, s.events = conn, events
	return s, nil
}

// begin counts something that Close must wait for. It is false after Close.
func (s *Session) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.calls.Add(1)
	}
	return !s.closed
}

// Close ends the session. ZooKeeper removes its master and candidate nodes at
// once, so that another server can take over.
func (s *Session) Close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.conn.Close() // also ends all calls in progress
	s.calls.Wait()

	// The library closes the channel when its goroutines have stopped.
	patience := time.NewTimer(closeWait)
	defer patience.Stop()
	for {
		select {
		case _, open := <-s.events:
			if !open {
				return
			}
		case <-patience.C:
			return // it is still in a dial, which has its own time limit
		}
	}
}

// onEvent runs inside the library's connection loop. So status is correct
// before the library does anything else, and no event is lost.
func (s *Session) onEvent(ev zk.Event) {
	if ev.Type != zk.EventSession {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	before := s.status
	switch ev.State {
	case zk.StateHasSession:
		s.status.live = true
	case zk.StateExpired:
		s.status.expiries++
		s.status.live = false
	case zk.StateDisconnected, zk.StateConnecting:
		if s.status.live {
			s.status.drops++
		}
		s.status.live = false
	}
	if s.status != before {
		close(s.changed)
		s.changed = make(chan struct{})
	}
}

// look returns the status, and a channel that is closed when it changes.
func (s *Session) look() (status, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status, s.changed
}

// waitLive waits for a connection. It returns the session's id with the status.
func (s *Session) waitLive(ctx context.Context) (status, int64, error) {
	for {
		st, changed := s.look()
		if st.live {
			id := s.conn.SessionID()
			if now, _ := s.look(); now == st { // the id belongs to this status
				return st, id, nil
			}
			continue
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return status{}, 0, ctx.Err()
		}
	}
}

// call runs one ZooKeeper request. The library takes no context, so the request
// runs in its own goroutine. If ctx ends first, the request may still happen
// later; callers read the state again and never assume that it did not.
// Close ends every request and waits for the goroutines.
func call[T any](ctx context.Context, s *Session, request func(*zk.Conn) (T, error)) (T, error) {
	type answer struct {
		value T
		err   error
	}
	var none T
	if !s.begin() {
		return none, zk.ErrClosing
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	answers := make(chan answer, 1)
	go func() {
		defer s.calls.Done()
		value, err := request(s.conn)
		answers <- answer{value, err}
	}()
	select {
	case a := <-answers:
		return a.value, a.err
	case <-ctx.Done():
		return none, ctx.Err()
	}
}

// node is what a path held when it was read.
type node struct {
	exists  bool
	data    []byte
	version int32
	owner   int64           // session that made it, for ephemeral nodes
	changed <-chan zk.Event // set by watchNode: fires once, at the next change
}

func readNode(ctx context.Context, s *Session, path string) (node, error) {
	return call(ctx, s, func(c *zk.Conn) (node, error) {
		data, stat, err := c.Get(path)
		if errors.Is(err, zk.ErrNoNode) {
			return node{}, nil
		}
		if err != nil {
			return node{}, fmt.Errorf("read %s: %w", path, err)
		}
		return node{exists: true, data: data, version: stat.Version, owner: stat.EphemeralOwner}, nil
	})
}

// watchNode reads a path, which may not exist yet, and watches it. The library
// keeps the watch when it reconnects. When the session expires, the watch fires.
func watchNode(ctx context.Context, s *Session, path string) (node, error) {
	return call(ctx, s, func(c *zk.Conn) (node, error) {
		for {
			data, stat, changed, err := c.GetW(path)
			if err == nil {
				return node{true, data, stat.Version, stat.EphemeralOwner, changed}, nil
			}
			if !errors.Is(err, zk.ErrNoNode) {
				return node{}, fmt.Errorf("watch %s: %w", path, err)
			}
			exists, _, changed, err := c.ExistsW(path)
			if err != nil {
				return node{}, fmt.Errorf("watch %s: %w", path, err)
			}
			if !exists {
				return node{changed: changed}, nil
			}
			// It was created between the two calls. Read it.
		}
	})
}

// createNode makes a permanent node, unless it is there already.
func createNode(ctx context.Context, s *Session, path string, data []byte) error {
	_, err := call(ctx, s, func(c *zk.Conn) (string, error) {
		return c.Create(path, data, 0, zk.WorldACL(zk.PermAll))
	})
	if err != nil && !errors.Is(err, zk.ErrNodeExists) {
		return fmt.Errorf("create %s: %w", path, err)
	}
	return nil
}

// errConflict means that a transaction changed nothing, because something had
// changed since it was read.
var errConflict = errors.New("changed by another server")

// transact runs all operations or none.
func transact(ctx context.Context, s *Session, ops ...any) error {
	_, err := call(ctx, s, func(c *zk.Conn) (struct{}, error) {
		results, err := c.Multi(ops...)
		for _, r := range results {
			if isConflict(r.Error) {
				err = r.Error
			}
		}
		if isConflict(err) {
			err = errConflict
		}
		return struct{}{}, err
	})
	return err
}

func isConflict(err error) bool {
	return errors.Is(err, zk.ErrBadVersion) || errors.Is(err, zk.ErrNodeExists) || errors.Is(err, zk.ErrNoNode)
}

// pause waits for d. It returns false if ctx ended first.
func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// hostList gives the library the server names. The library's own provider looks
// up the addresses only once, and could never find a server that comes back
// with a new address.
type hostList struct {
	mu      sync.Mutex
	servers []string
	next    int
	tried   int // since the last success
}

func (h *hostList) Init(servers []string) error {
	h.servers = servers
	return nil
}

func (h *hostList) Len() int { return len(h.servers) }

func (h *hostList) Next() (server string, allTried bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	server = h.servers[h.next]
	h.next = (h.next + 1) % len(h.servers)
	allTried = h.tried >= len(h.servers)
	h.tried++
	return server, allTried
}

func (h *hostList) Connected() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tried = 0
}

// limitedConn allows no read or write without a time limit. The library waits
// up to 10 times longer, or for ever, while it opens a session.
type limitedConn struct {
	net.Conn
	limit time.Duration
}

func (c *limitedConn) SetReadDeadline(t time.Time) error {
	return c.Conn.SetReadDeadline(c.earlier(t))
}

func (c *limitedConn) SetWriteDeadline(t time.Time) error {
	return c.Conn.SetWriteDeadline(c.earlier(t))
}

func (c *limitedConn) earlier(t time.Time) time.Time {
	latest := time.Now().Add(c.limit)
	if t.IsZero() || t.After(latest) {
		return latest
	}
	return t
}

// zkLog passes on what the library reports, which is only problems.
type zkLog struct{ log *slog.Logger }

func (l zkLog) Printf(format string, args ...any) {
	l.log.Warn("zookeeper: " + fmt.Sprintf(format, args...))
}
