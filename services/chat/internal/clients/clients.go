// Package clients connects to the other servers and services, with a time limit,
// a breaker and a limit of calls at the same time for each of them.
package clients

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/sony/gobreaker/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/lane"
)

const (
	maxCalls = 256 // at the same time, for each client

	breakAfter = 5
	// All these calls are on the way of a message, and nobody else can answer them. A longer
	// stop would add to each slow moment, also to one of this server.
	breakFor = 500 * time.Millisecond

	firstWait = 50 * time.Millisecond
	maxWait   = time.Second

	// unusedAfter is far longer than any call.
	unusedAfter = 10 * time.Minute
)

// Limits say how long and how often a call is tried.
type Limits struct {
	Try   time.Duration
	Total time.Duration
	Tries int
}

// Usual is for calls that can be repeated.
var Usual = Limits{Try: 500 * time.Millisecond, Total: 2 * time.Second, Tries: 3}

// Guard protects one dependency, and protects this server from it.
type Guard struct {
	slots   chan struct{}
	breaker *gobreaker.CircuitBreaker[struct{}]
}

// NewGuard makes a guard. changed is told when the breaker opens or closes.
func NewGuard(name string, changed func(open bool)) *Guard {
	return &Guard{
		slots: make(chan struct{}, maxCalls),
		breaker: gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
			Name:        name,
			Timeout:     breakFor,
			MaxRequests: 1,
			ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= breakAfter },
			// Other errors are answers: the dependency works.
			IsSuccessful: func(err error) bool {
				code := status.Code(err)
				return code != codes.Unavailable && code != codes.DeadlineExceeded
			},
			IsExcluded: func(err error) bool { return status.Code(err) == codes.Canceled },
			OnStateChange: func(_ string, _, to gobreaker.State) {
				changed(to == gobreaker.StateOpen)
			},
		}),
	}
}

// Try makes one call. Its errors have a gRPC status code.
func (g *Guard) Try(ctx context.Context, within time.Duration, call func(context.Context) error) error {
	select {
	case g.slots <- struct{}{}:
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
	defer func() { <-g.slots }()
	_, err := g.breaker.Execute(func() (struct{}, error) {
		ctx, cancel := context.WithTimeout(ctx, within)
		defer cancel()
		return struct{}{}, call(ctx)
	})
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		return status.Error(codes.Unavailable, "calls are stopped for a moment")
	}
	return err
}

// Call repeats a call that can be repeated, while its error is temporary.
func (g *Guard) Call(ctx context.Context, l Limits, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, l.Total)
	defer cancel()
	for try := 1; ; try++ {
		err := g.Try(ctx, l.Try, call)
		if err == nil || !Temporary(err) || try == l.Tries {
			return err
		}
		wait := min(firstWait<<(try-1), maxWait)
		if !Sleep(ctx, wait/2+rand.N(wait/2+1)) {
			return err
		}
	}
}

// Temporary reports whether another try can succeed.
func Temporary(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	}
	return false
}

// Sleep waits for d. It returns false when ctx ends first.
func Sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Dial prepares a connection; it does no IO.
func Dial(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(target, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()), // private network
		grpc.WithDisableRetry(),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
		// A server that restarts must be found again quickly.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 2 * time.Second},
			MinConnectTimeout: time.Second,
		}),
		// Finds out that a paused server does not answer, also for streams.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 5 * time.Second}),
	}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", target, err)
	}
	return conn, nil
}

// Pool has one connection for each single server, by address.
type Pool struct {
	opts    []grpc.DialOption
	changed func(open bool)                     // a breaker opened, or none is open any more
	lanes   func(*grpc.ClientConn) *lane.Client // nil: each call has its own stream

	mu    sync.Mutex
	peers map[string]*peer
	open  map[string]bool // addresses whose breaker is open
}

type peer struct {
	conn  *grpc.ClientConn
	lane  *lane.Client // nil: none
	guard *Guard
	used  time.Time

	streams int // while there is one, the connection stays open
}

// NewPool makes an empty pool. Close must be called.
func NewPool(changed func(open bool), opts ...grpc.DialOption) *Pool {
	return &Pool{opts: opts, changed: changed, peers: map[string]*peer{}, open: map[string]bool{}}
}

// UseLanes makes the calls to one server travel together, see package lane. Call it
// before the first call.
func (p *Pool) UseLanes(open func(*grpc.ClientConn) *lane.Client) { p.lanes = open }

// calls is the way for unary calls.
func (p *peer) calls() grpc.ClientConnInterface {
	if p.lane != nil {
		return p.lane
	}
	return p.conn
}

func (p *peer) close() {
	if p.lane != nil {
		p.lane.Close()
	}
	_ = p.conn.Close() // it only reports that it was closed before
}

func (p *Pool) get(addr string) (*peer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if known := p.peers[addr]; known != nil {
		known.used = now
		return known, nil
	}
	for other, old := range p.peers {
		if old.streams == 0 && now.Sub(old.used) > unusedAfter {
			old.close()
			delete(p.peers, other)
			p.setOpenLocked(other, false)
		}
	}
	// "passthrough" looks the name up again at each new connection.
	conn, err := Dial("passthrough:///"+addr, p.opts...)
	if err != nil {
		return nil, err
	}
	fresh := &peer{conn: conn, used: now}
	if p.lanes != nil {
		fresh.lane = p.lanes(conn)
	}
	fresh.guard = NewGuard(addr, func(open bool) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.setOpenLocked(addr, open)
	})
	p.peers[addr] = fresh
	return fresh, nil
}

func (p *Pool) setOpenLocked(addr string, open bool) {
	if open {
		p.open[addr] = true
	} else {
		delete(p.open, addr)
	}
	p.changed(len(p.open) > 0)
}

// Conn returns the connection to a server, for a stream. It stays open until
// release is called.
func (p *Pool) Conn(addr string) (conn *grpc.ClientConn, release func(), err error) {
	server, err := p.get(addr)
	if err != nil {
		return nil, nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	server.streams++
	return server.conn, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		server.streams--
		server.used = time.Now()
	}, nil
}

// Try makes one call to a server.
func (p *Pool) Try(ctx context.Context, addr string, within time.Duration, call func(context.Context, grpc.ClientConnInterface) error) error {
	server, err := p.get(addr)
	if err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	return server.guard.Try(ctx, within, func(ctx context.Context) error { return call(ctx, server.calls()) })
}

// Close closes all connections.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, old := range p.peers {
		old.close()
		delete(p.peers, addr)
	}
}
