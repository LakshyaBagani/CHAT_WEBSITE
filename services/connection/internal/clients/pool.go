package clients

import (
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
)

// unusedAfter is far longer than any call, so a connection that is closed for
// not being used has no calls in progress.
const unusedAfter = 10 * time.Minute

// dial prepares a connection; it does no IO. Retries are made in this package
// only, never a second time inside gRPC.
func dial(target string, opts []grpc.DialOption) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(target, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()), // private network
		grpc.WithDisableRetry(),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
		// A server that restarts must be found again quickly.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 2 * time.Second},
			MinConnectTimeout: time.Second,
		}),
	}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", target, err)
	}
	return conn, nil
}

// pool has one connection for each single server, by address. Servers come and
// go, so those that are not used any more are closed.
type pool struct {
	opts     []grpc.DialOption
	onChange func(open bool) // a breaker opened, or none is open any more

	mu    sync.Mutex
	peers map[string]*peer
	open  map[string]bool // addresses whose breaker is open
}

type peer struct {
	conn  *grpc.ClientConn
	guard *guard
	used  time.Time
}

func newPool(opts []grpc.DialOption, onChange func(open bool)) *pool {
	return &pool{opts: opts, onChange: onChange, peers: map[string]*peer{}, open: map[string]bool{}}
}

func (p *pool) get(addr string) (*peer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if known := p.peers[addr]; known != nil {
		known.used = now
		return known, nil
	}
	for other, old := range p.peers {
		if now.Sub(old.used) > unusedAfter {
			_ = old.conn.Close() // it only reports that it was closed before
			delete(p.peers, other)
			p.setOpenLocked(other, false)
		}
	}
	// "passthrough" looks the name up again at each new connection.
	conn, err := dial("passthrough:///"+addr, p.opts)
	if err != nil {
		return nil, err
	}
	fresh := &peer{conn: conn, used: now}
	fresh.guard = newGuard(addr, breakFor, func(open bool) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.peers[addr] == fresh {
			p.setOpenLocked(addr, open)
		}
	})
	p.peers[addr] = fresh
	return fresh, nil
}

func (p *pool) setOpenLocked(addr string, open bool) {
	if open {
		p.open[addr] = true
	} else {
		delete(p.open, addr)
	}
	p.onChange(len(p.open) > 0)
}

func (p *pool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, old := range p.peers {
		_ = old.conn.Close() // as above
		delete(p.peers, addr)
	}
}
