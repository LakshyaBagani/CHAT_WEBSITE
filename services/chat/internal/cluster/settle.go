package cluster

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	// Reports for one server are collected for this long, or until there are
	// this many.
	collectReports = 100 * time.Millisecond
	enoughReports  = 256
	// One call has at most this many bytes, and a report that is alone more: it
	// names at most all members of a group.
	callReportBytes = 1 << 20
	// This much can wait for one server.
	maxReports     = 16 << 10
	maxReportBytes = 16 << 20

	reportFor = time.Second
	// A call that failed is repeated for this long. The master waits 10 seconds
	// after Kafka said that a record is done, see reportWait in package actor.
	repeatFor = 8 * time.Second
)

// Settle passes on what became of tasks to the masters of the logs that have them.
// It never waits, and nobody hears whether it worked: a master that hears nothing
// tries itself. That is much more work than a report. So a report is not given up
// while the master is only slow. It implements events.Settler.
func (r *Router) Settle(_ context.Context, done []*chatv1.Settled) {
	table := r.table.Table()
	var here []*chatv1.Settled
	for _, s := range done {
		u, err := userlog.ParseID[userlog.UserID](s.UserId)
		if err != nil {
			continue
		}
		if _, local := r.local(u); local {
			here = append(here, s)
			continue
		}
		// Without a master, or if this server is only about to become it, nobody has
		// the tasks in memory.
		if master, ok := table.MasterOf(uuid.UUID(u)); !ok || master.Addr == r.self {
			r.countReports(metrics.ReportFailed, 1)
		} else if !r.reports.add(master.Addr, s) {
			r.countReports(metrics.ReportDropped, 1)
		}
	}
	r.SettleHere(here)
}

// SettleHere implements Peer. It only reaches actors that are running: one that
// starts tries everything again anyway.
func (r *Router) SettleHere(done []*chatv1.Settled) {
	byUser := map[userlog.UserID][]actor.Report{}
	for _, s := range done {
		if u, err := userlog.ParseID[userlog.UserID](s.UserId); err == nil {
			byUser[u] = append(byUser[u], actor.Report{EventID: s.EventId, Left: s.LeftUserIds})
		}
	}
	for u, reports := range byUser {
		result := metrics.ReportDropped
		if actors, here := r.local(u); here && actors.Settle(u, reports) {
			result = metrics.ReportTaken
		}
		r.countReports(result, len(reports))
	}
}

// Close passes on the reports that wait, and waits for that. Settle must not be
// called any more.
func (r *Router) Close() {
	r.reports.close()
	if r.gather != nil {
		r.gather.stop()
	}
}

// report makes one call to a server.
func (r *Router) report(ctx context.Context, addr string, done []*chatv1.Settled) error {
	return r.peers.Try(ctx, addr, reportFor, func(ctx context.Context, conn grpc.ClientConnInterface) error {
		return forwardSettled(ctx, conn, done)
	})
}

func (r *Router) countReports(result string, n int) {
	if r.Metrics != nil {
		r.Metrics.Reports.WithLabelValues(result).Add(float64(n))
	}
}

// reports has what waits to be reported, for each server. A server has one
// goroutine while something waits, so it gets one call at a time.
type reports struct {
	send  func(ctx context.Context, addr string, done []*chatv1.Settled) error
	count func(result string, n int)

	mu      sync.Mutex
	waiting map[string]*serverReports // by address
	closed  bool
	closing chan struct{}
	running sync.WaitGroup
}

type serverReports struct {
	list   []*chatv1.Settled
	bytes  int
	enough chan struct{} // buffer 1: do not collect any longer
}

func newReports(send func(context.Context, string, []*chatv1.Settled) error, count func(result string, n int)) *reports {
	return &reports{send: send, count: count, waiting: map[string]*serverReports{}, closing: make(chan struct{})}
}

// add is false if there is no room.
func (p *reports) add(addr string, s *chatv1.Settled) bool {
	size := proto.Size(s)
	p.mu.Lock()
	defer p.mu.Unlock()
	to := p.waiting[addr]
	if p.closed || to != nil && (len(to.list) == maxReports || to.bytes+size > maxReportBytes) {
		return false
	}
	if to == nil {
		to = &serverReports{enough: make(chan struct{}, 1)}
		p.waiting[addr] = to
		// Not the context of a record: a report does not end with it.
		p.running.Go(func() { p.run(context.Background(), addr, to) })
	}
	to.list = append(to.list, s)
	if to.bytes += size; len(to.list) >= enoughReports || to.bytes >= callReportBytes {
		select {
		case to.enough <- struct{}{}:
		default:
		}
	}
	return true
}

// run makes calls until nothing waits for this server any more.
func (p *reports) run(ctx context.Context, addr string, to *serverReports) {
	collect := time.NewTimer(collectReports)
	defer collect.Stop()
	for {
		select {
		case <-collect.C:
		case <-to.enough:
		case <-p.closing:
		}
		done, more := p.take(addr, to)
		if len(done) == 0 {
			return
		}
		p.deliver(ctx, addr, done)
		if more {
			collect.Reset(0)
		} else {
			collect.Reset(collectReports)
		}
	}
}

// deliver repeats a call until it works or its time is over. When this server stops,
// each call is made once.
func (p *reports) deliver(ctx context.Context, addr string, done []*chatv1.Settled) {
	start := time.Now()
	for wait := collectReports; ; wait = min(2*wait, reportFor) {
		if p.send(ctx, addr, done) == nil {
			p.count(metrics.ReportSent, len(done))
			return
		}
		again := time.NewTimer(wait)
		select {
		case <-again.C:
		case <-p.closing:
			again.Stop()
			p.count(metrics.ReportFailed, len(done))
			return
		}
		if time.Since(start) >= repeatFor {
			p.count(metrics.ReportFailed, len(done))
			return
		}
	}
}

// take returns what fits into one call. If nothing waits, the next add starts
// another goroutine.
func (p *reports) take(addr string, to *serverReports) (done []*chatv1.Settled, more bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(to.list) == 0 {
		delete(p.waiting, addr)
		return nil, false
	}
	n, bytes := 0, 0
	for ; n < len(to.list); n++ {
		size := proto.Size(to.list[n])
		if n > 0 && bytes+size > callReportBytes {
			break
		}
		bytes += size
	}
	done, to.list = to.list[:n:n], to.list[n:]
	to.bytes -= bytes
	return done, len(to.list) > 0
}

// close sends what waits.
func (p *reports) close() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.closing)
	}
	p.mu.Unlock()
	p.running.Wait()
}
