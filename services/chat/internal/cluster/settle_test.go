package cluster

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

func settled(n int, left ...string) (list []*chatv1.Settled) {
	for range n {
		list = append(list, &chatv1.Settled{UserId: uuid.NewString(), EventId: uuid.NewString(), LeftUserIds: left})
	}
	return list
}

// calls keeps what reports sends.
type calls struct {
	takes    time.Duration
	brokenTo time.Time // before that, no call works

	counted map[string]int

	mu      sync.Mutex
	at      []time.Time
	reports []int
	running int
	most    int
}

func (c *calls) make() *reports {
	c.counted = map[string]int{}
	return newReports(c.send, func(result string, n int) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.counted[result] += n
	})
}

func (c *calls) send(_ context.Context, _ string, done []*chatv1.Settled) error {
	c.mu.Lock()
	broken := time.Now().Before(c.brokenTo)
	if c.at = append(c.at, time.Now()); !broken {
		c.reports = append(c.reports, len(done))
	}
	c.running++
	c.most = max(c.most, c.running)
	c.mu.Unlock()
	time.Sleep(c.takes)
	c.mu.Lock()
	c.running--
	c.mu.Unlock()
	if broken {
		return errors.New("no answer")
	}
	return nil
}

func (c *calls) want(t *testing.T, what string, reports ...int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if !slices.Equal(c.reports, reports) || c.most > 1 {
		t.Errorf("%s: calls with %v reports, want %v; %d at the same time", what, c.reports, reports, c.most)
	}
	c.reports = nil
}

func add(p *reports, list []*chatv1.Settled) (added int) {
	for _, s := range list {
		if p.add("there", s) {
			added++
		}
	}
	return added
}

func TestReportsAreCollected(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := &calls{}
		p := c.make()
		start := time.Now()
		for range 20 {
			add(p, settled(1))
			time.Sleep(2 * time.Millisecond)
		}
		time.Sleep(time.Second)
		c.mu.Lock()
		if waited := c.at[0].Sub(start); waited != collectReports {
			t.Errorf("the first call after %v", waited)
		}
		c.mu.Unlock()
		c.want(t, "20 in 40 ms", 20)
		add(p, settled(enoughReports))
		time.Sleep(time.Millisecond)
		c.want(t, "enough", enoughReports)
		time.Sleep(time.Second)

		// Big ones: about 40 KB each, as in a group of 1,024 without its server.
		big := make([]string, 1024)
		for i := range big {
			big[i] = uuid.NewString()
		}
		if n := add(p, settled(60, big...)); n != 60 {
			t.Errorf("%d of 60 big reports", n)
		}
		time.Sleep(time.Second)
		c.mu.Lock()
		all := 0
		for _, n := range c.reports {
			if all += n; n > 26 { // 26 are 1 MiB
				t.Errorf("a call with %d big reports", n)
			}
		}
		c.mu.Unlock()
		if all != 60 {
			t.Errorf("%d of 60 big reports were sent", all)
		}
		p.close()
		if add(p, settled(1)) != 0 {
			t.Error("a report after the end")
		}
	})
}

// A server that does not answer costs only its own reports, and not all memory.
func TestReportsToASlowServer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := &calls{takes: reportFor}
		p := c.make()
		add(p, settled(enoughReports))
		synctest.Wait()
		if n := add(p, settled(maxReports+1000)); n != maxReports {
			t.Errorf("%d can wait, want %d", n, maxReports)
		}
		start := time.Now()
		p.close() // sends what waits
		all := 0
		for _, n := range c.reports {
			all += n
		}
		// The first call was on its way, and more than a MiB waited.
		if took := time.Since(start); took != 3*reportFor || len(c.reports) != 3 || c.most != 1 || all != enoughReports+maxReports {
			t.Errorf("closing took %v, calls with %v reports, %d at the same time", took, c.reports, c.most)
		}
	})
}

// A master that does not answer for some seconds would have to do all these tasks
// itself, just when it is slow already. So it gets the reports afterwards.
func TestReportsWaitForASlowServer(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		broken       time.Duration
		sent, failed int
		took         time.Duration // at most, from the first report until nothing waits
	}{
		{broken: 6 * time.Second, sent: 6000, took: 8 * time.Second},
		{broken: time.Hour, failed: 6000, took: 2*repeatFor + 2*time.Second},
	} {
		synctest.Test(t, func(t *testing.T) {
			c := &calls{brokenTo: time.Now().Add(tt.broken)}
			p := c.make()
			start := time.Now()
			for range 60 {
				if n := add(p, settled(100)); n != 100 {
					t.Errorf("room for %d of 100 reports", n)
				}
				time.Sleep(10 * time.Millisecond)
			}
			p.running.Wait()
			if took := time.Since(start); took > tt.took || c.counted[metrics.ReportSent] != tt.sent || c.counted[metrics.ReportFailed] != tt.failed {
				t.Errorf("away for %v: counted %v after %v", tt.broken, c.counted, took)
			}
			if n := len(c.at); n > 30 {
				t.Errorf("away for %v: %d calls", tt.broken, n)
			}
			// A server that stops does not wait for another one.
			c.brokenTo = time.Now().Add(time.Hour)
			add(p, settled(1))
			time.Sleep(time.Second)
			start = time.Now()
			if p.close(); time.Since(start) != 0 {
				t.Errorf("closing took %v", time.Since(start))
			}
		})
	}
}

type table struct{ now *shardroute.Table }

func (t table) Table() *shardroute.Table { return t.now }

type part struct {
	id     shardroute.ShardID
	actors *actor.Registry // nil: another server is master
}

func (p part) ID() shardroute.ShardID                        { return p.id }
func (p part) Actors(userlog.UserID) (*actor.Registry, bool) { return p.actors, p.actors != nil }

// Reports go to the master, through gRPC if that is another server. A user without
// an actor is not started for them.
func TestReportsReachTheMaster(t *testing.T) {
	t.Parallel()
	const id = shardroute.ShardID("s0")
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	there := listener.Addr().String()
	ring, err := shardroute.NewRing(1, shardroute.DefaultVNodes, []shardroute.ShardID{id})
	if err != nil {
		t.Fatal(err)
	}
	masters := table{shardroute.NewTable(ring, map[shardroute.ShardID]shardroute.Master{id: {Shard: id, Addr: there, Epoch: 1}})}
	peers := clients.NewPool(func(bool) {})
	defer peers.Close()
	router := func(self string, p part, at Table) *Router {
		r := NewRouter(self, []Shard{p}, at, peers, func(context.Context) map[string]string { return nil })
		r.Metrics = metrics.New(prometheus.NewRegistry())
		return r
	}
	registry := actor.NewRegistry(actor.Config{}, actor.Deps{}, actor.Mastership{}, actor.NewBudget(1<<20, metrics.New(prometheus.NewRegistry())))
	defer registry.Close()
	worker, master := router("here", part{id: id}, masters), router(there, part{id: id, actors: registry}, masters)
	counted := func(r *Router, result string) int {
		return int(testutil.ToFloat64(r.Metrics.Reports.WithLabelValues(result)))
	}
	server := grpc.NewServer()
	RegisterPeer(server, master)
	serving := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()

	worker.Settle(t.Context(), append(settled(3, "somebody"), &chatv1.Settled{UserId: "nobody"}))
	worker.Close()
	if sent, arrived := counted(worker, metrics.ReportSent), counted(master, metrics.ReportDropped); sent != 3 || arrived != 3 {
		t.Errorf("%d reports sent, %d arrived", sent, arrived)
	}
	master.Settle(t.Context(), settled(2)) // no call: it is the master
	if n := counted(master, metrics.ReportDropped); n != 5 || counted(master, metrics.ReportSent) != 0 {
		t.Errorf("%d reports arrived", n)
	}

	server.Stop()
	if err := <-serving; err != nil {
		t.Error(err)
	}
	gone := router("here", part{id: id}, masters)
	gone.Settle(t.Context(), settled(1))
	gone.Close()
	nobody := router("here", part{id: id}, table{&shardroute.Table{}})
	nobody.Settle(t.Context(), settled(1))
	old := router(there, part{id: id}, masters) // the table still names it
	old.Settle(t.Context(), settled(1))
	for what, r := range map[string]*Router{"no server": gone, "no master": nobody, "an old master": old} {
		if counted(r, metrics.ReportFailed) != 1 {
			t.Errorf("%s: the report has not failed", what)
		}
	}
}

// Other versions call these names.
func TestPeerMethods(t *testing.T) {
	t.Parallel()
	var names []string
	for _, m := range peerService.Methods {
		names = append(names, fullMethod(m.MethodName))
	}
	if got := strings.Join(names, " "); got != "/chat.internal.PeerService/ApplyUserEvent /chat.internal.PeerService/Settle /chat.internal.PeerService/AppendToGroup" {
		t.Errorf("methods %s", got)
	}
}
