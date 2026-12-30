//go:build integration

package cassandra

import (
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// open makes a keyspace of its own on a new node, or on the one that
// CHAT_TEST_CASSANDRA names (host:port).
func open(t *testing.T) (*Store, *proxy) {
	t.Helper()
	addr := os.Getenv("CHAT_TEST_CASSANDRA")
	if addr == "" {
		addr = testkit.Cassandra(t)
	}
	keyspace := "chat_" + uuid.NewString()[:8]
	admin, err := connect([]string{addr}, "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	err = admin.Query(`CREATE KEYSPACE ` + keyspace + ` WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}`).ExecContext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // it can be repeated
		if err := Migrate(t.Context(), []string{addr}, keyspace); err != nil {
			t.Fatal(err)
		}
	}
	p := newProxy(t, addr)
	p.keyspace = keyspace
	store, err := Open([]string{p.addr}, keyspace, 128, unmeasured, metrics.New(prometheus.NewRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	store.Hidden, store.GroupProgress = true, true
	t.Cleanup(store.Close)
	if err := store.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	return store, p
}

func TestCassandra(t *testing.T) {
	t.Parallel()
	store, p := open(t)
	t.Run("contract", func(t *testing.T) { storetest.Run(t, store) })
	t.Run("groups", func(t *testing.T) { storetest.RunGroups(t, store, Groups{store}, store, store) })
	t.Run("times to live", func(t *testing.T) { testTTL(t, store) })
	t.Run("plain writes", func(t *testing.T) { testPlain(t, store) })
	t.Run("a late claim of the old master", func(t *testing.T) { testLateClaim(t, store) })
	t.Run("the node is away for a while", func(t *testing.T) { testNodeAway(t, p) })
}

// testNodeAway needs more than the first answer: when the node is back, the
// driver first fills its old pool, and a moment later reads the list of nodes
// again. That could throw the pool away for good. It depended on the timing, so
// there are many connections to try it with.
func testNodeAway(t *testing.T, p *proxy) {
	stores := make([]*Store, 20)
	for i := range stores {
		store, err := Open([]string{p.addr}, p.keyspace, 128, unmeasured, metrics.New(prometheus.NewRegistry()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(store.Close)
		stores[i] = store
	}
	// Calls go on all the time.
	pingFor := func(d time.Duration, answered func()) {
		var wg sync.WaitGroup
		for _, store := range stores {
			wg.Go(func() {
				for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
					if store.Ping(t.Context()) == nil {
						answered()
					}
				}
			})
		}
		wg.Wait()
	}
	p.stop()
	pingFor(15*time.Second, func() { t.Error("an answer without a node") })
	p.start(t)
	pingFor(10*time.Second, func() {})
	dead := 0
	for _, store := range stores {
		if store.Ping(t.Context()) != nil {
			dead++
		}
	}
	if dead > 0 {
		t.Errorf("%d of %d stores do not work 10 s after the node came back", dead, len(stores))
	}
}

// proxy stands before the node, so that the node can be away without a restart.
type proxy struct {
	addr, target, keyspace string

	mu       sync.Mutex
	listener net.Listener
	conns    []net.Conn
	wg       sync.WaitGroup
}

func newProxy(t *testing.T, target string) *proxy {
	t.Helper()
	p := &proxy{addr: "127.0.0.1:0", target: target}
	p.start(t)
	t.Cleanup(p.stop)
	return p
}

func (p *proxy) start(t *testing.T) {
	t.Helper()
	listener, err := net.Listen("tcp", p.addr)
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.addr, p.listener = listener.Addr().String(), listener
	p.wg.Go(func() {
		for {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = in.Close()
				continue
			}
			p.mu.Lock()
			stopped := p.listener != listener
			p.conns = append(p.conns, in, out)
			p.mu.Unlock()
			if stopped {
				_, _ = in.Close(), out.Close()
				return
			}
			for _, pair := range [][2]net.Conn{{in, out}, {out, in}} {
				p.wg.Go(func() {
					_, _ = io.Copy(pair[0], pair[1])
					_, _ = in.Close(), out.Close()
				})
			}
		}
	})
}

func (p *proxy) stop() {
	p.mu.Lock()
	if p.listener != nil {
		_ = p.listener.Close()
		p.listener = nil
	}
	for _, conn := range p.conns {
		_ = conn.Close()
	}
	p.conns = nil
	p.mu.Unlock()
	p.wg.Wait()
}

func testTTL(t *testing.T, store *Store) {
	u := userlog.UserID(uuid.New())
	st, err := store.Claim(t.Context(), u, 1, actor.ClaimOptions{})
	if err != nil {
		t.Fatal(err)
	}
	s := userlog.NewState(u, userlog.Limits{MaxTasks: 10}, st.Static, userlog.Loaded{}, time.Now())
	b := s.NewBatch(time.Now())
	short := func(kind userlog.Kind, key string, body *chatv1.IdRow, isNew bool) {
		b.Puts = append(b.Puts, userlog.Row{RowKey: userlog.RowKey{Kind: kind, Sort: key}, Body: body, TTL: 2 * time.Second, OnlyIfNew: isNew})
	}
	short(userlog.KindID, "a", &chatv1.IdRow{Seq: 1}, true)
	b.Static.LogSeq = 7
	if err := store.Write(t.Context(), u, 1, b); err != nil {
		t.Fatal(err)
	}
	s.Apply(b)
	var ttl int
	key := userlog.RowKey{Kind: userlog.KindID, Sort: "a"}
	err = store.session.Query(`SELECT TTL(body) FROM user_log WHERE user_id = ? AND kind = 'id' AND sort_key = 'a'`, gocql.UUID(u)).ScanContext(t.Context(), &ttl)
	if err != nil || ttl < 1 || ttl > 2 {
		t.Errorf("time to live %d, %v", ttl, err)
	}
	testkit.Eventually(t, 10*time.Second, "the row to expire", func() bool {
		row, err := store.Row(t.Context(), u, key)
		return err == nil && row == nil
	})
	if st, err = store.Claim(t.Context(), u, 2, actor.ClaimOptions{}); err != nil || st.LogSeq != 7 || st.Rev != 1 {
		t.Errorf("the static columns did not survive the rows: %+v, %v", st, err)
	}
	b = s.NewBatch(time.Now())
	short(userlog.KindID, "a", &chatv1.IdRow{Seq: 2}, true)
	if err := store.Write(t.Context(), u, 2, b); err != nil {
		t.Errorf("an expired id cannot be used again: %v", err)
	}
}
