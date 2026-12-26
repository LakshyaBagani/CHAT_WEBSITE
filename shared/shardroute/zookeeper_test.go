//go:build integration

package shardroute_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

const (
	sessionTimeout = 2 * time.Second
	soon           = 20 * time.Second
)

func testLog(t *testing.T) *slog.Logger {
	return slog.New(slog.NewTextHandler(t.Output(), nil))
}

func dial(t *testing.T, addr string) *shardroute.Session {
	t.Helper()
	s, err := shardroute.Dial([]string{addr}, sessionTimeout, testLog(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func createRing(t *testing.T, s *shardroute.Session, shards ...shardroute.ShardID) *shardroute.Ring {
	t.Helper()
	if err := shardroute.CreateRing(t.Context(), s, shards); err != nil {
		t.Fatal(err)
	}
	ring, err := shardroute.ReadRing(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	return ring
}

func watch(t *testing.T, s *shardroute.Session) *shardroute.Watcher {
	t.Helper()
	w := shardroute.NewWatcher(s, testLog(t))
	runUntilCleanup(t, w.Run)
	return w
}

// runUntilCleanup runs a component and checks that it stops cleanly.
func runUntilCleanup(t *testing.T, run func(context.Context) error) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v", err)
			}
		case <-time.After(soon):
			t.Error("Run did not stop")
		}
	})
	t.Cleanup(stop)
	return stop
}

// chatServer is a candidate in this process that remembers its terms.
type chatServer struct {
	addr   string
	stop   func()
	finish func() // what it does before a term ends; may be nil

	mu     sync.Mutex
	term   *shardroute.Term // nil while not master
	terms  int
	active int
	most   int // most terms at once: must stay 1
	ended  []endedTerm
}

type endedTerm struct{ began, stopping, ended time.Time }

func startServer(t *testing.T, s *shardroute.Session, shard shardroute.ShardID, name string) *chatServer {
	t.Helper()
	cs := &chatServer{}
	cs.start(t, s, shard, name, func(*shardroute.Candidate) {})
	return cs
}

// start runs the candidate after setup.
func (cs *chatServer) start(t *testing.T, s *shardroute.Session, shard shardroute.ShardID, name string, setup func(*shardroute.Candidate)) {
	t.Helper()
	cs.addr = name + ":9090"
	c := shardroute.NewCandidate(s, shard, shardroute.Server{Addr: cs.addr, Instance: name}, testLog(t).With("server", name))
	setup(c)
	cs.stop = runUntilCleanup(t, func(ctx context.Context) error {
		return c.Run(ctx, func(ctx context.Context, term *shardroute.Term) error {
			began := time.Now()
			cs.mu.Lock()
			cs.term = term
			cs.terms++
			cs.active++
			cs.most = max(cs.most, cs.active)
			cs.mu.Unlock()
			<-ctx.Done()
			stopping := time.Now()
			if cs.finish != nil {
				cs.finish()
			}
			cs.mu.Lock()
			cs.term = nil
			cs.active--
			cs.ended = append(cs.ended, endedTerm{began, stopping, time.Now()})
			cs.mu.Unlock()
			return nil
		})
	})
}

func (cs *chatServer) grant() (shardroute.Grant, bool) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.term == nil {
		return shardroute.Grant{}, false
	}
	return cs.term.Current()
}

// history returns how many terms there were, and the most at one time.
func (cs *chatServer) history() (terms, most int) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.terms, cs.most
}

func (cs *chatServer) isMaster() bool { _, ok := cs.grant(); return ok }

func TestOneMasterThenTakeoverOnStop(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	admin := dial(t, addr)
	createRing(t, admin, "s0")
	w := watch(t, admin)

	first := startServer(t, dial(t, addr), "s0", "chat-1")
	testkit.Eventually(t, soon, "the first master", first.isMaster)
	second := startServer(t, dial(t, addr), "s0", "chat-2")
	third := startServer(t, dial(t, addr), "s0", "chat-3")

	user := uuid.New()
	testkit.Eventually(t, soon, "the watcher to see the first master", func() bool {
		m, ok := w.Table().MasterOf(user)
		return ok && m.Addr == first.addr
	})
	before, _ := first.grant()
	if second.isMaster() || third.isMaster() {
		t.Fatal("more than one master")
	}

	// A clean stop hands over at once and does not wait for the session to end.
	start := time.Now()
	first.stop()
	testkit.Eventually(t, soon, "the next master", func() bool { return second.isMaster() || third.isMaster() })
	if took := time.Since(start); took >= sessionTimeout {
		t.Errorf("the takeover took %v, as long as a lost session", took)
	}
	if second.isMaster() && third.isMaster() {
		t.Fatal("two masters")
	}
	next := second
	if third.isMaster() {
		next = third
	}
	after, _ := next.grant()
	if after.Epoch <= before.Epoch {
		t.Errorf("epoch went from %d to %d", before.Epoch, after.Epoch)
	}
	testkit.Eventually(t, soon, "the watcher to see the next master", func() bool {
		m, ok := w.Table().MasterOf(user)
		return ok && m.Addr == next.addr && m.Epoch == after.Epoch
	})
}

func TestRingChangeGivesANewNumber(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	admin := dial(t, addr)
	ring := createRing(t, admin, "s0")
	w := watch(t, admin)

	s := dial(t, addr) // one session for both shards, as in a real server
	s0 := startServer(t, s, "s0", "chat-1")
	testkit.Eventually(t, soon, "a master of s0", s0.isMaster)
	before, _ := s0.grant()

	if err := shardroute.ReplaceShards(t.Context(), admin, ring, []shardroute.ShardID{"s0", "s1"}); err != nil {
		t.Fatal(err)
	}
	s1 := startServer(t, s, "s1", "chat-1")
	testkit.Eventually(t, soon, "new numbers under the new ring", func() bool {
		a, okA := s0.grant()
		b, okB := s1.grant()
		return okA && okB && a.Epoch > before.Epoch && b.Epoch > before.Epoch && a.Epoch != b.Epoch &&
			a.Ring.Version == ring.Version+1 && b.Ring.Version == ring.Version+1
	})
	if terms, _ := s0.history(); terms != 1 {
		t.Errorf("the ring change ended the term: %d terms", terms)
	}
	testkit.Eventually(t, soon, "the watcher to see both masters", func() bool {
		_, ok0 := w.Table().Master("s0")
		_, ok1 := w.Table().Master("s1")
		return ok0 && ok1 && len(w.Table().Ring().Shards()) == 2
	})

	// A change based on the old ring is refused.
	err := shardroute.ReplaceShards(t.Context(), admin, ring, []shardroute.ShardID{"s9"})
	if !errors.Is(err, zk.ErrBadVersion) {
		t.Errorf("a stale change returned %v, want ErrBadVersion", err)
	}
	if err := shardroute.CreateRing(t.Context(), admin, []shardroute.ShardID{"s9"}); !errors.Is(err, zk.ErrNodeExists) {
		t.Errorf("a second create returned %v, want ErrNodeExists", err)
	}
}

func TestCandidateWaitsForTheRing(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	admin := dial(t, addr)
	if _, err := shardroute.ReadRing(t.Context(), admin); !errors.Is(err, shardroute.ErrNoRing) {
		t.Fatalf("ReadRing = %v, want ErrNoRing", err)
	}
	w := watch(t, admin)
	cs := startServer(t, dial(t, addr), "s0", "chat-1")
	time.Sleep(1500 * time.Millisecond) // past the start delay
	if cs.isMaster() {
		t.Fatal("master without a ring")
	}
	createRing(t, admin, "s0")
	testkit.Eventually(t, soon, "a master once there is a ring", cs.isMaster)
	testkit.Eventually(t, soon, "the watcher to see it", func() bool { _, ok := w.Table().Master("s0"); return ok })
}

func TestLeadThatReturnsGivesTheShardUp(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	s := dial(t, addr)
	createRing(t, s, "s0")
	broken := errors.New("broken")
	c := shardroute.NewCandidate(s, "s0", shardroute.Server{Addr: "a:1", Instance: "chat-1"}, testLog(t))
	err := c.Run(t.Context(), func(context.Context, *shardroute.Term) error { return broken })
	if !errors.Is(err, broken) {
		t.Fatalf("Run = %v, want the error of lead", err)
	}
	other := startServer(t, s, "s0", "chat-2") // the same session: only possible if the nodes are gone
	testkit.Eventually(t, soon, "another master", other.isMaster)
}

// proxy is a network connection to ZooKeeper that can be cut.
type proxy struct {
	addr   string
	target string

	mu    sync.Mutex
	cut   bool
	conns []net.Conn
}

func startProxy(t *testing.T, target string) *proxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{addr: l.Addr().String(), target: target}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			p.mu.Lock()
			if p.cut {
				in.Close()
				out.Close()
			}
			p.conns = append(p.conns, in, out)
			p.mu.Unlock()
			wg.Go(func() { _, _ = io.Copy(out, in); out.Close() })
			wg.Go(func() { _, _ = io.Copy(in, out); in.Close() })
		}
	})
	t.Cleanup(func() { l.Close(); p.setCut(true); wg.Wait() })
	return p
}

func (p *proxy) setCut(cut bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = cut
	if cut {
		for _, c := range p.conns {
			c.Close()
		}
		p.conns = nil
	}
}

func TestShortInterruptionKeepsTheNumber(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	admin := dial(t, addr)
	createRing(t, admin, "s0")
	line := startProxy(t, addr)
	// A long session, so that only the connection is lost.
	s, err := shardroute.Dial([]string{line.addr}, 10*time.Second, testLog(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	cs := startServer(t, s, "s0", "chat-1")
	testkit.Eventually(t, soon, "a master", cs.isMaster)
	before, _ := cs.grant()

	line.setCut(true)
	testkit.Eventually(t, soon, "the master to stop accepting work", func() bool { return !cs.isMaster() })
	line.setCut(false)
	testkit.Eventually(t, soon, "the master to go on", cs.isMaster)

	after, _ := cs.grant()
	if terms, _ := cs.history(); after.Epoch != before.Epoch || terms != 1 {
		t.Errorf("epoch %d -> %d in %d terms, want the same number and term", before.Epoch, after.Epoch, terms)
	}
}

func TestLostSessionStartsANewTerm(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	admin := dial(t, addr)
	createRing(t, admin, "s0")
	w := watch(t, admin)
	line := startProxy(t, addr)
	old := startServer(t, dial(t, line.addr), "s0", "chat-1")
	testkit.Eventually(t, soon, "a master", old.isMaster)
	before, _ := old.grant()
	next := startServer(t, dial(t, addr), "s0", "chat-2")

	line.setCut(true)
	testkit.Eventually(t, soon, "a takeover", next.isMaster)
	if old.isMaster() {
		t.Error("the old master still accepts work")
	}
	after, _ := next.grant()
	if after.Epoch <= before.Epoch {
		t.Errorf("epoch %d -> %d, want a higher one", before.Epoch, after.Epoch)
	}

	// Back again, it is a candidate and becomes master when the other stops.
	line.setCut(false)
	next.stop()
	testkit.Eventually(t, soon, "the old server to be master again", old.isMaster)
	again, _ := old.grant()
	if terms, most := old.history(); again.Epoch <= after.Epoch || terms != 2 || most != 1 {
		t.Errorf("epoch %d after %d, %d terms, %d at once", again.Epoch, after.Epoch, terms, most)
	}
	testkit.Eventually(t, soon, "the watcher to see it", func() bool {
		m, ok := w.Table().Master("s0")
		return ok && m.Epoch == again.Epoch
	})
}

// fencedStore is a database that refuses writes with an old number, as
// Cassandra does with owner_epoch.
type fencedStore struct {
	mu       sync.Mutex
	epoch    int64
	accepted map[int64]int
	refused  map[int64]int
}

func (f *fencedStore) write(epoch int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if epoch < f.epoch {
		f.refused[epoch]++
		return
	}
	f.epoch = epoch
	f.accepted[epoch]++
}

func (f *fencedStore) counts(epoch int64) (accepted, refused int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.accepted[epoch], f.refused[epoch]
}

const childEnv = "SHARDROUTE_TEST_ZOOKEEPER"

// TestMasterProcess is not a test of its own. TestPausedMaster starts it as a
// separate process, because only a whole process can be paused. It writes its
// epoch to stdout as fast as the parent reads.
func TestMasterProcess(t *testing.T) {
	addr := os.Getenv(childEnv)
	if addr == "" {
		t.Skip("only used by TestPausedMaster")
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	s, err := shardroute.Dial([]string{addr}, sessionTimeout, log)
	if err != nil {
		t.Fatal(err)
	}
	c := shardroute.NewCandidate(s, "s0", shardroute.Server{Addr: "old:9090", Instance: "old"}, log)
	_ = c.Run(context.Background(), func(ctx context.Context, term *shardroute.Term) error {
		for ctx.Err() == nil {
			if g, ok := term.Current(); ok {
				fmt.Printf("write %d\n", g.Epoch)
			}
			time.Sleep(time.Millisecond)
		}
		fmt.Println("lost")
		return nil
	})
}

func TestPausedMaster(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	admin := dial(t, addr)
	createRing(t, admin, "s0")
	store := &fencedStore{accepted: map[int64]int{}, refused: map[int64]int{}}

	cmd := exec.Command(os.Args[0], "-test.run=^TestMasterProcess$", "-test.v")
	cmd.Env = append(os.Environ(), childEnv+"="+addr)
	cmd.Stderr = t.Output()
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lost := make(chan struct{}, 1)
	read := make(chan struct{})
	go func() {
		defer close(read)
		for lines := bufio.NewScanner(out); lines.Scan(); {
			var epoch int64
			if _, err := fmt.Sscanf(lines.Text(), "write %d", &epoch); err == nil {
				store.write(epoch)
			} else if strings.HasPrefix(lines.Text(), "lost") {
				lost <- struct{}{}
			}
		}
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill() // also ends a paused process
		<-read
		_ = cmd.Wait() // "killed" is expected
	})

	const oldEpoch = 1
	testkit.Eventually(t, soon, "the old master to write", func() bool { n, _ := store.counts(oldEpoch); return n > 0 })
	next := startServer(t, dial(t, addr), "s0", "new")

	if err := cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, soon, "the takeover", next.isMaster)
	g, _ := next.grant()
	if g.Epoch <= oldEpoch {
		t.Fatalf("the new master has number %d, want more than %d", g.Epoch, oldEpoch)
	}
	store.write(g.Epoch) // the claim
	acceptedBefore, _ := store.counts(oldEpoch)

	if err := cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lost:
	case <-time.After(soon):
		t.Fatal("the old master did not notice that it was replaced")
	}
	accepted, refused := store.counts(oldEpoch)
	if accepted != acceptedBefore {
		t.Errorf("%d writes of the old master were accepted after the claim", accepted-acceptedBefore)
	}
	t.Logf("the old master sent %d writes after it woke up; all were refused", refused)
	if !next.isMaster() {
		t.Error("the new master lost the shard when the old one came back")
	}
}

func TestMasterWithoutCandidateNodeDoesNotBlockTheShard(t *testing.T) {
	addr := testkit.ZooKeeper(t)
	admin := dial(t, addr)
	ring := createRing(t, admin, "s0")
	first := startServer(t, dial(t, addr), "s0", "chat-1")
	testkit.Eventually(t, soon, "a master", first.isMaster)
	before, _ := first.grant()

	raw, _, err := zk.Connect([]string{addr}, sessionTimeout, zk.WithLogInfo(false))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	const candidates = "/chat/shards/s0/candidates"
	names := func() []string {
		names, _, err := raw.Children(candidates)
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	old := names()[0]
	second := startServer(t, dial(t, addr), "s0", "chat-2")
	testkit.Eventually(t, soon, "the second candidate", func() bool { return len(names()) == 2 })

	// The master goes on until it has to claim a new number. Then it has lost its
	// place, but its session, and so its master node, still lives.
	if err := raw.Delete(candidates+"/"+old, -1); err != nil {
		t.Fatal(err)
	}
	if err := shardroute.ReplaceShards(t.Context(), admin, ring, []shardroute.ShardID{"s0", "s1"}); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, soon, "the second server to take over", second.isMaster)
	after, _ := second.grant()
	if after.Epoch <= before.Epoch || first.isMaster() {
		t.Errorf("epoch %d -> %d, first is master: %v", before.Epoch, after.Epoch, first.isMaster())
	}
}
