// Package simulation runs the whole Chat service in memory: the real handlers,
// router, actors and event handlers, with fakes for the store, Kafka, Redis and
// the devices. Everything runs in a bubble with its own time.
package simulation

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit/oracle"
)

var (
	discard = slog.New(slog.NewTextHandler(io.Discard, nil))
	tel     = sync.OnceValue(func() *telemetry.Telemetry { // made outside the bubbles
		t, err := telemetry.New(context.Background(), telemetry.Options{Service: "chat", Instance: "simulation"}, discard)
		if err != nil {
			panic(err)
		}
		return t
	})

	today = setting{}
	split = setting{Split: userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true}}
	// journal: one conditional write for each message, and copies and ticks count as
	// finished only when every log has them.
	journal = setting{Split: userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}}
)

// setting has the switches of a Chat service. All fixes are on, except those in
// off.
type setting struct {
	userlog.Split
	// history: messages stay in the tables when all devices have them. Only with a journal.
	history bool
	// bk: the real store, on ledgers in memory. Without it a store of this test that is
	// harder to live with: it has no fence, and it can save a part of a plain write.
	bk    bool
	acks  bool          // each server has one batcher for the acks of all its users
	kafka time.Duration // that a confirmation takes; 0: 2 ms
	off   func(*userlog.Fixes)
	way   way
}

// way is how copies and ticks go to the logs, and who says that a master is still the
// master. A scenario that is about one of the ways is always played in that one.
type way string

const (
	byFlags way = ""     // as -relay and -proves say
	slowWay way = "slow" // through Kafka, and ZooKeeper says it
	fastWay way = "fast" // through the relay, and a write in BookKeeper proves it
)

func (s setting) relayed() bool { return s.way == fastWay || s.way == byFlags && *relayed }

func (s setting) proves() bool {
	return s.bk && (s.way == fastWay || s.way == byFlags && *proves)
}

func (s setting) fixes() userlog.Fixes {
	f := userlog.Fixes{TickIDs: true, LinkedWebsite: true, CopyOrder: true, BlockedTicks: true, ExpiredTicks: true, ConfirmSkips: true}
	if s.off != nil {
		s.off(&f)
	}
	return f
}

// configOf returns the settings of the actors on a server with these switches.
func configOf(s setting) actor.Config {
	return actor.Config{Inbox: 256, Idle: 5 * time.Minute, FlushDelay: 200 * time.Millisecond,
		Limits: userlog.Limits{MaxTasks: 1000, PushWait: 5 * time.Second, Split: s.Split, Fixes: s.fixes(), KeepHistory: s.history}}
}

const shardCount = 6

// world is one Chat service with everything around it.
type world struct {
	t       testing.TB
	setting setting // the switches of all servers
	store   *storetest.Memory
	look    tables // to see what is saved
	ledgers bkstore.Ledgers
	relays  []*events.Relay // of all masters there have been
	ring    *shardroute.Ring
	api     chatv1.ChatServiceClient
	servers []*server
	topics  map[string]*topicLog
	faults  *faults // nil: nothing fails
	seen    *oracle.Log
	began   time.Time
	members *access.Checker

	ctx     context.Context // ends the consumers
	stop    context.CancelFunc
	wg      sync.WaitGroup // consumers
	calls   sync.WaitGroup // of devices and producers
	metrics *metrics.Metrics

	idsMu      sync.Mutex
	ids        *rand.Rand    // for the traffic: the same for every setting; guarded by idsMu
	kafkaTakes time.Duration // for a confirmation
	writeTakes time.Duration // for a conditional write; 0: 3 to 8 ms
	reads      float64       // share of the messages that a device marks as read by itself

	mu       sync.Mutex
	rnd      *rand.Rand               // for delays and failures
	points   map[string]func(*master) // called once when something gets there
	blocked  map[[2]string]bool       // the first one has blocked the second one
	holdBack string                   // records of this topic wait in held, and calls of the relay in onHold
	held     []*kgo.Record
	onHold   []chan struct{}                   // each is closed when its call can go on
	given    map[string][][]*chatv1.AppendItem // by the relays, by the topic that would have it otherwise
	gathered map[string]bool                   // entries with the ticks of several others
	full     chan struct{}                     // what fills the relays ends when it is closed
	dropped  map[*kgo.Record]bool              // Kafka has confirmed these, and lost them
	loseNext map[string]int                    // so many of a topic will be lost
	lose     func(*device, []*chatv1.LogEntry) bool
	past     []lists       // the lists of blocks and members as they were
	staleBy  time.Duration // an answer about them can be as old as this
	versions map[string]int64
	logSeq   map[userlog.UserID]int64 // as it was saved last
	story    []event
	suspects map[string]bool // ids in complaints
	badTimes []time.Time     // when they happened, if that is known
	tearOff  int             // the next push breaks the connection after so many entries, less 1
	n        counts
	used     map[userlog.UserID]map[int64]use // journal: who got which number
	noRedis  time.Time                        // Redis has lost everything, and is filled again from then on
	noLists  time.Time                        // until then nobody can read who is in a group
	stuck    map[string]time.Time             // the writes for a user take until then
	slowAt   map[string]time.Duration         // each call to a server takes so much longer
	owned    map[userlog.UserID]int64
	epochs   map[shardroute.ShardID]int64 // the last number of each shard
	masters  map[shardroute.ShardID]*master
	old      map[shardroute.ShardID]*master // a master that was replaced and does not know it
	all      []*master
	devices  map[string]*device
	conns    map[string]*device
	groups   map[string][]string
	stays    map[string]map[string][]membership // when somebody was in a group, by group and user
	copies   map[userlog.UserID]*userlog.State  // of the slaves
	savedBy  map[got]time.Time
	readBy   map[got]bool
	sent     map[string]*message
	order    map[tick][]*message // of one sender in one chat, once Chat has said that it saved them
}

// got is a message at a person.
type got struct{ message, user string }

type counts map[string]int

func (w *world) add(what string, n int) { w.mu.Lock(); w.n[what] += n; w.mu.Unlock() }

func (w *world) between(low, high time.Duration) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return low + time.Duration(w.rnd.Int64N(int64(high-low)+1))
}

func (w *world) sleep(low, high time.Duration) { time.Sleep(w.between(low, high)) }

func (w *world) random(n int) int { w.mu.Lock(); defer w.mu.Unlock(); return w.rnd.IntN(n) }

func (w *world) set(change func()) { w.mu.Lock(); defer w.mu.Unlock(); change() }

// when calls f once, as soon as something gets to a point. The master is the one
// that does it, or nil.
func (w *world) when(point string, f func(m *master)) { w.set(func() { w.points[point] = f }) }

func (w *world) reach(point string, m *master) {
	w.mu.Lock()
	f := w.points[point]
	delete(w.points, point)
	if f != nil {
		at := ""
		if m != nil {
			at = m.at.addr
		}
		w.n["reached "+point]++
		w.noted(event{server: at, what: point, fault: "here the scenario does something"})
	}
	w.mu.Unlock()
	if f != nil {
		f(m)
	}
}

// newWorld starts a Chat service. If rare is not 0, one of so many calls to the
// world outside goes wrong, until heal.
func newWorld(t testing.TB, seed uint64, s setting, rare int) *world {
	ctx, stop := context.WithCancel(context.Background())
	w := &world{
		t: t, setting: s, store: storetest.NewMemory(time.Now), seen: oracle.New(time.Now), began: time.Now(), ctx: ctx, stop: stop, topics: map[string]*topicLog{},
		metrics: metrics.New(prometheus.NewRegistry()), kafkaTakes: 2 * time.Millisecond,
		ids: rand.New(rand.NewPCG(seed, 1)), rnd: rand.New(rand.NewPCG(seed, 2)), n: counts{},
		points: map[string]func(*master){}, blocked: map[[2]string]bool{},
		owned: map[userlog.UserID]int64{}, epochs: map[shardroute.ShardID]int64{}, masters: map[shardroute.ShardID]*master{}, old: map[shardroute.ShardID]*master{},
		devices: map[string]*device{}, conns: map[string]*device{}, groups: map[string][]string{}, stays: map[string]map[string][]membership{},
		copies: map[userlog.UserID]*userlog.State{}, savedBy: map[got]time.Time{}, readBy: map[got]bool{},
		sent: map[string]*message{}, order: map[tick][]*message{},
		dropped: map[*kgo.Record]bool{}, loseNext: map[string]int{}, versions: map[string]int64{}, logSeq: map[userlog.UserID]int64{}, suspects: map[string]bool{},
		given: map[string][][]*chatv1.AppendItem{}, gathered: map[string]bool{},
		used: map[userlog.UserID]map[int64]use{}, stuck: map[string]time.Time{}, slowAt: map[string]time.Duration{},
	}
	if s.kafka > 0 {
		w.kafkaTakes = s.kafka
	}
	if s.acks {
		w.metrics.Acks = metrics.NewAcks(prometheus.NewRegistry())
	}
	if rare > 0 {
		w.faults = &faults{w: w, rare: rare, busy: map[shardroute.ShardID]bool{}}
		w.wg.Go(w.sweeps)
	}
	w.store.Around = w.database
	w.look = w.store
	if s.bk {
		w.ledgers = bkstore.NewFake(seed, 4*time.Millisecond, w.ledgerFails)
		w.look = ranges{w}
	}
	if s.Journal {
		w.store.Applied = w.applied
		w.store.Between = w.amidLoad
	}
	var ids []shardroute.ShardID
	for i := range shardCount {
		ids = append(ids, shardID(i))
	}
	w.ring, _ = shardroute.NewRing(1, shardroute.DefaultVNodes, ids)
	checker := access.NewChecker(redis{w}, directory{w}, directory{w}, func(string, bool) {})
	w.members = checker
	for i := range serverCount {
		w.servers = append(w.servers, w.newServer(i, ids, checker))
	}
	for i, id := range ids {
		m := w.newMaster(id, 1, w.servers[i%serverCount])
		w.masters[id] = m
		w.hearOf(id, m)
	}
	w.api = w.front()
	deps := w.fanout(logs{w})
	consume(w, events.Copies(deps, &producer{w: w}, tel()))
	consume(w, events.CopyRetries(deps, tel()))
	consume(w, events.Receipts(deps))
	return w
}

func (w *world) fanout(l events.Logs) events.FanoutDeps {
	return events.FanoutDeps{Logs: l, Members: w.members, Calls: 16, Fixes: w.setting.fixes(), Settler: settler{w}, TicksTogether: w.setting.Journal,
		Metrics: w.metrics, Log: discard}
}

// end stops everything and waits for it.
func (w *world) end() {
	w.stop()
	w.wg.Wait()
	for _, r := range w.relays {
		r.Close()
	}
	for _, s := range w.servers {
		s.router.Close()
	}
	w.mu.Lock()
	masters := slices.Clone(w.all)
	w.mu.Unlock()
	for _, m := range masters {
		m.close()
	}
	w.calls.Wait()
	w.tellStory()
}

// master is one server's term as master of a shard.
type master struct {
	w        *world
	at       *server
	epoch    int64
	registry *actor.Registry
	db       database
	relay    *events.Relay // nil: Kafka gets everything

	// guarded by w.mu
	dead   bool          // crashed: no call has an effect any more
	over   bool          // knows that it is not master any more
	paused chan struct{} // closed when it goes on; nil: it runs
}

// close ends all actors of the term.
func (m *master) close() {
	m.registry.Close()
	if r, ok := m.db.(bookkeeper); ok {
		r.Close()
	}
}

var errDead = errors.New("the process is gone")

func (w *world) newMaster(id shardroute.ShardID, epoch int64, at *server) *master {
	m := &master{w: w, epoch: epoch, at: at, db: w.store}
	if w.setting.bk {
		m.db = m.newRange(id)
	}
	// ZooKeeper knows who took the last number, whatever this server thinks.
	look := func() error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.n["confirmed"]++
		if w.masters[id] != m || m.epoch != epoch {
			w.n["found out that it was replaced"]++
			return shardroute.ErrReplaced
		}
		return nil
	}
	confirm := func(ctx context.Context, asked int64) error {
		w.reach("before confirm", m)
		if asked != epoch {
			w.t.Errorf("master %d asks for %d", epoch, asked)
		}
		answer := make(chan error, 1) // room for the one that comes too late
		w.calls.Go(func() {
			answer <- outsideErr(m, func() error {
				defer w.reach("after confirm", m)
				w.sleep(time.Millisecond, 20*time.Millisecond)
				return w.faults.carryIf("zookeeper", look)
			})
		})
		select {
		case err := <-answer:
			return err
		case <-ctx.Done():
			if err := m.step(); err != nil {
				return err
			}
			return ctx.Err()
		}
	}
	tasks := events.NewTasks(&producer{w: w, m: m}, tel())
	tasks.Connect(w.fanout(at.router), at.offsets)
	if w.setting.relayed() {
		deps := w.fanout(relayLogs{at.router, m})
		deps.Members = relayMembers{w}
		m.relay = events.NewRelay(deps, tel())
		tasks.Use(m.relay)
		w.set(func() { w.relays = append(w.relays, m.relay) })
	}
	term := actor.Mastership{
		Current: func() (int64, bool) {
			w.mu.Lock()
			defer w.mu.Unlock()
			return m.epoch, !m.over
		},
		Warm:    func(u userlog.UserID) *userlog.State { return w.warm(u) },
		Confirm: confirm,
		Owns:    func(userlog.UserID, int64) bool { return true }, // the ring never changes
	}
	m.registry = actor.NewRegistry(configOf(w.setting), actor.Deps{
		Log: m, Plain: m, Hints: m, Devices: m, Routes: m, Tasks: sender{tasks, m}, Users: m, Slaves: m,
		Metrics: w.metrics, Logger: discard, Acks: at.acks,
		Proves: w.setting.proves(),
	}, term, actor.NewBudget(1<<30, w.metrics))
	w.mu.Lock()
	w.all = append(w.all, m)
	w.mu.Unlock()
	return m
}

// step runs at the start and the end of everything that a master does with the
// world outside. A paused process stops there, and a dead one gets no further.
func (m *master) step() error {
	for {
		if err := m.at.step(); err != nil {
			return err
		}
		m.w.mu.Lock()
		dead, paused := m.dead, m.paused
		m.w.mu.Unlock()
		if dead {
			return errDead
		}
		if paused == nil {
			return nil
		}
		<-paused
	}
}

func outside[T any](m *master, call func() (T, error)) (T, error) {
	var none T
	if err := m.step(); err != nil {
		return none, err
	}
	answer, err := call()
	if gone := m.step(); gone != nil {
		return none, gone
	}
	return answer, err
}

func outsideErr(m *master, call func() error) error {
	_, err := outside(m, func() (struct{}, error) { return struct{}{}, call() })
	return err
}

// The store. In the counts a claim is one read, and a conditional write if the owner
// is new or numbers are set aside. A load of the log is three reads, one of the plain
// tables four, and with the journal five.

func (m *master) Claim(ctx context.Context, u userlog.UserID, epoch int64, o actor.ClaimOptions) (userlog.Claimed, error) {
	m.w.mu.Lock()
	m.w.n["read"]++
	if m.w.owned[u] < epoch || o.Reserve > 0 {
		m.w.n["conditional"]++
		m.w.n["claim"]++
		m.w.owned[u] = max(m.w.owned[u], epoch)
	}
	m.w.mu.Unlock()
	return through(m, u.String(), []string{pointClaim}, func() (userlog.Claimed, error) { return m.db.Claim(ctx, u, epoch, o) })
}

func (m *master) Load(ctx context.Context, u userlog.UserID) (userlog.Loaded, error) {
	m.w.add("read", 3)
	return through(m, u.String(), []string{pointLoad}, func() (userlog.Loaded, error) { return m.db.Load(ctx, u) })
}

func (m *master) LoadPlain(ctx context.Context, u userlog.UserID) (userlog.PlainRows, error) {
	m.w.add("read", 4)
	if m.w.setting.Journal {
		m.w.add("read", 1)
	}
	return through(m, u.String(), []string{pointLoad}, func() (userlog.PlainRows, error) { return m.db.LoadPlain(ctx, u) })
}

func (m *master) Row(ctx context.Context, u userlog.UserID, k userlog.RowKey) (proto.Message, error) {
	m.w.add("read", 1)
	return outside(m, func() (proto.Message, error) { return m.db.Row(ctx, u, k) })
}

func (m *master) Messages(ctx context.Context, u userlog.UserID, a, b int64, limit int) ([]*chatv1.LogEntry, error) {
	m.w.add("read", 1)
	return outside(m, func() ([]*chatv1.LogEntry, error) { return m.db.Messages(ctx, u, a, b, limit) })
}

func (m *master) Entries(ctx context.Context, u userlog.UserID, a, b int64, limit int) ([]*chatv1.LogEntry, error) {
	m.w.add("read", 1)
	return outside(m, func() ([]*chatv1.LogEntry, error) { return m.db.Entries(ctx, u, a, b, limit) })
}

func (m *master) IDs(ctx context.Context, u userlog.UserID, ids []string) (map[string]*chatv1.IdRow, error) {
	m.w.add("read", 2)
	return outside(m, func() (map[string]*chatv1.IdRow, error) { return m.db.IDs(ctx, u, ids) })
}

func (m *master) Write(ctx context.Context, u userlog.UserID, epoch int64, b *userlog.Batch) error {
	rows := 1 + len(b.Puts) + len(b.Deletes)
	if b.DeleteMessagesUpTo > 0 {
		rows++
	}
	m.w.add("conditional", 1)
	m.w.add("rows, conditional", rows)
	return throughErr(m, u.String(), pointsOf(b, m.w.refills(u, b)), func() error {
		err := m.db.Write(ctx, u, epoch, b)
		if err == nil {
			m.w.set(func() { m.w.logSeq[u] = b.Static.LogSeq })
		}
		if err == nil && b.AddsTasks() && m.w.look.Hints(u) == 0 {
			// After a crash no sweep would find the user.
			m.w.t.Errorf("work is left for %s, and no hint says so", u)
		}
		return err
	})
}

// contentOf names what is most important in a batch.
func contentOf(b *userlog.Batch) string {
	what := "tasks"
	for _, r := range b.Puts {
		switch body := r.Body.(type) {
		case *chatv1.LogEntry:
			if body.GetMessage() != nil {
				return "message"
			}
			what = "ticks"
		case *chatv1.DeviceRow:
			if what == "tasks" {
				what = "ack"
			}
		}
	}
	return what
}

func (m *master) WritePlain(ctx context.Context, u userlog.UserID, w userlog.PlainWrite) error {
	rows := len(w.Entries) + len(w.Finished) + len(w.Confirmed) + len(w.Tasks) + len(w.IDs) + len(w.Burnt)
	for _, deletes := range []bool{w.DeleteEntriesTo > 0, w.DeleteTasksTo != "", w.DeleteMessagesTo > 0, w.DeleteLogTasksTo != ""} {
		if deletes {
			rows++
		}
	}
	m.w.add("ordinary", 1)
	m.w.add("rows, ordinary", rows)
	if m.w.setting.Journal {
		m.w.numbered(u, w)
	}
	names := pointsOfPlain(w, m.w.setting.Journal)
	if m.w.hasGathered(w) {
		names = append(names, pointGathered)
	}
	m.w.add("ordinary, "+names[0], 1)
	return throughErr(m, u.String(), names, func() error {
		m.w.mu.Lock()
		until := m.w.stuck[u.String()]
		m.w.mu.Unlock()
		time.Sleep(time.Until(until))
		if m.w.scatters() {
			return m.w.scatter(u, w)
		}
		return m.db.WritePlain(ctx, u, w)
	})
}

func (m *master) DropPlain(ctx context.Context, u userlog.UserID) error {
	m.w.add("ordinary", 1)
	return outsideErr(m, func() error { return m.db.DropPlain(ctx, u) })
}

func (m *master) PutHint(ctx context.Context, u userlog.UserID, epoch int64) error {
	m.w.add("ordinary", 1)
	m.w.add("ordinary, hints", 1)
	return throughErr(m, u.String(), []string{pointHint}, func() error { return m.db.PutHint(ctx, u, epoch) })
}

func (m *master) DeleteHints(ctx context.Context, u userlog.UserID, epoch int64) error {
	m.w.add("ordinary", 1)
	m.w.add("ordinary, hints", 1)
	return throughErr(m, u.String(), []string{"end of the hint"}, func() error { return m.db.DeleteHints(ctx, u, epoch) })
}

// database gives each call to the store its time, and perhaps a failure.
func (w *world) database(operation string, do func() error) error {
	switch operation {
	case "claim", "write":
		w.mu.Lock()
		takes := w.writeTakes
		w.mu.Unlock()
		time.Sleep(takes)
		w.sleep(3*time.Millisecond, 8*time.Millisecond)
	case "load", "load_plain":
		w.sleep(2*time.Millisecond, 6*time.Millisecond)
	default:
		w.sleep(time.Millisecond, 3*time.Millisecond)
	}
	if w.faults == nil {
		return do()
	}
	// The result of a read goes to the caller, so it cannot come later.
	canBeLate := slices.Contains([]string{"claim", "write", "write_plain", "drop_plain", "put_hint", "delete_hints"}, operation)
	return w.faults.carry("store", canBeLate, do)
}

// Slaves.

func (m *master) Publish(s *userlog.State, b *userlog.Batch, _ uint64) uint64 {
	w := m.w
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.faults == nil || w.rnd.IntN(10) == 0 { // the copies matter only when masters change
		return 1
	}
	old := w.copies[s.Owner()]
	if old == nil || old.Rev != b.FromRev {
		b = s.Snapshot(time.Now())
	}
	u, err := b.CacheUpdate(s.Owner())
	if err != nil {
		w.t.Error(err)
		return 1
	}
	copied, err := userlog.ApplyUpdate(old, s.Owner(), configOf(w.setting).Limits, u, time.Now())
	if err != nil {
		w.t.Error(err)
	}
	w.copies[s.Owner()] = copied
	return 1
}

// warm takes the copy that a slave has of a user.
func (w *world) warm(u userlog.UserID) *userlog.State {
	w.mu.Lock()
	defer w.mu.Unlock()
	copied := w.copies[u]
	delete(w.copies, u)
	return copied
}

// Redis and the User service. Blocks and members are in lists_test.go.

func (m *master) Routes(_ context.Context, u userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	return outside(m, func() (map[userlog.DeviceID]actor.Route, error) {
		m.w.mu.Lock()
		defer m.w.mu.Unlock()
		found := map[userlog.DeviceID]actor.Route{}
		if m.w.redisIsEmpty() {
			return found, nil
		}
		for conn, d := range m.w.conns {
			if d.user == u.String() {
				id, _ := userlog.ParseID[userlog.DeviceID](d.id)
				found[id] = actor.Route{Server: "c", Conn: conn}
			}
		}
		return found, nil
	})
}

func (m *master) Devices(_ context.Context, u userlog.UserID) ([]userlog.Listed, error) {
	return outside(m, func() (list []userlog.Listed, _ error) {
		m.w.mu.Lock()
		defer m.w.mu.Unlock()
		for _, d := range m.w.devices {
			if d.user == u.String() && !d.removed {
				list = append(list, userlog.Listed{ID: d.id, Kind: d.kind, Active: true})
			}
		}
		return list, nil
	})
}

// The router of a server that knows the ring.

type shard struct {
	w  *world
	id shardroute.ShardID
	at *server
}

func (s shard) ID() shardroute.ShardID { return s.id }

func (w *world) shardOf(u userlog.UserID) shardroute.ShardID {
	return w.ring.Owner(shardroute.SlotOf(uuid.UUID(u)))
}

func (s shard) Actors(u userlog.UserID) (*actor.Registry, bool) {
	if s.w.shardOf(u) != s.id {
		return nil, false
	}
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	// The old master does not know it for a while. Both can say that they are it.
	for _, m := range []*master{s.w.old[s.id], s.w.masters[s.id]} {
		if m != nil && m.at == s.at && !m.dead && !m.over {
			return m.registry, true
		}
	}
	return nil, false
}

// Kafka: a log for each topic. Records with the same key are in one partition.

const partitions = 64 // as many as Chat handles at the same time

type topicLog struct{ parts [partitions]*partition }

type partition struct {
	// guarded by world.mu
	records []*kgo.Record
	more    chan struct{} // closed when there are new records
	taken   int           // a consumer has read up to here
	marked  int           // handled up to here
	saved   int           // the committed offset
	stop    context.CancelFunc

	start func() // starts a consumer at the committed offset
}

func partitionOf(key []byte) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(key)
	return h.Sum32() % partitions
}

// producer is the client of one process.
type producer struct {
	w    *world
	m    *master          // nil: a consumer that sends
	last map[string]*link // by partition, guarded by w.mu
}

// link is a record on its way. The next one of its partition waits for it, and
// fails if it fails: so the order stays.
type link struct {
	over chan struct{}
	err  error // read it when over is closed
}

// Produce implements events.Producer.
func (p *producer) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	w, mine := p.w, &link{over: make(chan struct{})}
	w.mu.Lock()
	if p.last == nil {
		p.last = map[string]*link{}
	}
	key := fmt.Sprint(r.Topic, partitionOf(r.Key))
	before := p.last[key]
	p.last[key] = mine
	w.mu.Unlock()
	if before != nil {
		select {
		case <-before.over:
			before = nil
		default:
		}
	}
	w.calls.Go(func() {
		w.mu.Lock()
		takes := w.kafkaTakes
		w.mu.Unlock()
		w.sleep(takes, takes+2*time.Millisecond)
		if before != nil {
			<-before.over
			mine.err = before.err
		}
		if mine.err == nil {
			mine.err = p.write(r)
		}
		close(mine.over)
		promise(r, mine.err)
	})
}

func (p *producer) write(r *kgo.Record) error {
	names := []string{"kafka " + r.Topic, pointPublish}
	reach := func(when string) {
		for _, name := range names {
			if p.m != nil {
				p.w.reach(when+name, p.m)
			}
		}
	}
	reach("before ")
	write := func() error {
		p.w.append(r)
		reach("after ")
		return nil
	}
	if p.w.faults != nil {
		inner := write
		write = func() error { return p.w.faults.carry("kafka", true, inner) }
	}
	if p.m != nil {
		return outsideErr(p.m, write)
	}
	return write()
}

func (w *world) append(r *kgo.Record) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.n["kafka"]++
	w.n["kafka "+r.Topic]++
	r.Timestamp = time.Now()
	if w.loseNext[r.Topic] > 0 {
		w.loseNext[r.Topic]--
		w.dropped[r] = true
		w.n["forgotten by Kafka"]++
		w.noted(event{what: "kafka", fault: "loses a record of " + r.Topic})
	}
	topic := w.topics[r.Topic]
	if topic == nil {
		return // another service reads it
	}
	p := topic.parts[partitionOf(r.Key)]
	r.Partition, r.Offset = int32(partitionOf(r.Key)), int64(len(p.records))
	if w.holdBack == r.Topic { // it has a place, but Kafka does not show it there
		again := *r
		w.held = append(w.held, &again)
		return
	}
	p.records = append(p.records, r)
	close(p.more)
	p.more = make(chan struct{})
}

// consume starts a consumer for each partition of a topic.
func consume[T any](w *world, topic events.Topic[T]) {
	t := &topicLog{}
	w.set(func() { w.topics[topic.Name] = t })
	for i := range t.parts {
		p := &partition{more: make(chan struct{})}
		t.parts[i] = p
		p.start = func() {
			ctx, stop := context.WithCancel(w.ctx)
			w.mu.Lock()
			p.stop = stop
			from := p.saved
			w.mu.Unlock()
			w.wg.Go(func() { defer stop(); read(ctx, w, topic, p, from) })
		}
		p.start()
	}
}

func read[T any](ctx context.Context, w *world, topic events.Topic[T], p *partition, next int) {
	available := func(all bool) ([]*kgo.Record, chan struct{}) {
		w.mu.Lock()
		defer w.mu.Unlock()
		list := p.records[next:]
		if !all {
			list = list[:min(1, len(list))]
		}
		p.taken = max(p.taken, next+len(list))
		return list, p.more
	}
	for {
		list, more := available(false)
		for len(list) == 0 {
			select {
			case <-more:
			case <-ctx.Done():
				return
			}
			list, more = available(false)
		}
		w.sleep(2*time.Millisecond, 4*time.Millisecond) // until the consumer has it
		if topic.Collect > 0 {
			time.Sleep(topic.Collect)
			list, _ = available(true)
		}
		w.mu.Lock()
		kept := w.kept(list)
		w.mu.Unlock()
		var order []string
		byKey := map[string][]T{}
		for _, r := range kept {
			event, err := topic.Decode(r.Value)
			if err != nil {
				w.t.Error(err)
			}
			key := string(r.Key)
			if topic.Together {
				key = ""
			}
			if byKey[key] == nil {
				order = append(order, key)
			}
			byKey[key] = append(byKey[key], event)
		}
		w.reach("before the consumer of "+topic.Name, nil)
		for _, key := range order {
			for failed := 0; topic.Handle(ctx, byKey[key]) != nil; failed++ {
				select {
				case <-ctx.Done():
					return
				case <-time.After(200 * time.Millisecond << min(failed, 7)):
				}
			}
		}
		w.reach("after the consumer of "+topic.Name, nil)
		if ctx.Err() != nil {
			return
		}
		next += len(list)
		w.commit(p, next)
	}
}

// commit saves the offset within a second, like the real consumer.
func (w *world) commit(p *partition, next int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p.marked = max(p.marked, next)
	if w.faults == nil {
		p.saved = p.marked
		return
	}
	time.AfterFunc(time.Duration(w.rnd.IntN(1000))*time.Millisecond, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		p.saved = max(p.saved, next)
	})
}

// settled reports whether all records are handled.
func (w *world) settled() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, t := range w.topics {
		for _, p := range t.parts {
			if p.marked < len(p.records) {
				return false
			}
		}
	}
	return true
}

func kindOf(web bool) commonv1.DeviceKind {
	if web {
		return commonv1.DeviceKind_DEVICE_KIND_WEB
	}
	return commonv1.DeviceKind_DEVICE_KIND_PHONE
}
