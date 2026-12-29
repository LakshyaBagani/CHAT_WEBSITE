// Package simulation runs the whole Chat service in memory: the real handlers,
// router, actors and event handlers, with fakes for Cassandra, Kafka, Redis and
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
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cluster"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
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
)

// setting has the switches of a Chat service. All fixes are on, except those in
// off.
type setting struct {
	userlog.Split
	kafka time.Duration // that a confirmation takes; 0: 2 ms
	off   func(*userlog.Fixes)
}

func (s setting) fixes() userlog.Fixes {
	f := userlog.Fixes{TickIDs: true, LinkedWebsite: true, CopyOrder: true, BlockedTicks: true, ExpiredTicks: true, ConfirmSkips: true}
	if s.off != nil {
		s.off(&f)
	}
	return f
}

const shardCount = 6

// world is one Chat service with everything around it.
type world struct {
	t      testing.TB
	store  *storetest.Memory
	config actor.Config
	ring   *shardroute.Ring
	api    chatv1.ChatServiceServer
	topics map[string]*topicLog
	faults *faults // nil: nothing fails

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
	holdBack string                   // records of this topic wait in held
	held     []*kgo.Record
	tearOff  int // the next push breaks the connection after so many entries, less 1
	n        counts
	owned    map[userlog.UserID]int64
	masters  map[shardroute.ShardID]*master
	old      map[shardroute.ShardID]*master // a master that was replaced and does not know it
	all      []*master
	devices  map[string]*device
	conns    map[string]*device
	groups   map[string][]string
	copies   map[userlog.UserID]*userlog.State // of the slaves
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
	w.mu.Unlock()
	if f != nil {
		w.add("reached "+point, 1)
		f(m)
	}
}

type registrar map[string]any

func (r registrar) RegisterService(d *grpc.ServiceDesc, impl any) { r[d.ServiceName] = impl }

// newWorld starts a Chat service. If rare is not 0, one of so many calls to the
// world outside goes wrong, until heal.
func newWorld(t testing.TB, seed uint64, s setting, rare int) *world {
	ctx, stop := context.WithCancel(context.Background())
	w := &world{
		t: t, store: storetest.NewMemory(time.Now), ctx: ctx, stop: stop, topics: map[string]*topicLog{},
		config: actor.Config{Inbox: 256, Idle: 5 * time.Minute, FlushDelay: 200 * time.Millisecond,
			Limits: userlog.Limits{MaxTasks: 1000, PushWait: 5 * time.Second, Split: s.Split, Fixes: s.fixes()}},
		metrics: metrics.New(prometheus.NewRegistry()), kafkaTakes: 2 * time.Millisecond,
		ids: rand.New(rand.NewPCG(seed, 1)), rnd: rand.New(rand.NewPCG(seed, 2)), n: counts{},
		points: map[string]func(*master){}, blocked: map[[2]string]bool{},
		owned: map[userlog.UserID]int64{}, masters: map[shardroute.ShardID]*master{}, old: map[shardroute.ShardID]*master{},
		devices: map[string]*device{}, conns: map[string]*device{}, groups: map[string][]string{},
		copies: map[userlog.UserID]*userlog.State{}, savedBy: map[got]time.Time{}, readBy: map[got]bool{},
		sent: map[string]*message{}, order: map[tick][]*message{},
	}
	if s.kafka > 0 {
		w.kafkaTakes = s.kafka
	}
	if rare > 0 {
		w.faults = &faults{w: w, rare: rare, busy: map[shardroute.ShardID]bool{}}
		w.wg.Go(w.sweeps)
	}
	w.store.Around = w.database
	var parts []cluster.Shard
	var ids []shardroute.ShardID
	for i := range shardCount {
		id := shardroute.ShardID(fmt.Sprintf("s%d", i))
		ids, parts = append(ids, id), append(parts, shard{w, id})
	}
	w.ring, _ = shardroute.NewRing(1, shardroute.DefaultVNodes, ids)
	for _, id := range ids {
		w.masters[id] = w.newMaster(id, 1)
	}
	noTrace := func(context.Context) map[string]string { return nil }
	router := cluster.NewRouter("self", parts, noTable{}, nil, noTrace)
	checker := access.NewChecker(w, nil, nil, func(string, bool) {})
	r := registrar{}
	grpcapi.Register(r, grpcapi.Deps{Router: router, Access: checker, Trace: noTrace, Metrics: w.metrics, Log: discard})
	w.api = r["chat.v1.ChatService"].(chatv1.ChatServiceServer)
	deps := events.FanoutDeps{Logs: logs{w, router}, Members: checker, Calls: 16, Fixes: s.fixes(), Metrics: w.metrics, Log: discard}
	consume(w, events.Copies(deps, &producer{w: w}, tel()))
	consume(w, events.CopyRetries(deps, tel()))
	consume(w, events.Receipts(deps))
	return w
}

// end stops everything and waits for it.
func (w *world) end() {
	w.stop()
	w.wg.Wait()
	w.mu.Lock()
	masters := slices.Clone(w.all)
	w.mu.Unlock()
	for _, m := range masters {
		m.registry.Close()
	}
	w.calls.Wait()
}

// master is one server's term as master of a shard.
type master struct {
	w        *world
	epoch    int64
	registry *actor.Registry

	// guarded by w.mu
	dead   bool          // crashed: no call has an effect any more
	over   bool          // knows that it is not master any more
	paused chan struct{} // closed when it goes on; nil: it runs
}

var errDead = errors.New("the process is gone")

func (w *world) newMaster(id shardroute.ShardID, epoch int64) *master {
	m := &master{w: w, epoch: epoch}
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
	confirm := func(_ context.Context, asked int64) error {
		return outsideErr(m, func() error {
			w.sleep(time.Millisecond, 20*time.Millisecond)
			if asked != epoch {
				w.t.Errorf("master %d asks for %d", epoch, asked)
			}
			if w.faults == nil {
				return look()
			}
			return w.faults.carry("zookeeper", false, look)
		})
	}
	m.registry = actor.NewRegistry(w.config, actor.Deps{
		Log: m, Plain: m, Hints: m, Devices: m, Routes: m, Tasks: events.NewTasks(&producer{w: w, m: m}, tel()), Users: m, Slaves: m,
		Metrics: w.metrics, Logger: discard,
	}, actor.Mastership{
		Current: func() (int64, bool) {
			w.mu.Lock()
			defer w.mu.Unlock()
			return m.epoch, !m.over
		},
		Warm:    w.warm,
		Confirm: confirm,
		Owns:    func(userlog.UserID, int64) bool { return true }, // the ring never changes
	}, actor.NewBudget(1<<30, w.metrics))
	w.mu.Lock()
	w.all = append(w.all, m)
	w.mu.Unlock()
	return m
}

// step runs at the start and the end of everything that a master does with the
// world outside. A paused process stops there, and a dead one gets no further.
func (m *master) step() error {
	for {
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

// Cassandra. A claim is one SERIAL read, and a conditional write if the owner is
// new. Each of the two loads is three reads.

func (m *master) Claim(ctx context.Context, u userlog.UserID, epoch int64) (userlog.Static, error) {
	m.w.mu.Lock()
	m.w.n["read"]++
	if m.w.owned[u] < epoch {
		m.w.n["conditional"]++
		m.w.n["claim"]++
		m.w.owned[u] = epoch
	}
	m.w.mu.Unlock()
	return outside(m, func() (userlog.Static, error) { return m.w.store.Claim(ctx, u, epoch) })
}

func (m *master) Load(ctx context.Context, u userlog.UserID) (userlog.Loaded, error) {
	m.w.add("read", 3)
	return outside(m, func() (userlog.Loaded, error) { return m.w.store.Load(ctx, u) })
}

func (m *master) LoadPlain(ctx context.Context, u userlog.UserID) (userlog.PlainRows, error) {
	m.w.add("read", 3)
	return outside(m, func() (userlog.PlainRows, error) { return m.w.store.LoadPlain(ctx, u) })
}

func (m *master) Row(ctx context.Context, u userlog.UserID, k userlog.RowKey) (proto.Message, error) {
	m.w.add("read", 1)
	return outside(m, func() (proto.Message, error) { return m.w.store.Row(ctx, u, k) })
}

func (m *master) Messages(ctx context.Context, u userlog.UserID, a, b int64, limit int) ([]*chatv1.LogEntry, error) {
	m.w.add("read", 1)
	return outside(m, func() ([]*chatv1.LogEntry, error) { return m.w.store.Messages(ctx, u, a, b, limit) })
}

func (m *master) Ticks(ctx context.Context, u userlog.UserID, a, b int64, limit int) ([]*chatv1.LogEntry, error) {
	m.w.add("read", 1)
	return outside(m, func() ([]*chatv1.LogEntry, error) { return m.w.store.Ticks(ctx, u, a, b, limit) })
}

func (m *master) Write(ctx context.Context, u userlog.UserID, epoch int64, b *userlog.Batch) error {
	what := contentOf(b)
	m.w.reach("before "+what, m)
	rows := 1 + len(b.Puts) + len(b.Deletes)
	if b.DeleteMessagesUpTo > 0 {
		rows++
	}
	m.w.add("conditional", 1)
	m.w.add("rows, conditional", rows)
	return outsideErr(m, func() error {
		defer m.w.reach("after "+what, m)
		return m.w.store.Write(ctx, u, epoch, b)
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
	rows := len(w.Receipts) + len(w.Finished) + len(w.Confirmed)
	if w.DeleteReceiptsTo > 0 {
		rows++
	}
	m.w.add("ordinary", 1)
	m.w.add("rows, ordinary", rows)
	what := "progress"
	switch {
	case len(w.Receipts) > 0:
		what = "ticks"
	case len(w.Finished) > 0:
		what = "tasks"
	}
	m.w.add("ordinary, "+what, 1)
	m.w.reach("before "+what, m)
	return outsideErr(m, func() error {
		defer m.w.reach("after "+what, m)
		return m.w.store.WritePlain(ctx, u, w)
	})
}

func (m *master) DropPlain(ctx context.Context, u userlog.UserID) error {
	m.w.add("ordinary", 1)
	return outsideErr(m, func() error { return m.w.store.DropPlain(ctx, u) })
}

func (m *master) PutHint(ctx context.Context, u userlog.UserID, epoch int64) error {
	m.w.add("ordinary", 1)
	m.w.add("ordinary, hints", 1)
	return outsideErr(m, func() error { return m.w.store.PutHint(ctx, u, epoch) })
}

func (m *master) DeleteHints(ctx context.Context, u userlog.UserID, epoch int64) error {
	m.w.add("ordinary", 1)
	m.w.add("ordinary, hints", 1)
	return outsideErr(m, func() error { return m.w.store.DeleteHints(ctx, u, epoch) })
}

// database gives each call to Cassandra its time, and perhaps a failure.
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
	return w.faults.carry("cassandra", canBeLate, do)
}

// Slaves.

func (w *world) warm(u userlog.UserID) *userlog.State {
	w.mu.Lock()
	defer w.mu.Unlock()
	copied := w.copies[u]
	delete(w.copies, u)
	return copied
}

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
	copied, err := userlog.ApplyUpdate(old, s.Owner(), w.config.Limits, u, time.Now())
	if err != nil {
		w.t.Error(err)
	}
	w.copies[s.Owner()] = copied
	return 1
}

// Redis and the User service.

func (w *world) Pair(_ context.Context, one, other string) (a, b access.UserAcl, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	acl := func(u, other string) access.UserAcl {
		return access.UserAcl{Known: true, Active: true, Blocked: w.blocked[[2]string{u, other}]}
	}
	return acl(one, other), acl(other, one), nil
}

func (w *world) Members(ctx context.Context, group string, _ []string) (access.GroupAcl, error) {
	return w.AllMembers(ctx, group)
}

func (w *world) AllMembers(_ context.Context, group string) (access.GroupAcl, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	g := access.GroupAcl{Known: true, Version: 1, Roles: map[string]access.Role{}}
	for _, u := range w.groups[group] {
		g.Roles[u] = access.Member
	}
	return g, nil
}

func (m *master) Routes(_ context.Context, u userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	return outside(m, func() (map[userlog.DeviceID]actor.Route, error) {
		m.w.mu.Lock()
		defer m.w.mu.Unlock()
		found := map[userlog.DeviceID]actor.Route{}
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
	if old := s.w.old[s.id]; old != nil && s.w.rnd.IntN(3) == 0 {
		return old.registry, true // the caller has not heard of the new master
	}
	m := s.w.masters[s.id]
	if m == nil || m.dead {
		return nil, false
	}
	return m.registry, true
}

type noTable struct{}

func (noTable) Table() *shardroute.Table { return &shardroute.Table{} }

type logs struct {
	w      *world
	router *cluster.Router
}

func (l logs) Append(ctx context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult {
	return l.router.Append(ctx, items)
}

func (l logs) ShardOf(user string) (shardroute.ShardID, bool) {
	return l.w.ring.Owner(shardroute.SlotOf(uuid.MustParse(user))), true
}

// Kafka: a log for each topic. Records with the same key are in one partition.

const partitions = 64 // as many as Chat handles at the same time

type topicLog struct{ parts [partitions]*partition }

type partition struct {
	// guarded by world.mu
	records []*kgo.Record
	more    chan struct{} // closed when there are new records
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
	if p.m != nil {
		p.w.reach("before kafka "+r.Topic, p.m)
	}
	write := func() error {
		p.w.append(r)
		if p.m != nil {
			p.w.reach("after kafka "+r.Topic, p.m)
		}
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
	if w.holdBack == r.Topic {
		w.held = append(w.held, r)
		return
	}
	topic := w.topics[r.Topic]
	if topic == nil {
		return // another service reads it
	}
	p := topic.parts[partitionOf(r.Key)]
	p.records = append(p.records, r)
	close(p.more)
	p.more = make(chan struct{})
}

// consume starts a consumer for each partition of a topic.
func consume[T any](w *world, topic events.Topic[T]) {
	t := &topicLog{}
	w.topics[topic.Name] = t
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
	available := func() ([]*kgo.Record, chan struct{}) {
		w.mu.Lock()
		defer w.mu.Unlock()
		return p.records[next:], p.more
	}
	for {
		list, more := available()
		for len(list) == 0 {
			select {
			case <-more:
			case <-ctx.Done():
				return
			}
			list, more = available()
		}
		w.sleep(2*time.Millisecond, 4*time.Millisecond) // until the consumer has it
		if topic.Collect > 0 {
			time.Sleep(topic.Collect)
			list, _ = available()
		} else {
			list = list[:1]
		}
		var order []string
		byKey := map[string][]T{}
		for _, r := range list {
			event, err := topic.Decode(r.Value)
			if err != nil {
				w.t.Error(err)
			}
			key := string(r.Key)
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
