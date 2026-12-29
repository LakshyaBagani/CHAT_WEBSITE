// Package golden compares what the Chat service does with a recording. A fixed
// script runs against the whole service: the real handlers, router, actors, event
// handlers and the real store, with fakes for Cassandra's server, Kafka, Redis and
// the devices. Every statement, record, push and answer is written down.
//
// The recording was made with the code from before the ordinary writes. As long
// as the test passes, a service whose switches are off does exactly the same.
package golden

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cassandra"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cluster"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/shard"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// How long everything takes. No two things that meet at one user take the same
// time, so their order is always the same. For the same reason the database is a
// little slower for each user than for the one before.
const (
	writeTakes    = 5 * time.Millisecond
	loadTakes     = 3 * time.Millisecond
	messagesTake  = 2 * time.Millisecond
	rowTakes      = time.Millisecond
	pushTakes     = 700 * time.Microsecond
	routesTake    = 300 * time.Microsecond
	kafkaTakes    = 2 * time.Millisecond
	consumerTakes = 900 * time.Microsecond
	noAnswer      = time.Second // the store's limit for a write
	slower        = 7 * time.Microsecond
)

// outside runs calls outside the bubble, one after the other. The time stands
// still meanwhile.
type outside struct {
	work chan func()
	done chan struct{}
}

func newOutside(t *testing.T) *outside {
	o := &outside{make(chan func()), make(chan struct{})}
	var wg sync.WaitGroup
	wg.Go(func() {
		for f := range o.work {
			f()
			o.done <- struct{}{}
		}
	})
	t.Cleanup(func() { close(o.work); wg.Wait() })
	return o
}

func (o *outside) do(f func()) { o.work <- f; <-o.done }

// environment is made outside the bubble.
type environment struct {
	names    *names
	out      *outside
	cql      *cqlServer
	db       *cassandra.Store
	tel      *telemetry.Telemetry
	metrics  *metrics.Metrics
	gatherer prometheus.Gatherer
}

type note struct {
	at        time.Duration
	who, text string
}

// world is one Chat service with everything around it.
type world struct {
	environment
	t        testing.TB
	log      *slog.Logger
	config   actor.Config
	budget   *actor.Budget
	router   *cluster.Router
	api      chatv1.ChatServiceServer
	produced chan produced

	ctx   context.Context // ends the consumers
	stop  context.CancelFunc
	wg    sync.WaitGroup // consumers
	calls sync.WaitGroup // of the devices

	recording strings.Builder
	counted   map[string]string // metrics as they were written last

	mu      sync.Mutex
	notes   []note
	master  *master
	all     []*master
	copies  map[userlog.UserID]*userlog.State // of the slave
	devices map[string]*device
	conns   map[string]*device
	topics  map[string]func(*kgo.Record)
	faults  map[string][]fault
	blocked map[[2]string]bool
	gone    map[string]bool // deleted accounts
	groups  map[string]*access.GroupAcl
	listed  map[string][]userlog.Listed // by user id; missing: User does not answer
	savedAt map[string]int64            // of the messages, by name
}

// fault is what goes wrong with one call.
type fault struct {
	takes  time.Duration // until the caller gets an error
	effect time.Duration // when the call has its effect all the same; 0: at once; -1: never
	during func()        // happens during the call; then nothing goes wrong with it
}

var errFault = errors.New("no answer")

func (w *world) since() time.Duration { return time.Since(w.names.start) }

// note adds lines to the recording.
func (w *world) note(who string, lines ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.notes = append(w.notes, note{w.since(), who, strings.Join(lines, "\n    ")})
}

// step runs a part of the script and writes down what happened. Notes of the same
// moment are sorted: what happens to different users at once has no order.
func (w *world) step(title string, do func()) { w.part(title, 3*time.Second, usual, do) }

// long is a step with so many notes that only their sums are kept.
func (w *world) long(title string, do func()) { w.part(title, 3*time.Second, brief, do) }

// fuzzy is a step in which the service waits for a random time. Its notes have no
// times. They are sorted by user, and those of one user are in their order.
func (w *world) fuzzy(title string, do func()) {
	w.names.beginFuzzy(time.Now())
	w.part(title, 6*time.Minute, random, do)        // so all actors stop
	time.Sleep(time.Minute - w.since()%time.Minute) // the random part is over
	synctest.Wait()
	w.names.endFuzzy(time.Now())
}

// style is how a part is written down.
type style int

const (
	usual style = iota
	brief
	random
)

func (w *world) part(title string, settle time.Duration, as style, do func()) {
	from := w.since()
	do()
	time.Sleep(settle)
	synctest.Wait()
	if w.t.Failed() { // the rest would only repeat it
		w.end()
		w.t.FailNow()
	}
	w.mu.Lock()
	notes := w.notes
	w.notes = nil
	w.mu.Unlock()
	slices.SortStableFunc(notes, func(a, b note) int {
		return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.who, b.who), cmp.Compare(a.text, b.text))
	})
	if as == random {
		fmt.Fprintf(&w.recording, "\n== %s (random waits)\n", title)
		slices.SortStableFunc(notes, func(a, b note) int { return strings.Compare(a.who, b.who) })
	} else {
		fmt.Fprintf(&w.recording, "\n== %s, from %s\n", title, sinceStart(from))
	}
	lines := make([]string, len(notes))
	for i, n := range notes {
		at := sinceStart(n.at - from)
		if as == random {
			at = "~"
		}
		lines[i] = fmt.Sprintf("%s %s: %s\n", at, n.who, w.names.replace(n.text))
	}
	if as == brief && !*full {
		const chunk = 100
		for i := 0; i < len(lines); i += chunk {
			some := lines[i:min(i+chunk, len(lines))]
			first, _, _ := strings.Cut(some[0], "\n")
			fmt.Fprintf(&w.recording, "%d notes%s, the first is %.100s\n", len(some), w.names.sum([]byte(strings.Join(some, ""))), first)
		}
	} else {
		w.recording.WriteString(strings.Join(lines, ""))
	}
	w.count(as == random)
}

// count writes the metrics that have changed. Those about Cassandra measure the
// time outside the bubble.
func (w *world) count(fuzzy bool) {
	families, err := w.gatherer.Gather()
	if err != nil {
		w.t.Error(err)
	}
	for _, f := range families {
		if strings.HasPrefix(f.GetName(), "chat_cassandra_") {
			continue
		}
		for _, m := range f.GetMetric() {
			name := f.GetName()
			for _, l := range m.GetLabel() {
				name += fmt.Sprintf("{%s=%s}", l.GetName(), l.GetValue())
			}
			value := fmt.Sprint(m.GetCounter().GetValue() + m.GetGauge().GetValue())
			if h := m.GetHistogram(); h != nil {
				value = fmt.Sprintf("%d with sum %.4f", h.GetSampleCount(), h.GetSampleSum())
				if fuzzy && strings.HasSuffix(name, "_seconds") {
					value = fmt.Sprint(h.GetSampleCount())
				}
			}
			if w.counted[name] != value {
				w.counted[name] = value
				fmt.Fprintf(&w.recording, "metric %s %s\n", name, value)
			}
		}
	}
}

type registrar map[string]any

func (r registrar) RegisterService(d *grpc.ServiceDesc, impl any) { r[d.ServiceName] = impl }

const theShard = shardroute.ShardID("s0")

// newWorld starts a Chat service with one shard.
func newWorld(t testing.TB, e environment) *world {
	ctx, stop := context.WithCancel(context.Background())
	w := &world{
		environment: e, t: t, ctx: ctx, stop: stop, produced: make(chan produced, 10_000), counted: map[string]string{},
		config: actor.Config{Inbox: 256, Idle: 5 * time.Minute, FlushDelay: 200 * time.Millisecond,
			Limits: userlog.Limits{MaxTasks: 1000, PushWait: 5 * time.Second}},
		budget: actor.NewBudget(128<<20, e.metrics),
		copies: map[userlog.UserID]*userlog.State{}, devices: map[string]*device{}, conns: map[string]*device{},
		topics: map[string]func(*kgo.Record){}, faults: map[string][]fault{}, blocked: map[[2]string]bool{}, gone: map[string]bool{},
		groups: map[string]*access.GroupAcl{}, listed: map[string][]userlog.Listed{}, savedAt: map[string]int64{},
	}
	w.log = slog.New(logHandler{w: w})
	w.newMaster(1, nil)
	trace := func(context.Context) map[string]string {
		return map[string]string{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}
	}
	w.router = cluster.NewRouter("self", []cluster.Shard{onlyShard{w}}, noTable{}, nil, trace)
	checker := access.NewChecker(redis{w}, nil, nil, func(string, bool) {})
	r := registrar{}
	grpcapi.Register(r, grpcapi.Deps{Router: w.router, Access: checker, Trace: trace, Metrics: w.metrics, Log: w.log})
	w.api = r["chat.v1.ChatService"].(chatv1.ChatServiceServer)
	deps := fanoutDeps(events.FanoutDeps{Logs: logs{w}, Members: checker, Calls: 16, Metrics: w.metrics, Log: w.log})
	consume(w, events.Copies(deps, producer{w}, w.tel))
	consume(w, events.CopyRetries(deps, w.tel))
	consume(w, events.Receipts(deps))
	consume(w, events.Groups(deps))
	consume(w, events.Users(w.router))
	w.wg.Go(w.kafka)
	return w
}

// end stops everything and waits for it.
func (w *world) end() {
	w.mu.Lock()
	masters := slices.Clone(w.all)
	w.mu.Unlock()
	for _, m := range masters {
		m.registry.Close()
		m.hub.Close()
	}
	w.calls.Wait()
	w.stop()
	w.wg.Wait()
}

type onlyShard struct{ w *world }

func (s onlyShard) ID() shardroute.ShardID { return theShard }

func (s onlyShard) Actors(userlog.UserID) (*actor.Registry, bool) {
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	if s.w.master == nil {
		return nil, false
	}
	return s.w.master.registry, true
}

type noTable struct{}

func (noTable) Table() *shardroute.Table { return &shardroute.Table{} }

type logs struct{ w *world }

func (l logs) Append(ctx context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult {
	return l.w.router.Append(ctx, items)
}

func (logs) ShardOf(string) (shardroute.ShardID, bool) { return theShard, true }

// logHandler writes the log lines into the recording.
type logHandler struct {
	w     *world
	attrs string
}

func (logHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h logHandler) WithAttrs(list []slog.Attr) slog.Handler {
	for _, a := range list {
		h.attrs += fmt.Sprintf(" %s=%v", a.Key, a.Value)
	}
	return h
}

func (h logHandler) WithGroup(string) slog.Handler { return h }

func (h logHandler) Handle(_ context.Context, r slog.Record) error {
	text := fmt.Sprintf("log %s %q%s", r.Level, r.Message, h.attrs)
	r.Attrs(func(a slog.Attr) bool { text += fmt.Sprintf(" %s=%v", a.Key, a.Value); return true })
	who := "the server"
	if _, user, ok := strings.Cut(h.attrs, " user_id="); ok {
		who = h.w.names.replace(user)
	}
	h.w.note(who, text)
	return nil
}

// master is one server's term as master of the shard.
type master struct {
	w        *world
	epoch    int64
	registry *actor.Registry
	hub      *shard.Hub
	over     atomic.Bool // it knows that it is not master any more
	warm     map[userlog.UserID]*userlog.State
}

// newMaster starts a term. warm are the copies that this server had as a slave.
func (w *world) newMaster(epoch int64, warm map[userlog.UserID]*userlog.State) *master {
	m := &master{w: w, epoch: epoch, hub: shard.NewHub(w.log), warm: warm}
	m.registry = actor.NewRegistry(w.config, actorDeps(w, actor.Deps{
		Log: store{m}, Hints: store{m}, Devices: m, Routes: m, Tasks: events.NewTasks(producer{w}, w.tel), Users: m, Slaves: m.hub,
		Metrics: w.metrics, Logger: w.log,
	}), actor.Mastership{
		Current: func() (int64, bool) { return epoch, !m.over.Load() },
		Warm: func(u userlog.UserID) *userlog.State {
			w.mu.Lock()
			defer w.mu.Unlock()
			state := m.warm[u]
			delete(m.warm, u)
			return state
		},
	}, w.budget)
	slave := m.hub.Join()
	w.wg.Go(func() {
		for {
			select {
			case u := <-slave.Updates:
				w.follow(u)
			case <-slave.Gone:
				return
			}
		}
	})
	w.mu.Lock()
	defer w.mu.Unlock()
	w.master, w.all, w.copies = m, append(w.all, m), map[userlog.UserID]*userlog.State{}
	return m
}

// leave ends the term once this server knows that it is not the master any more.
func (m *master) leave() {
	m.over.Store(true)
	m.hub.Close()
	m.registry.Close()
}

// takeover makes another server the master. The old one is told by the script.
func (w *world) takeover(warm bool) (old *master) {
	synctest.Wait()
	w.mu.Lock()
	old, copies := w.master, w.copies
	w.mu.Unlock()
	if !warm {
		copies = nil
	}
	w.newMaster(old.epoch+1, copies)
	return old
}

// follow does what a slave does with an update.
func (w *world) follow(u *chatv1.CacheUpdate) {
	lines := []string{fmt.Sprintf("the slaves get %d to %d, static %s, delete up to %d", u.FromRev, u.ToRev, w.names.text(u.Static), u.DeleteMessagesUpTo)}
	for _, r := range u.Puts {
		lines = append(lines, fmt.Sprintf("  %s %s %s", r.Key.Kind, r.Key.SortKey, w.names.body(r.Key.Kind, r.Body)))
	}
	slices.Sort(lines[1:])
	for _, k := range u.Deletes {
		lines = append(lines, fmt.Sprintf("  without %s %s", k.Kind, k.SortKey))
	}
	slices.Sort(lines[1+len(u.Puts):])
	id, err := userlog.ParseID[userlog.UserID](u.UserId)
	if err != nil {
		w.t.Error(err)
	}
	w.note(w.names.replace(u.UserId), lines...)
	w.mu.Lock()
	defer w.mu.Unlock()
	state, err := userlog.ApplyUpdate(w.copies[id], id, w.config.Limits, u, time.Now())
	if err != nil {
		w.t.Error(err)
	}
	if delete(w.copies, id); state != nil {
		w.copies[id] = state
	}
}

// sweep looks for users with unfinished work, like the master does each minute.
func (w *world) sweep() {
	w.mu.Lock()
	m := w.master
	w.mu.Unlock()
	for _, name := range people {
		slot := shardroute.SlotOf(uuid.MustParse(w.names.id(name)))
		var hinted []userlog.UserID
		err := w.query("sweep", "hints", rowTakes, func(ctx context.Context) error {
			return w.db.Hinted(ctx, slot, func(u userlog.UserID) { hinted = append(hinted, u) })
		})
		if err != nil {
			w.t.Error(err)
		}
		for _, u := range hinted {
			if !m.registry.Has(u) {
				m.registry.Tell(u, actor.Wake{})
			}
		}
	}
}

// store carries a master's calls to the real store, outside the bubble.
type store struct{ m *master }

// query makes one call, with the fault that the script has planned.
func (w *world) query(who, operation string, takes time.Duration, do func(context.Context) error) error {
	key := who + " " + operation
	takes += time.Duration(slices.Index(people, who)+1) * slower
	if w.names.isFuzzy() {
		takes /= 1000 // so nothing is still going on when the next random wait ends
	}
	w.mu.Lock()
	var f *fault
	if list := w.faults[key]; len(list) > 0 {
		f, w.faults[key] = &list[0], list[1:]
	}
	w.mu.Unlock()
	if f != nil && f.during != nil {
		w.calls.Go(f.during)
		f = nil
	}
	if f == nil {
		time.Sleep(takes)
		return w.run(who, operation, do)
	}
	if f.effect >= 0 {
		w.calls.Go(func() {
			time.Sleep(takes + f.effect)
			_ = w.run(who, operation+", whose answer is lost", do)
		})
	}
	time.Sleep(f.takes)
	w.note(who, operation+" gets no answer")
	return errFault
}

func (w *world) run(who, operation string, do func(context.Context) error) (err error) {
	var seen []string
	now := time.Now()
	w.out.do(func() {
		w.cql.begin(now)
		err = do(context.Background())
		seen = w.cql.end()
	})
	head := operation
	if err != nil {
		head += ": " + err.Error()
	}
	w.note(who, append([]string{head}, seen...)...)
	return err
}

func (w *world) fail(who, operation string, f ...fault) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.faults[who+" "+operation] = append(w.faults[who+" "+operation], f...)
}

// unknown is how the store reports a write without an answer.
func unknown(operation string, err error) error {
	if errors.Is(err, errFault) {
		return fmt.Errorf("cassandra: %s: %w: %w", operation, actor.ErrUnknown, err)
	}
	return err
}

func (s store) name(u userlog.UserID) string { return s.m.w.names.replace(u.String()) }

func (s store) Claim(_ context.Context, u userlog.UserID, epoch int64) (st userlog.Static, err error) {
	err = s.m.w.query(s.name(u), "claim", writeTakes, func(ctx context.Context) (err error) {
		st, err = s.m.w.db.Claim(ctx, u, epoch)
		return err
	})
	return st, unknown("claim", err)
}

func (s store) Load(_ context.Context, u userlog.UserID) (l userlog.Loaded, err error) {
	err = s.m.w.query(s.name(u), "load", loadTakes, func(ctx context.Context) (err error) {
		l, err = s.m.w.db.Load(ctx, u)
		return err
	})
	return l, err
}

func (s store) Row(_ context.Context, u userlog.UserID, key userlog.RowKey) (row proto.Message, err error) {
	err = s.m.w.query(s.name(u), "row", rowTakes, func(ctx context.Context) (err error) {
		row, err = s.m.w.db.Row(ctx, u, key)
		return err
	})
	return row, err
}

func (s store) Messages(_ context.Context, u userlog.UserID, after, upTo int64, limit int) (list []*chatv1.LogEntry, err error) {
	err = s.m.w.query(s.name(u), "messages", messagesTake, func(ctx context.Context) (err error) {
		list, err = s.m.w.db.Messages(ctx, u, after, upTo, limit)
		return err
	})
	return list, err
}

func (s store) Write(_ context.Context, u userlog.UserID, epoch int64, b *userlog.Batch) error {
	return unknown("write", s.m.w.query(s.name(u), "write", writeTakes, func(ctx context.Context) error {
		return s.m.w.db.Write(ctx, u, epoch, b)
	}))
}

func (s store) PutHint(_ context.Context, u userlog.UserID, epoch int64) error {
	return s.m.w.query(s.name(u), "put hint", rowTakes, func(ctx context.Context) error { return s.m.w.db.PutHint(ctx, u, epoch) })
}

func (s store) DeleteHints(_ context.Context, u userlog.UserID, epoch int64) error {
	return s.m.w.query(s.name(u), "delete hints", rowTakes, func(ctx context.Context) error { return s.m.w.db.DeleteHints(ctx, u, epoch) })
}

// redis has the lists of the User and Group services.
type redis struct{ w *world }

func (r redis) Pair(_ context.Context, a, b string) (ofA, ofB access.UserAcl, err error) {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()
	return r.about(a, b), r.about(b, a), nil
}

func (r redis) about(user, other string) access.UserAcl {
	return access.UserAcl{Known: true, Active: !r.w.gone[user], Blocked: r.w.blocked[[2]string{user, other}]}
}

func (r redis) Members(ctx context.Context, group string, _ []string) (access.GroupAcl, error) {
	return r.AllMembers(ctx, group)
}

func (r redis) AllMembers(_ context.Context, group string) (access.GroupAcl, error) {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()
	g := r.w.groups[group]
	if g == nil {
		return access.GroupAcl{}, access.ErrNotFound
	}
	copied := *g
	copied.Roles = maps.Clone(g.Roles)
	return copied, nil
}

// Devices implements actor.DeviceLister.
func (m *master) Devices(_ context.Context, u userlog.UserID) ([]userlog.Listed, error) {
	time.Sleep(rowTakes)
	m.w.mu.Lock()
	list, known := m.w.listed[u.String()]
	m.w.mu.Unlock()
	if !known {
		m.w.note(m.w.names.replace(u.String()), "asks User for the devices, without an answer")
		return nil, errors.New("user does not answer")
	}
	m.w.note(m.w.names.replace(u.String()), fmt.Sprintf("asks User for the devices -> %v", list))
	return list, nil
}

// Routes implements actor.RouteSource.
func (m *master) Routes(_ context.Context, u userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	time.Sleep(routesTake)
	found := map[userlog.DeviceID]actor.Route{}
	var text []string
	m.w.mu.Lock()
	for conn, d := range m.w.conns {
		if d.user == u.String() {
			id, _ := userlog.ParseID[userlog.DeviceID](d.id)
			found[id] = actor.Route{Server: "conn:9000", Conn: conn}
			text = append(text, d.name)
		}
	}
	m.w.mu.Unlock()
	slices.Sort(text)
	m.w.note(m.w.names.replace(u.String()), fmt.Sprintf("looks for connections -> %v", text))
	return found, nil
}

// produced is a record on its way to Kafka.
type produced struct {
	record  *kgo.Record
	due     time.Time
	promise func(*kgo.Record, error)
}

type producer struct{ w *world }

// Produce implements events.Producer.
func (p producer) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	p.w.produced <- produced{r, time.Now().Add(kafkaTakes), promise}
}

// kafka takes the records in order and gives them to the consumers.
func (w *world) kafka() {
	for {
		select {
		case p := <-w.produced:
			time.Sleep(time.Until(p.due))
			who := w.names.replace(string(p.record.Key))
			var headers []string
			for _, h := range p.record.Headers {
				headers = append(headers, h.Key)
			}
			w.mu.Lock()
			key := "kafka " + p.record.Topic
			failed := len(w.faults[key]) > 0
			if failed {
				w.faults[key] = w.faults[key][1:]
			}
			deliver := w.topics[p.record.Topic]
			w.mu.Unlock()
			if failed {
				w.note(who, "kafka does not take a record for "+p.record.Topic)
				p.promise(p.record, errFault)
				continue
			}
			w.note(who, fmt.Sprintf("kafka %s %v %s%s", p.record.Topic, headers, w.event(p.record), w.names.sum(p.record.Value)))
			if p.promise != nil {
				p.promise(p.record, nil)
			}
			if deliver != nil {
				deliver(p.record)
			}
		case <-w.ctx.Done():
			return
		}
	}
}

func (w *world) event(r *kgo.Record) string {
	m := newEvent(r.Topic)
	if err := proto.Unmarshal(r.Value, m); err != nil {
		w.t.Error(err)
	}
	return w.names.text(m)
}

// consume handles the records of one topic: those with the same key in order.
func consume[T any](w *world, topic events.Topic[T]) {
	lanes := map[string]chan *kgo.Record{} // only the goroutine of kafka uses it
	w.topics[topic.Name] = func(r *kgo.Record) {
		lane := lanes[string(r.Key)]
		if lane == nil {
			lane = make(chan *kgo.Record, 10_000)
			lanes[string(r.Key)] = lane
			w.wg.Go(func() { handle(w, topic, lane) })
		}
		lane <- r
	}
}

func handle[T any](w *world, topic events.Topic[T], lane <-chan *kgo.Record) {
	for {
		var list []T
		add := func(r *kgo.Record) {
			event, err := topic.Decode(r.Value)
			if err != nil {
				w.note(w.names.replace(string(r.Key)), topic.Name+" cannot be read: "+err.Error())
				return
			}
			list = append(list, event)
		}
		var key string
		select {
		case r := <-lane:
			time.Sleep(consumerTakes)
			key = w.names.replace(string(r.Key))
			add(r)
		case <-w.ctx.Done():
			return
		}
		if topic.Collect > 0 {
			time.Sleep(topic.Collect)
			for len(lane) > 0 {
				add(<-lane)
			}
		}
		if len(list) == 0 {
			continue
		}
		for try := 1; ; try++ {
			err := topic.Handle(w.ctx, list)
			w.note(key, fmt.Sprintf("%s: %d records handled, try %d, error %v", topic.Name, len(list), try, err))
			if err == nil || w.ctx.Err() != nil {
				break
			}
			time.Sleep(time.Second)
		}
	}
}

// call asks the service, and writes the request and the answer down.
func call[Req, Resp proto.Message](w *world, who string, rpc func(context.Context, Req) (Resp, error), r Req) (Resp, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kind := string(r.ProtoReflect().Descriptor().Name())
	w.note(who, "sends "+kind+" "+w.names.text(r))
	resp, err := rpc(ctx, r)
	if err != nil {
		w.note(who, fmt.Sprintf("answer to %s: %s: %s", kind, status.Code(err), status.Convert(err).Message()))
	} else {
		w.note(who, fmt.Sprintf("answer to %s: %s", kind, w.names.text(resp)))
	}
	return resp, err
}

// device is an app. It confirms everything that it gets after a time of its own.
type device struct {
	w        *world
	name     string
	user, id string
	kind     commonv1.DeviceKind
	ackIn    time.Duration

	// guarded by world.mu
	quiet  bool   // it does not confirm
	conn   string // empty: offline
	conns  int
	saved  int64
	acking bool
	last   map[string]string // its last message in each chat
}

func (w *world) device(name string, ackIn time.Duration) *device {
	user, app, _ := strings.Cut(name, ".")
	kind := commonv1.DeviceKind_DEVICE_KIND_PHONE
	if strings.HasPrefix(app, "web") {
		kind = commonv1.DeviceKind_DEVICE_KIND_WEB
	}
	d := &device{w: w, name: name, user: w.names.id(user), id: w.names.id(name), kind: kind, ackIn: ackIn, last: map[string]string{}}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.devices[d.id] = d
	return d
}

func (d *device) register(inherit *device) error {
	r := &chatv1.RegisterDeviceRequest{UserId: d.user, DeviceId: d.id, Kind: d.kind}
	if inherit != nil {
		r.InheritFromDeviceId = inherit.id
	}
	_, err := call(d.w, "User for "+d.name, d.w.api.RegisterDevice, r)
	return err
}

func (d *device) attach() {
	d.w.mu.Lock()
	delete(d.w.conns, d.conn)
	d.conns++
	n, saved := d.conns, d.saved
	d.w.mu.Unlock()
	conn := d.w.names.id(fmt.Sprintf("%s.connection%d", d.name, n))
	d.w.mu.Lock()
	d.conn, d.w.conns[conn] = conn, d
	d.w.mu.Unlock()
	_, _ = call(d.w, d.name, d.w.api.Attach, &chatv1.AttachRequest{
		UserId: d.user, DeviceId: d.id, SavedSeq: saved, Route: &chatv1.Route{Server: "conn:9000", ConnId: conn},
	})
}

// cut ends the connection. Chat hears of it only if it is told.
func (d *device) cut(tell bool) {
	d.w.mu.Lock()
	conn := d.conn
	delete(d.w.conns, conn)
	d.conn = ""
	d.w.mu.Unlock()
	if tell {
		_, _ = call(d.w, d.name, d.w.api.Detach, &chatv1.DetachRequest{UserId: d.user, DeviceId: d.id, ConnId: conn})
	}
}

// Push implements actor.Deliverer.
func (m *master) Push(_ context.Context, to actor.Route, id userlog.DeviceID, entries []*chatv1.LogEntry) (actor.PushOutcome, error) {
	time.Sleep(pushTakes)
	w := m.w
	w.mu.Lock()
	d := w.conns[to.Conn]
	w.mu.Unlock()
	name := w.names.replace(id.String())
	lines := []string{fmt.Sprintf("push of %d entries on %s", len(entries), w.names.replace(to.Conn))}
	for _, e := range entries {
		lines = append(lines, "  "+w.names.text(e))
	}
	if d == nil {
		w.note(name, append(lines, "  -> no such connection")...)
		return actor.PushNoRoute, nil
	}
	w.note(name, lines...)
	d.receive(entries)
	return actor.PushQueued, nil
}

// Close implements actor.Deliverer.
func (m *master) Close(_ context.Context, to actor.Route, id userlog.DeviceID, loggedOut bool) error {
	m.w.mu.Lock()
	if d := m.w.conns[to.Conn]; d != nil {
		delete(m.w.conns, to.Conn)
		d.conn = ""
	}
	m.w.mu.Unlock()
	m.w.note(m.w.names.replace(id.String()), fmt.Sprintf("close of %s, logged out %t", m.w.names.replace(to.Conn), loggedOut))
	return nil
}

func (d *device) receive(entries []*chatv1.LogEntry) {
	d.w.mu.Lock()
	defer d.w.mu.Unlock()
	for _, e := range entries {
		d.saved = max(d.saved, e.Seq)
	}
	if d.quiet || d.acking {
		return
	}
	d.acking = true
	d.w.calls.Go(func() {
		time.Sleep(d.ackIn)
		d.w.mu.Lock()
		d.acking = false
		online := d.conn != ""
		d.w.mu.Unlock()
		if online {
			d.ack()
		}
	})
}

// ack confirms everything that the device has.
func (d *device) ack() {
	d.w.mu.Lock()
	seq := d.saved
	d.w.mu.Unlock()
	_, _ = call(d.w, d.name, d.w.api.AckLog, &chatv1.AckLogRequest{UserId: d.user, DeviceId: d.id, Seq: seq})
}

func (d *device) be(quiet bool) { d.w.mu.Lock(); defer d.w.mu.Unlock(); d.quiet = quiet }

// send sends a message after the last one of this device in the chat.
func (d *device) send(message string, to *commonv1.ChatRef, content *chatv1.Content) {
	d.w.mu.Lock()
	prev := d.last[to.Id]
	d.w.mu.Unlock()
	d.sendAfter(prev, message, to, content)
}

func (d *device) sendAfter(prev, message string, to *commonv1.ChatRef, content *chatv1.Content) {
	id := d.w.names.id("msg." + message)
	resp, err := call(d.w, d.name, d.w.api.Send, &chatv1.SendRequest{
		Sender: &chatv1.Sender{UserId: d.user, DeviceId: d.id}, MessageId: id, PrevId: prev, Chat: to, Content: content,
	})
	if err != nil || resp.SavedAtMs == 0 {
		return
	}
	d.w.mu.Lock()
	defer d.w.mu.Unlock()
	d.w.savedAt[message] = resp.SavedAtMs
	if d.last[to.Id] == prev {
		d.last[to.Id] = id
	}
}

func (w *world) position(message string) *commonv1.Position {
	id := w.names.id("msg." + message)
	w.mu.Lock()
	defer w.mu.Unlock()
	return &commonv1.Position{SavedAtMs: w.savedAt[message], MessageId: id}
}

// read marks the messages of one sender as read, up to one of them.
func (d *device) read(chat *commonv1.ChatRef, sender, message string) {
	_, _ = call(d.w, d.name, d.w.api.MarkRead, &chatv1.MarkReadRequest{UserId: d.user, DeviceId: d.id, Chat: chat,
		Read: []*chatv1.ReadUpTo{{SenderId: d.w.names.id(sender), UpTo: d.w.position(message)}}})
}

// publish writes an event of another service to Kafka.
func (w *world) publish(topic, key string, event proto.Message) {
	value, err := proto.Marshal(event)
	if err != nil {
		w.t.Error(err)
	}
	w.produced <- produced{record: &kgo.Record{Topic: topic, Key: []byte(key), Value: value}, due: time.Now().Add(kafkaTakes)}
}
