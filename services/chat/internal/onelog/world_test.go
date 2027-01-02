// Package onelog tests the log of one user as a whole, only through the actors:
// what callers are told, what devices get, and what leaves the server. The store
// fails, answers late or not at all, and masters change. It keeps books of its own
// and compares them with what happened. Everything runs in a bubble with its own
// time.
package onelog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// splitTables are the plain writes of before the journal. With them the books
// themselves are tested.
var splitTables = userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true}

var journal = userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}

// world is one user's log with everything around it.
type world struct {
	t      testing.TB
	seed   uint64
	config actor.Config
	owner  userlog.UserID
	start  time.Time
	ctx    context.Context // ends everything that runs beside the test
	stop   context.CancelFunc
	wg     sync.WaitGroup // all goroutines of the world

	dbMu  sync.Mutex
	clock time.Time // of the call that the store carries out now; guarded by dbMu
	store *storetest.Memory
	// unheard has what the newest master knows of a device whose later ack a replaced
	// server has saved: news for nobody until the device connects or the next load
	// comes. Guarded by dbMu.
	unheard map[string]int64

	mu      sync.Mutex
	rnd     *rand.Rand
	rare    int // one of so many calls goes wrong; 0: none
	down    map[string]time.Time
	late    time.Time // when the last late write has landed
	loose   []loosePart
	hooks   map[string]func(s *server, land func() error) error
	n       map[string]int
	trace   []string
	servers []*server
	newest  *server
	epoch   int64
	copied  *userlog.State // of the slave
	kafka   map[string]*topic
	around  map[string]*neighbour
	members []string // of the group
	books
	phone   *device
	devices []*device          // also removed ones
	acked   map[string]int64   // only for one test, see checkUntouched
	conns   map[string]*device // by connection
}

func newWorld(t testing.TB, seed uint64, split userlog.Split) *world {
	w := &world{
		t: t, seed: seed, start: time.Now(), rnd: rand.New(rand.NewPCG(seed, 1)),
		config: actor.Config{Inbox: 256, Idle: 5 * time.Minute, FlushDelay: 200 * time.Millisecond, Limits: userlog.Limits{
			MaxTasks: 1000, PushWait: 5 * time.Second, Split: split,
			Fixes: userlog.Fixes{TickIDs: true, LinkedWebsite: true, ConfirmSkips: true, CopyOrder: true}}},
		unheard: map[string]int64{}, down: map[string]time.Time{}, hooks: map[string]func(*server, func() error) error{}, n: map[string]int{},
		kafka: map[string]*topic{}, around: map[string]*neighbour{}, books: newBooks(), conns: map[string]*device{},
	}
	w.ctx, w.stop = context.WithCancel(context.Background())
	w.owner = userlog.UserID(w.uuid())
	w.store = storetest.NewMemory(func() time.Time { return w.clock })
	for range 3 {
		n := w.neighbour(w.uuid().String())
		w.members = append(w.members, n.id)
	}
	for _, name := range []string{copies, receipts} {
		topic := &topic{more: make(chan struct{}, 1)}
		w.kafka[name] = topic
		w.wg.Go(func() { w.work(topic) })
	}
	return w
}

func (w *world) uuid() uuid.UUID {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.newUUID()
}

// newUUID is for callers that hold w.mu.
func (w *world) newUUID() (id uuid.UUID) {
	for i := range id {
		id[i] = byte(w.rnd.Uint32())
	}
	return id
}

func (w *world) random(n int) int { w.mu.Lock(); defer w.mu.Unlock(); return w.rnd.IntN(n) }

func (w *world) between(low, high time.Duration) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return low + time.Duration(w.rnd.Int64N(int64(high-low)+1))
}

// sleep waits, but not after the end.
func (w *world) sleep(d time.Duration) (goOn bool) {
	select {
	case <-time.After(d):
		return true
	case <-w.ctx.Done():
		return false
	}
}

// note keeps a line for the case that the test fails. w.mu is held.
func (w *world) note(format string, args ...any) {
	w.trace = append(w.trace, fmt.Sprintf("%9.3f ", time.Since(w.start).Seconds())+fmt.Sprintf(format, args...))
}

func (w *world) say(format string, args ...any) { w.mu.Lock(); w.note(format, args...); w.mu.Unlock() }

// wrong reports a broken rule. w.mu is held.
func (w *world) wrong(format string, args ...any) {
	w.t.Helper()
	w.note("WRONG "+format, args...)
	w.t.Errorf("seed %d, second %.3f: "+format, append([]any{w.seed, time.Since(w.start).Seconds()}, args...)...)
}

// db lets the store carry out one call as of a time.
func (w *world) db(at time.Time, call func(*storetest.Memory)) {
	w.dbMu.Lock()
	defer w.dbMu.Unlock()
	w.clock = at
	call(w.store)
}

// end stops everything and waits for it.
func (w *world) end() {
	w.mu.Lock()
	servers := w.servers
	w.mu.Unlock()
	for _, s := range servers {
		s.actors.Close()
	}
	w.stop()
	w.wg.Wait()
	if w.t.Failed() && len(w.trace) > 0 {
		w.t.Logf("what happened:\n%s", strings.Join(w.trace, "\n"))
	}
}

// server is one Chat server, as far as this user sees it.
type server struct {
	w      *world
	name   string
	skew   time.Duration // of its clock
	actors *actor.Registry

	mu     sync.Mutex
	epoch  int64
	lost   bool // it knows that it is not the master any more
	dead   bool
	paused time.Time // until then nothing goes in or out
}

var errDead = fmt.Errorf("%w: this server is dead", actor.ErrUnknown)

// gate is where everything passes that a server does with the world outside. A
// paused process stops there, and a dead one gets no further.
func (s *server) gate() error {
	for {
		s.mu.Lock()
		dead, wait := s.dead, time.Until(s.paused)
		s.mu.Unlock()
		if dead {
			return errDead
		}
		if wait <= 0 {
			return nil
		}
		time.Sleep(wait)
	}
}

func (s *server) isDead() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.dead }

// serve starts a server that has just become the master. warm: it was a slave.
func (w *world) serve(warm bool) *server {
	w.mu.Lock()
	w.epoch++
	s := &server{w: w, name: fmt.Sprintf("s%d", w.epoch), epoch: w.epoch}
	if w.rare > 0 {
		s.skew = time.Duration(w.rnd.Int64N(int64(2*time.Second))) - time.Second
	}
	copied := w.copied
	w.copied = nil
	if !warm {
		copied = nil
	}
	w.note("%s is the master, warm: %v", s.name, copied != nil)
	m := metrics.New(prometheus.NewRegistry())
	s.actors = actor.NewRegistry(w.config, actor.Deps{
		Log: s, Plain: s, Hints: s, Devices: s, Routes: s, Tasks: s, Users: s, Slaves: s, Metrics: m,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, actor.Mastership{
		Current: func() (int64, bool) { s.mu.Lock(); defer s.mu.Unlock(); return s.epoch, !s.lost },
		Confirm: s.confirm,
		Owns:    func(_ userlog.UserID, epoch int64) bool { s.mu.Lock(); defer s.mu.Unlock(); return epoch == s.epoch },
		Warm: func(userlog.UserID) *userlog.State {
			w.mu.Lock()
			defer w.mu.Unlock()
			c := copied
			copied = nil
			return c
		},
	}, actor.NewBudget(1<<30, m))
	w.newest = s
	w.servers = append(w.servers, s)
	for _, d := range w.devices {
		w.attachLater(d, 2*time.Second) // Connection has seen the new master
	}
	w.mu.Unlock()
	w.wg.Go(s.sweeps)
	return s
}

// sweeps looks for a hint, as a master does.
func (s *server) sweeps() {
	for {
		s.mu.Lock()
		over := s.dead || s.lost
		s.mu.Unlock()
		if over || s.gate() != nil {
			return
		}
		hints := 0
		s.w.db(time.Now(), func(m *storetest.Memory) { hints = m.Hints(s.w.owner) })
		if hints > 0 && !s.actors.Has(s.w.owner) {
			s.w.say("%s wakes the user", s.name)
			s.actors.Tell(s.w.owner, actor.Wake{})
		}
		if !s.w.sleep(time.Minute) {
			return
		}
	}
}

// close ends a server in good order. It cannot lead any more.
func (s *server) close() {
	s.mu.Lock()
	s.lost = true
	s.mu.Unlock()
	s.w.say("%s closes", s.name)
	s.actors.Close()
	s.w.say("%s is closed", s.name)
}

// kill ends a server in the middle of whatever it does.
func (s *server) kill() {
	s.mu.Lock()
	s.dead, s.lost = true, true
	s.mu.Unlock()
	s.w.say("%s is dead", s.name)
	s.w.wg.Go(s.actors.Close)
}

func (s *server) pause(d time.Duration) {
	s.w.say("%s stands still for %v", s.name, d)
	s.mu.Lock()
	s.paused = time.Now().Add(d)
	s.mu.Unlock()
}

// newRing gives the same server a new number, as after a change of the ring.
func (s *server) newRing() {
	w := s.w
	w.mu.Lock()
	defer w.mu.Unlock()
	if s != w.newest {
		return
	}
	w.epoch++
	w.note("%s gets number %d", s.name, w.epoch)
	s.mu.Lock()
	s.epoch = w.epoch
	s.mu.Unlock()
}

// The kinds of calls. The first ones change something and can land late.
var lands = map[string]time.Duration{"write": 8 * time.Second, "claim": 5 * time.Second, "write_plain": time.Minute, "put_hint": 5 * time.Second}

// call makes one call of a server, which can go wrong.
func call[T any](s *server, what string, land func() (T, error)) (T, error) {
	var none T
	w := s.w
	if err := s.gate(); err != nil {
		return none, err
	}
	var mu sync.Mutex
	var result T
	answered := false
	do := func() error {
		out, err := land()
		mu.Lock()
		defer mu.Unlock()
		if !answered { // otherwise nobody waits for it any more
			result = out
		}
		return err
	}
	w.mu.Lock()
	w.n[what]++
	hook := w.hooks[what]
	delete(w.hooks, what)
	w.mu.Unlock()
	var err error
	if hook != nil {
		err = hook(s, do)
	} else {
		err = w.carry(s, what, do)
	}
	if gate := s.gate(); gate != nil {
		return none, gate
	}
	mu.Lock()
	defer mu.Unlock()
	answered = true
	if err != nil {
		return none, err
	}
	return result, nil
}

// next lets a test interfere with the next call of a kind.
func (w *world) next(what string, instead func(s *server, land func() error) error) {
	w.mu.Lock()
	w.hooks[what] = instead
	w.mu.Unlock()
}

var errLost = fmt.Errorf("%w: lost", actor.ErrUnknown)

func (w *world) carry(s *server, what string, do func() error) error {
	w.mu.Lock()
	wait, fate, later := time.Duration(1+w.rnd.IntN(3))*time.Millisecond, "", time.Duration(0)
	if what == "write" || what == "claim" {
		wait *= 3
	}
	latest, canLand := lands[what]
	switch {
	case time.Now().Before(w.down[what]):
		fate = "is lost"
	case w.rare > 0 && w.rnd.IntN(w.rare) == 0:
		fates := []string{"is lost", "is slow", "has no answer"}
		if canLand {
			fates = append(fates, "lands late")
		}
		fate = fates[w.rnd.IntN(len(fates))]
	}
	switch fate {
	case "is slow":
		wait = time.Duration(w.rnd.Int64N(int64(4 * time.Second)))
	case "lands late":
		later = time.Duration(w.rnd.Int64N(int64(latest)))
		if w.rnd.IntN(2) == 0 {
			later /= 20
		}
		if at := time.Now().Add(wait + later); at.After(w.late) {
			w.late = at
		}
		if w.rnd.IntN(2) == 0 {
			wait = min(later, 2*time.Second) / 2 // the caller waits for some of it
		}
	}
	if fate != "" {
		w.n[what+" "+fate]++
		w.note("%s %s %s", s.name, what, fate)
	}
	w.mu.Unlock()
	switch fate {
	case "is lost":
		time.Sleep(wait)
		return errLost
	case "has no answer":
		time.Sleep(wait)
		_ = do()
		return errLost
	case "lands late":
		w.wg.Go(func() { time.Sleep(later); _ = do() })
		time.Sleep(wait)
		return errLost
	}
	time.Sleep(wait / 2)
	err := do()
	time.Sleep(wait / 2)
	return err
}

// The tables.

func (s *server) Claim(ctx context.Context, u userlog.UserID, epoch int64, o actor.ClaimOptions) (userlog.Claimed, error) {
	return call(s, "claim", func() (c userlog.Claimed, err error) {
		s.w.db(time.Now(), func(m *storetest.Memory) { c, err = m.Claim(ctx, u, epoch, o) })
		s.w.say("%s claims with %d and reserve %d: last seq %d, log seq %d, rev %d, %v", s.name, epoch, o.Reserve, c.LastSeq, c.LogSeq, c.Rev, err)
		return c, err
	})
}

func (s *server) Load(ctx context.Context, u userlog.UserID) (userlog.Loaded, error) {
	return call(s, "load", func() (l userlog.Loaded, err error) {
		s.w.look(tableLog)
		s.w.db(time.Now(), func(m *storetest.Memory) { l, err = m.Load(ctx, u) })
		return l, err
	})
}

func (s *server) Row(ctx context.Context, u userlog.UserID, key userlog.RowKey) (proto.Message, error) {
	return call(s, "row", func() (row proto.Message, err error) {
		s.w.db(time.Now(), func(m *storetest.Memory) { row, err = m.Row(ctx, u, key) })
		return row, err
	})
}

func (s *server) Messages(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	return call(s, "messages", func() (list []*chatv1.LogEntry, err error) {
		s.w.look(tableLog)
		s.w.db(time.Now(), func(m *storetest.Memory) { list, err = m.Messages(ctx, u, after, upTo, limit) })
		return list, err
	})
}

func (s *server) Write(ctx context.Context, u userlog.UserID, epoch int64, b *userlog.Batch) error {
	_, err := call(s, "write", func() (_ struct{}, err error) {
		s.w.db(time.Now(), func(m *storetest.Memory) { err = m.Write(ctx, u, epoch, b) })
		s.w.mu.Lock()
		defer s.w.mu.Unlock()
		s.w.note("%s write rev %d: %s: %v", s.name, b.FromRev, rowsOf(b), err)
		for _, r := range b.Puts {
			if e, ok := r.Body.(*chatv1.LogEntry); ok && err == nil {
				s.w.used(e)
				s.w.landed[e.Seq] = true
			}
		}
		return struct{}{}, err
	})
	return err
}

// LoadPlain reads one table after the other, as the real store does: the entries come
// after the numbers, and the others at any time.
func (s *server) LoadPlain(ctx context.Context, u userlog.UserID) (userlog.PlainRows, error) {
	return call(s, "load_plain", func() (all userlog.PlainRows, _ error) {
		read := func(t table, keep func(rows userlog.PlainRows)) error {
			rows, err := call(s, "load_"+string(t), func() (rows userlog.PlainRows, err error) {
				s.w.look(t)
				newest := !s.replaced()
				s.w.db(time.Now(), func(m *storetest.Memory) {
					if rows, err = m.LoadPlain(ctx, u); err == nil && newest && t == tableProgress {
						clear(s.w.unheard)
					}
				})
				return rows, err
			})
			if err == nil {
				keep(rows)
			}
			return err
		}
		progress := func() error {
			return read(tableProgress, func(rows userlog.PlainRows) { all.Confirmed = rows.Confirmed })
		}
		tasks := func() error { return read(tableTasks, func(rows userlog.PlainRows) { all.Tasks = rows.Tasks }) }
		steps := []func() error{
			func() error {
				return read(tableFinished, func(rows userlog.PlainRows) { all.Finished = rows.Finished })
			},
			func() error {
				return read(tableEntries, func(rows userlog.PlainRows) { all.Entries, all.EntriesFrom = rows.Entries, rows.EntriesFrom })
			},
		}
		for _, step := range []func() error{progress, tasks} {
			steps = slices.Insert(steps, s.w.random(len(steps)+1), step)
		}
		for _, step := range steps {
			if err := step(); err != nil {
				return all, err
			}
		}
		s.w.say("%s loads %d entries, %d tasks, finished %v, confirmed %v", s.name, len(all.Entries), len(all.Tasks), all.Finished, all.Confirmed)
		return all, nil
	})
}

func (s *server) Entries(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	return call(s, "entries", func() (list []*chatv1.LogEntry, err error) {
		s.w.look(tableEntries)
		s.w.db(time.Now(), func(m *storetest.Memory) { list, err = m.Entries(ctx, u, after, upTo, limit) })
		return list, err
	})
}

func (s *server) IDs(ctx context.Context, u userlog.UserID, ids []string) (map[string]*chatv1.IdRow, error) {
	return call(s, "ids", func() (found map[string]*chatv1.IdRow, err error) {
		s.w.look(tableIDs)
		s.w.db(time.Now(), func(m *storetest.Memory) { found, err = m.IDs(ctx, u, ids) })
		return found, err
	})
}

func (s *server) WritePlain(_ context.Context, _ userlog.UserID, p userlog.PlainWrite) error {
	w := s.w
	at := time.Now().Add(s.skew) // the timestamp is that of the call, whenever it lands
	w.mu.Lock()
	for _, e := range p.Entries {
		w.used(e) // also if it seems to fail
	}
	scattered := *oneReplica && w.config.Limits.Split.Journal && w.rare > 0 && w.rnd.IntN(w.rare) == 0
	w.mu.Unlock()
	if scattered {
		return s.scatter(at, p)
	}
	_, err := call(s, "write_plain", func() (struct{}, error) {
		w.say("%s write_plain: %s", s.name, partsOf(p))
		w.hear(s.replaced(), p.Confirmed)
		w.land(at, p)
		return struct{}{}, nil
	})
	return err
}

// replaced reports whether there is a newer master.
func (s *server) replaced() bool { s.w.mu.Lock(); defer s.w.mu.Unlock(); return s != s.w.newest }

// hear is called just before acks are saved, by the newest master or by a replaced one.
func (w *world) hear(replaced bool, acks map[string]int64) {
	known := w.cursors()
	w.db(time.Now(), func(*storetest.Memory) {
		for device, seq := range acks {
			if _, noted := w.unheard[device]; !replaced {
				delete(w.unheard, device)
			} else if !noted && seq > known[device] {
				w.unheard[device] = known[device]
			}
		}
	})
}

// land saves a plain write, or a part of it.
func (w *world) land(at time.Time, p userlog.PlainWrite) {
	w.db(at, func(m *storetest.Memory) {
		if err := m.WritePlain(w.ctx, w.owner, p); err != nil {
			w.t.Error(err)
		}
	})
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range p.Entries {
		w.landed[e.Seq] = true
	}
}

// table is a table that plain writes change.
type table string

const (
	tableLog      table = "log"
	tableEntries  table = "entries"
	tableIDs      table = "ids"
	tableTasks    table = "tasks"
	tableFinished table = "finished"
	tableProgress table = "progress"
)

// loosePart is what a plain write without an answer has for one table. Only one
// replica has it. Each read of the table can find it there or not. If one does, all
// later ones do too, because the store then repairs the others.
type loosePart struct {
	table table
	at    time.Time
	write userlog.PlainWrite
}

// scatter saves a plain write on one replica only, and tells nobody.
func (s *server) scatter(at time.Time, p userlog.PlainWrite) error {
	w := s.w
	if err := s.gate(); err != nil {
		return err
	}
	w.mu.Lock()
	w.note("%s write_plain is on one replica: %s", s.name, partsOf(p))
	w.n["write_plain is on one replica"]++
	for t, part := range map[table]userlog.PlainWrite{
		tableLog:      {DeleteMessagesTo: p.DeleteMessagesTo, DeleteLogTasksTo: p.DeleteLogTasksTo},
		tableEntries:  {Entries: p.Entries, Burnt: p.Burnt, DeleteEntriesTo: p.DeleteEntriesTo},
		tableIDs:      {IDs: p.IDs},
		tableTasks:    {Tasks: p.Tasks, DeleteTasksTo: p.DeleteTasksTo},
		tableFinished: {Finished: p.Finished},
		tableProgress: {Confirmed: p.Confirmed},
	} {
		if !part.Empty() {
			w.loose = append(w.loose, loosePart{t, at, part})
		}
	}
	wait, later := time.Duration(w.rnd.Int64N(int64(2*time.Second))), time.Duration(w.rnd.Int64N(int64(time.Minute)))
	if last := time.Now().Add(later); last.After(w.late) {
		w.late = last
	}
	w.mu.Unlock()
	w.wg.Go(func() { // the others get it in the end
		time.Sleep(later)
		for _, t := range []table{tableProgress, tableLog, tableEntries, tableFinished, tableTasks, tableIDs} {
			w.find(func(l loosePart) bool { return l.table == t && l.at.Equal(at) })
		}
	})
	time.Sleep(wait)
	return errors.Join(errLost, s.gate())
}

// look is called before a read of a table.
func (w *world) look(t table) {
	w.find(func(l loosePart) bool { return l.table == t && w.rnd.IntN(2) == 0 })
}

// find lets the parts for which it is true become visible to everybody.
func (w *world) find(seen func(loosePart) bool) {
	w.mu.Lock()
	var found, rest []loosePart
	for _, l := range w.loose {
		if seen(l) {
			w.note("the part for %s of the write of %.3f is found", l.table, l.at.Sub(w.start).Seconds())
			found = append(found, l)
		} else {
			rest = append(rest, l)
		}
	}
	w.loose = rest
	w.mu.Unlock()
	for _, l := range found {
		w.land(l.at, l.write)
	}
}

func (s *server) DropPlain(ctx context.Context, u userlog.UserID) error {
	_, err := call(s, "drop_plain", func() (_ struct{}, err error) {
		s.w.db(time.Now(), func(m *storetest.Memory) { err = m.DropPlain(ctx, u) })
		return struct{}{}, err
	})
	return err
}

func (s *server) PutHint(ctx context.Context, u userlog.UserID, epoch int64) error {
	_, err := call(s, "put_hint", func() (_ struct{}, err error) {
		s.w.db(time.Now(), func(m *storetest.Memory) { err = m.PutHint(ctx, u, epoch) })
		return struct{}{}, err
	})
	return err
}

func (s *server) DeleteHints(ctx context.Context, u userlog.UserID, epoch int64) error {
	_, err := call(s, "delete_hints", func() (_ struct{}, err error) {
		s.w.db(time.Now(), func(m *storetest.Memory) { err = m.DeleteHints(ctx, u, epoch) })
		s.w.say("%s deletes the hint", s.name)
		return struct{}{}, err
	})
	return err
}

// confirm is the look into ZooKeeper.
func (s *server) confirm(ctx context.Context, epoch int64) error {
	_, err := call(s, "confirm", func() (struct{}, error) {
		s.w.mu.Lock()
		defer s.w.mu.Unlock()
		if epoch != s.w.epoch {
			s.w.note("%s has been replaced", s.name)
			s.w.n["found out that it was replaced"]++
			return struct{}{}, shardroute.ErrReplaced
		}
		return struct{}{}, nil
	})
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	if errors.Is(err, actor.ErrUnknown) {
		return errors.New("ZooKeeper does not answer")
	}
	return err
}

// Publish keeps the copy that a slave has.
func (s *server) Publish(st *userlog.State, b *userlog.Batch, seen uint64) uint64 {
	w := s.w
	w.mu.Lock()
	defer w.mu.Unlock()
	if s != w.newest || s.isDead() {
		return 1
	}
	if seen == 0 || w.copied == nil || w.copied.Rev != b.FromRev {
		b, w.copied = st.Snapshot(time.Now()), nil
	}
	update, err := b.CacheUpdate(w.owner)
	if err != nil {
		w.wrong("%v", err)
		return 1
	}
	if w.copied, err = userlog.ApplyUpdate(w.copied, w.owner, w.config.Limits, update, time.Now()); err != nil {
		w.wrong("%v", err)
	}
	return 1
}

func rowsOf(b *userlog.Batch) string {
	var out strings.Builder
	for _, r := range b.Puts {
		if e, ok := r.Body.(*chatv1.LogEntry); ok {
			fmt.Fprintf(&out, "%d>%d %s ", e.Seq, e.GetPrevSeq(), short(e.EntryId))
		} else if r.Kind == userlog.KindTask || r.Kind == userlog.KindDevice {
			fmt.Fprintf(&out, "%s %s ", r.Kind, short(r.Sort))
		}
	}
	fmt.Fprintf(&out, "deletes %d and up to %d, log seq %d, delivered %d", len(b.Deletes), b.DeleteMessagesUpTo, b.Static.LogSeq, b.Static.DeliveredSeq)
	return out.String()
}

func partsOf(p userlog.PlainWrite) string {
	var out strings.Builder
	for _, e := range p.Entries {
		fmt.Fprintf(&out, "%d>%d %s ", e.Seq, e.GetPrevSeq(), short(e.EntryId))
	}
	for _, t := range p.Tasks {
		fmt.Fprintf(&out, "task %s ", t.Key)
	}
	for _, id := range p.IDs {
		fmt.Fprintf(&out, "id %s ", short(id.ID))
	}
	fmt.Fprintf(&out, "finished %v confirmed %v burnt %v deletes %d %s, %d %s", p.Finished, p.Confirmed, p.Burnt,
		p.DeleteEntriesTo, p.DeleteTasksTo, p.DeleteMessagesTo, p.DeleteLogTasksTo)
	return out.String()
}

func short(id string) string { return id[:min(len(id), 8)] }
