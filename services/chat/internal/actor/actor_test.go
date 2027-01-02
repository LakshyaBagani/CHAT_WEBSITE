package actor_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// world has everything around the actors of one server.
type world struct {
	t     testing.TB
	store *storetest.Memory
	logs  lockedBuffer
	owner userlog.UserID
	phone userlog.DeviceID

	mu      sync.Mutex
	routes  map[userlog.DeviceID]actor.Route // Redis
	alive   map[string]bool                  // connections
	got     map[string][]*chatv1.LogEntry    // by connection
	silent  bool                             // devices do not confirm
	kafka   []userlog.Task
	down    bool // Kafka
	lookups int
	listed  func() ([]userlog.Listed, error)
	delay   time.Duration // of a look into Redis
	actors  *actor.Registry
	masters []*actor.Registry // all that there were; they get reports
	config  actor.Config
	memory  int64                                        // for all actors of a master; 0: enough
	newest  int64                                        // the number that a master took last
	confirm func(ctx context.Context, epoch int64) error // instead of ZooKeeper's answer
}

func (w *world) Push(_ context.Context, to actor.Route, _ userlog.DeviceID, entries []*chatv1.LogEntry) (actor.PushOutcome, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.alive[to.Conn] {
		return actor.PushNoRoute, nil
	}
	w.got[to.Conn] = append(w.got[to.Conn], entries...)
	return actor.PushQueued, nil
}

func (w *world) Close(_ context.Context, to actor.Route, _ userlog.DeviceID, _ bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.alive, to.Conn)
	return nil
}

func (w *world) Routes(context.Context, userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	w.mu.Lock()
	w.lookups++
	found := map[userlog.DeviceID]actor.Route{}
	for d, r := range w.routes {
		found[d] = r
	}
	delay := w.delay
	w.mu.Unlock()
	time.Sleep(delay)
	return found, nil
}

func (w *world) Send(_ context.Context, u userlog.UserID, tasks []userlog.Task) (taken map[string]actor.Place, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.down {
		return nil, errors.New("kafka is down")
	}
	taken = map[string]actor.Place{}
	for _, t := range tasks {
		taken[t.Key] = actor.Place{Topic: "tasks", Offset: int64(len(w.kafka))}
		w.kafka = append(w.kafka, t)
		if t.Report { // a worker reaches everybody
			masters, report := slices.Clone(w.masters), actor.Report{EventID: try{Task: t}.event()}
			time.AfterFunc(time.Millisecond, func() {
				for _, m := range masters {
					m.Settle(u, []actor.Report{report})
				}
			})
		}
	}
	return taken, nil
}

// Give and Passed are used only with the journal.
func (w *world) Give(_ context.Context, _ userlog.UserID, t userlog.Task) ([]string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.kafka = append(w.kafka, t)
	return nil, nil
}
func (w *world) Passed(actor.Place) (passed, known bool) { return false, false }

func (w *world) Devices(context.Context, userlog.UserID) ([]userlog.Listed, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.listed != nil {
		return w.listed()
	}
	return nil, errors.New("user is down")
}

func (w *world) Publish(*userlog.State, *userlog.Batch, uint64) uint64 { return 0 }

func (w *world) set(f func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f()
}

// received returns the ids that a connection got.
func (w *world) received(conn string) (ids []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.got[conn] {
		ids = append(ids, e.EntryId)
	}
	return ids
}

func (w *world) sent(kind string) (n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, t := range w.kafka {
		if strings.HasSuffix(fmt.Sprintf("%T", t.Work), "_"+kind) {
			n++
		}
	}
	return n
}

// modes are the settings that every test here runs with.
var modes = map[string]userlog.Split{
	"off":                   {},
	"read":                  {Read: true},
	"receipts":              {Read: true, Receipts: true},
	"tasks":                 {Read: true, Tasks: true},
	"progress":              {Read: true, Progress: true},
	"receipts and tasks":    {Read: true, Receipts: true, Tasks: true},
	"receipts and progress": {Read: true, Receipts: true, Progress: true},
	"tasks and progress":    {Read: true, Tasks: true, Progress: true},
	"all":                   {Read: true, Receipts: true, Tasks: true, Progress: true},
	"journal":               {Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true},
}

func newWorld(t testing.TB, split userlog.Split) *world {
	return &world{t: t, store: storetest.NewMemory(time.Now), owner: userlog.UserID(uuid.New()), phone: userlog.DeviceID(uuid.New()),
		routes: map[userlog.DeviceID]actor.Route{}, alive: map[string]bool{}, got: map[string][]*chatv1.LogEntry{},
		config: actor.Config{Inbox: 256, Idle: 5 * time.Minute, FlushDelay: 200 * time.Millisecond,
			Limits: userlog.Limits{MaxTasks: 1000, PushWait: 5 * time.Second, Split: split}}}
}

func (w *world) journal() bool { return w.config.Limits.Split.Journal }

// saved is the number of entries in both tables.
func (w *world) saved() int { return len(w.store.InLog(w.owner)) + len(w.store.Ticking(w.owner)) }

// tasksLeft is the number of tasks that are not finished. Without the switch,
// finished ones have no row any more.
func (w *world) tasksLeft() int {
	if w.config.Limits.Split.Tasks {
		return w.store.Unfinished(w.owner)
	}
	return w.store.Rows(w.owner, userlog.KindTask)
}

// askZooKeeper is Mastership.Confirm. Around can interfere with it.
func (w *world) askZooKeeper(ctx context.Context, epoch int64) error {
	if w.confirm != nil {
		return w.confirm(ctx, epoch)
	}
	look := func() error {
		w.mu.Lock()
		defer w.mu.Unlock()
		if epoch != w.newest {
			return shardroute.ErrReplaced
		}
		return nil
	}
	if w.store.Around != nil {
		return w.store.Around("confirm", look)
	}
	return look()
}

// mastership is the term of a server that has just taken this number.
func (w *world) mastership(epoch int64) actor.Mastership {
	w.set(func() { w.newest = max(w.newest, epoch) })
	return actor.Mastership{
		Current: func() (int64, bool) { return epoch, true },
		Warm:    func(userlog.UserID) *userlog.State { return nil },
		Confirm: w.askZooKeeper,
		Owns:    func(userlog.UserID, int64) bool { return true },
	}
}

// master makes the actors of such a server.
func (w *world) master(epoch int64) *actor.Registry { return w.serve(w.mastership(epoch)) }

func (w *world) serve(term actor.Mastership) *actor.Registry {
	m := metrics.New(prometheus.NewRegistry())
	r := actor.NewRegistry(w.config, actor.Deps{
		Log: w.store, Plain: w.store, Hints: w.store, Devices: w, Routes: w, Tasks: w, Users: w, Slaves: w, Metrics: m,
		Logger: slog.New(slog.NewJSONHandler(&w.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}, term, actor.NewBudget(cmp.Or(w.memory, 64<<20), m))
	w.set(func() { w.masters = append(w.masters, r) })
	return r
}

type lockedBuffer struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// run starts a master in a bubble with its own time, with one phone. It does so
// for each mode.
func run(t *testing.T, test func(t *testing.T, w *world)) {
	t.Helper()
	t.Parallel()
	for name, split := range modes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				w := newWorld(t, split)
				w.actors = w.master(1)
				defer func() { w.actors.Close() }()
				w.must(actor.RegisterDevice{Device: w.phone, Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})
				synctest.Wait() // the first look into Redis is over, or it could find what a test attaches
				test(t, w)
			})
		})
	}
}

func (w *world) must(op actor.Op) any {
	w.t.Helper()
	answer, err := w.actors.Do(context.Background(), w.owner, op)
	if err != nil {
		w.t.Fatal(err)
	}
	return answer
}

func (w *world) connect(conn string) {
	w.set(func() { w.alive[conn] = true; w.routes[w.phone] = actor.Route{Server: "s", Conn: conn} })
}

func (w *world) attach(conn string) {
	w.must(actor.Attach{Device: w.phone, Route: actor.Route{Server: "s", Conn: conn}})
}

// A phone cannot confirm what was never sent to it: the message would be deleted.
func TestAnAckForMoreThanWasSent(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.must(actor.Ack{Device: w.phone, Seq: 1000})
		time.Sleep(time.Minute)
		id := w.send(newSender())
		time.Sleep(time.Minute)
		w.connect("c1")
		w.attach("c1")
		time.Sleep(time.Second)
		w.mu.Lock()
		defer w.mu.Unlock()
		if got := w.got["c1"]; len(got) != 1 || got[0].EntryId != id {
			t.Errorf("the phone got %v, want the message", got)
		}
	})
}

const secret = "a secret text"

type sender struct {
	user, device, last string
}

func newSender() *sender { return &sender{user: uuid.NewString(), device: uuid.NewString()} }

func (s *sender) message(id string) actor.Send {
	return actor.Send{Send: userlog.Send{Chat: userlog.Direct(s.user), SendRequest: &chatv1.SendRequest{
		Sender: &chatv1.Sender{UserId: s.user, DeviceId: s.device}, MessageId: id, PrevId: s.last,
		Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: secret}}},
	}}}
}

func (w *world) send(s *sender) string {
	w.t.Helper()
	id := uuid.NewString()
	resp := w.must(s.message(id)).(*chatv1.SendResponse)
	if resp.Result != chatv1.SendResult_SEND_RESULT_SAVED {
		w.t.Fatalf("result %v", resp.Result)
	}
	s.last = id
	return id
}

func TestSameMessageTwiceAtOnce(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := newSender()
		op := s.message(uuid.NewString())
		var answers [8]*chatv1.SendResponse
		var wg sync.WaitGroup
		for i := range answers {
			wg.Go(func() {
				answer, err := w.actors.Do(t.Context(), w.owner, op)
				if err != nil {
					t.Error(err)
					return
				}
				answers[i] = answer.(*chatv1.SendResponse)
			})
		}
		wg.Wait()
		saved := 0
		for _, a := range answers {
			if a.Result == chatv1.SendResult_SEND_RESULT_SAVED {
				saved++
			}
			if a.SavedAtMs != answers[0].SavedAtMs {
				t.Error("different times")
			}
		}
		if saved != 1 || len(w.store.InLog(w.owner)) != 1 {
			t.Errorf("saved %d times, %d entries", saved, len(w.store.InLog(w.owner)))
		}
	})
}

func TestDelivery(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := newSender()
		one := w.send(s) // the phone is offline
		w.connect("c1")
		w.attach("c1")
		synctest.Wait()
		two := w.send(s)
		synctest.Wait()
		if got := w.received("c1"); !slices.Equal(got, []string{one, two}) {
			t.Fatalf("got %v", got)
		}
		// Without an ack they are sent again after 30 seconds, and then confirmed.
		time.Sleep(31 * time.Second)
		synctest.Wait()
		if got := w.received("c1"); !slices.Equal(got, []string{one, two, one, two}) {
			t.Fatalf("got %v", got)
		}
		w.must(actor.Ack{Device: w.phone, Seq: 2})
		time.Sleep(time.Second)
		if w.journal() { // deletes wait for the next write
			time.Sleep(2 * time.Minute)
		}
		synctest.Wait()
		if len(w.store.InLog(w.owner)) != 0 {
			t.Error("confirmed messages are still there")
		}
		if n := w.sent("Receipts"); n != 1 {
			t.Errorf("%d ticks tasks", n)
		}
		time.Sleep(time.Minute)
		if got := w.received("c1"); len(got) != 4 {
			t.Errorf("sent again after the ack: %v", got)
		}
	})
}

// In a lane nobody hears that an ack was lost. A later ack also confirms what the lost
// one did, so under load nothing is sent twice. If the lost one was the last, its entries
// come once more after 30 seconds, with their old numbers, by which the app knows them.
func TestLostAcksUnderLoad(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.connect("c1")
		w.attach("c1")
		s := newSender()
		newest := func() int64 {
			w.mu.Lock()
			defer w.mu.Unlock()
			return w.got["c1"][len(w.got["c1"])-1].Seq
		}
		const messages = 300 // in 75 seconds
		for i := range messages {
			w.send(s)
			synctest.Wait()
			if i%5 == 0 { // the others are lost
				w.must(actor.Ack{Device: w.phone, Seq: newest()})
			}
			time.Sleep(250 * time.Millisecond)
		}
		count := func() (all, seen int) { // seen: what the app shows
			w.mu.Lock()
			defer w.mu.Unlock()
			byID, saved := map[string]int64{}, int64(0)
			for _, e := range w.got["c1"] {
				if old, twice := byID[e.EntryId]; twice && old != e.Seq {
					t.Errorf("entry %s has the numbers %d and %d", e.EntryId, old, e.Seq)
				}
				byID[e.EntryId] = e.Seq
				if e.Seq > saved {
					saved, seen = e.Seq, seen+1
				}
			}
			return len(w.got["c1"]), seen
		}
		if all, seen := count(); all != messages || seen != messages {
			t.Errorf("under load: %d entries sent, %d shown, want %d of both", all, seen, messages)
		}
		time.Sleep(31 * time.Second) // only the last four are open
		synctest.Wait()
		if all, seen := count(); all != messages+4 || seen != messages {
			t.Errorf("after the repeat: %d entries sent, %d shown, want %d and %d", all, seen, messages+4, messages)
		}
		w.must(actor.Ack{Device: w.phone, Seq: newest()})
		time.Sleep(5 * time.Minute)
		if all, _ := count(); all != messages+4 {
			t.Errorf("%d entries sent after the last ack, want no more", all-messages-4)
		}
	})
}

// A device whose acks are all lost gets the same entries every 30 seconds, and no more
// than fit into the window.
func TestNoAckEverArrives(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.connect("c1")
		w.attach("c1")
		s := newSender()
		for range 10 {
			w.send(s)
		}
		time.Sleep(4*time.Minute + 15*time.Second)
		synctest.Wait()
		if n := len(w.received("c1")); n != 90 { // at once, and 8 times more
			t.Errorf("%d entries sent, want 90", n)
		}
	})
}

func TestMoreThanFitsIntoMemoryIsDelivered(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := newSender()
		var want []string
		for range 1300 {
			want = append(want, w.send(s))
			if len(want)%400 == 0 {
				time.Sleep(time.Second) // finished tasks are deleted
			}
		}
		w.connect("c1")
		w.attach("c1")
		for range 10 {
			synctest.Wait()
			w.mu.Lock()
			seq := int64(0)
			if got := w.got["c1"]; len(got) > 0 {
				seq = got[len(got)-1].Seq
			}
			w.mu.Unlock()
			w.must(actor.Ack{Device: w.phone, Seq: seq})
			time.Sleep(time.Second)
		}
		if got := w.received("c1"); !slices.Equal(got, want) {
			t.Errorf("got %d messages, want %d in order", len(got), len(want))
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		var last *commonv1.Position
		for _, task := range w.kafka {
			if r := task.GetReceipts(); r != nil {
				last = r.Receipts[0].UpTo
			}
		}
		if last.GetMessageId() != want[len(want)-1] {
			t.Error("the last tick is not for the last message")
		}
	})
}

func TestWhenAPushIsSent(t *testing.T) {
	t.Run("no phone", func(t *testing.T) {
		run(t, func(t *testing.T, w *world) {
			w.send(newSender())
			synctest.Wait()
			time.Sleep(300 * time.Millisecond)
			if w.sent("Push") != 1 {
				t.Error("no push")
			}
		})
	})
	t.Run("a phone that confirms", func(t *testing.T) {
		run(t, func(t *testing.T, w *world) {
			w.connect("c1")
			w.attach("c1")
			w.send(newSender())
			time.Sleep(4 * time.Second)
			w.must(actor.Ack{Device: w.phone, Seq: 1})
			time.Sleep(time.Minute)
			if w.sent("Push") != 0 {
				t.Error("a push for a message that was confirmed")
			}
		})
	})
	t.Run("a phone that is silent", func(t *testing.T) {
		run(t, func(t *testing.T, w *world) {
			w.connect("c1")
			w.attach("c1")
			w.send(newSender())
			time.Sleep(4900 * time.Millisecond)
			if w.sent("Push") != 0 {
				t.Error("too early")
			}
			time.Sleep(200 * time.Millisecond)
			if w.sent("Push") != 1 {
				t.Error("no push")
			}
		})
	})
}

func TestKafkaDown(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.set(func() { w.down = true })
		w.connect("c1")
		w.attach("c1")
		s := newSender()
		id := w.send(s)
		time.Sleep(2 * time.Minute)
		if got := w.received("c1"); len(got) == 0 || got[0] != id {
			t.Error("the message was not delivered")
		}
		if w.tasksLeft() == 0 || w.store.Hints(w.owner) != 1 {
			t.Error("the work is not in the database")
		}
		w.set(func() { w.down = false })
		time.Sleep(time.Minute)
		if w.sent("Copy") != 1 || w.tasksLeft() != 0 {
			t.Errorf("%d copies sent, %d tasks left", w.sent("Copy"), w.tasksLeft())
		}
		w.must(actor.Ack{Device: w.phone, Seq: 9})
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if w.actors.Has(w.owner) || w.store.Hints(w.owner) != 0 {
			t.Error("the actor or its hint is still there")
		}
	})
}

func TestTooManyUnfinishedTasks(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.set(func() { w.down = true })
		s := newSender()
		for {
			id := uuid.NewString()
			_, err := w.actors.Do(t.Context(), w.owner, s.message(id))
			if errors.Is(err, actor.ErrBusy) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			s.last = id
		}
		// With the journal, copies do not count here, and need no Kafka.
		if n := w.store.Rows(w.owner, userlog.KindTask); n < 1000 || n > 1001 && !w.journal() {
			t.Errorf("%d tasks", n)
		}
		w.set(func() { w.down = false })
		time.Sleep(2 * time.Minute)
		w.send(s)
	})
}

// A device moves quickly from connection to connection, and the calls of the old
// one come late.
func TestLateAttachAndDetach(t *testing.T) {
	for name, calls := range map[string]func(w *world){
		"in order":              func(w *world) { w.attach("old"); w.detach("old"); w.attach("new") },
		"detach is late":        func(w *world) { w.attach("old"); w.attach("new"); w.detach("old") },
		"attach is late":        func(w *world) { w.attach("new"); w.attach("old"); w.detach("old") },
		"attach is last":        func(w *world) { w.attach("new"); w.detach("old"); w.attach("old") },
		"attach is late, alone": func(w *world) { w.attach("new"); w.attach("old") },
		"the new one is lost":   func(w *world) { w.attach("old"); w.detach("old") },
	} {
		for _, delay := range []time.Duration{0, 50 * time.Millisecond} {
			// While its server has not noticed the end, it still takes entries for
			// the old connection.
			noticed := delay == 0
			t.Run(fmt.Sprintf("%s, redis takes %v", name, delay), func(t *testing.T) {
				run(t, func(t *testing.T, w *world) {
					time.Sleep(time.Second) // the look at the start is over
					w.connect("old")
					w.connect("new") // Connection writes Redis before it calls
					w.set(func() { w.alive["old"] = !noticed; w.delay = delay })
					calls(w)
					id := w.send(newSender())
					time.Sleep(time.Second) // far less than the 30 s after which entries are repeated
					if !slices.Contains(w.received("new"), id) {
						t.Error("the device has no route")
					}
				})
			})
		}
	}
}

func (w *world) detach(conn string) { w.must(actor.Detach{Device: w.phone, Conn: conn}) }

func TestDeviceIsFoundWithoutAttach(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.actors.Close() // a new master
		w.connect("c1")
		w.actors = w.master(2)
		id := w.send(newSender())
		time.Sleep(time.Second)
		if got := w.received("c1"); !slices.Equal(got, []string{id}) {
			t.Errorf("got %v", got)
		}
	})
}

func TestRemovedDevice(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.connect("c1")
		w.attach("c1")
		w.send(newSender())
		w.set(func() { w.listed = func() ([]userlog.Listed, error) { return nil, nil } }) // User has removed it
		time.Sleep(2 * time.Minute)                                                       // the check runs again
		w.mu.Lock()
		alive := w.alive["c1"]
		w.mu.Unlock()
		if alive {
			t.Error("its connection is still open")
		}
		_, err := w.actors.Do(t.Context(), w.owner, actor.Attach{Device: w.phone})
		if !errors.Is(err, userlog.ErrDeviceGone) {
			t.Errorf("attach: %v", err)
		}
	})
}

func TestInboxIsFull(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		hold := make(chan struct{})
		w.store.Around = func(_ string, do func() error) error { <-hold; return do() }
		s := newSender()
		var waits []func() (any, error)
		full := false
		for range w.config.Inbox + 100 {
			wait, err := w.actors.Start(t.Context(), w.owner, s.message(uuid.NewString()))
			if errors.Is(err, actor.ErrBusy) {
				full = true
				break
			}
			waits = append(waits, wait)
		}
		if !full {
			t.Error("the inbox has no limit")
		}
		close(hold)
		for _, wait := range waits {
			if _, err := wait(); err != nil {
				t.Error(err)
			}
		}
	})
}

// A write times out and lands later: before the next load, or after it.
func TestLateWrites(t *testing.T) {
	for _, moment := range []string{"claim", "load", "write"} {
		t.Run("lands before the next "+moment, func(t *testing.T) {
			run(t, func(t *testing.T, w *world) {
				var late func() error
				armed := true
				w.store.Around = func(operation string, do func() error) error {
					if operation == "write" && armed {
						armed, late = false, do
						return actor.ErrUnknown
					}
					if operation == moment && late != nil {
						_ = late() // may be refused
						late = nil
					}
					return do()
				}
				s := newSender()
				id := uuid.NewString()
				if _, err := w.actors.Do(t.Context(), w.owner, s.message(id)); !errors.Is(err, actor.ErrUnavailable) {
					t.Fatalf("an unknown result was answered with %v", err)
				}
				resp := w.must(s.message(id)).(*chatv1.SendResponse)
				if resp.Result != chatv1.SendResult_SEND_RESULT_SAVED && resp.Result != chatv1.SendResult_SEND_RESULT_DUPLICATE {
					t.Fatalf("result %v", resp.Result)
				}
				s.last = id
				w.send(s)
				if list := w.store.InLog(w.owner); len(list) != 2 || list[0].EntryId != id || list[0].Seq == list[1].Seq {
					t.Errorf("entries %v", list)
				}
			})
		})
	}
}

// Many senders write while the store fails at random before, after or during
// each call, and masters replace each other without the old one noticing.
func TestNothingIsLostWhateverFails(t *testing.T) {
	t.Parallel()
	for name, split := range modes {
		for seed := range uint64(60) {
			t.Run(fmt.Sprintf("%s/%d", name, seed), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) { chaos(t, seed, split) })
			})
		}
	}
}

func chaos(t *testing.T, seed uint64, split userlog.Split) {
	w := newWorld(t, split)
	var mu sync.Mutex // guards rnd
	rnd := rand.New(rand.NewPCG(seed, 2))
	random := func(n int) int { mu.Lock(); defer mu.Unlock(); return rnd.IntN(n) }
	var late sync.WaitGroup
	healthy := false
	w.store.Around = func(operation string, do func() error) error {
		time.Sleep(time.Duration(random(5)) * time.Millisecond)
		mu.Lock()
		ok := healthy
		mu.Unlock()
		if ok {
			return do()
		}
		switch random(12) {
		case 0:
			return actor.ErrUnknown
		case 1:
			_ = do()
			return actor.ErrUnknown
		case 2:
			if operation != "write" && operation != "claim" && operation != "write_plain" {
				return actor.ErrUnknown
			}
			late.Go(func() { time.Sleep(time.Duration(random(3000)) * time.Millisecond); _ = do() })
			return actor.ErrUnknown
		}
		return do()
	}
	masters := []*actor.Registry{w.master(1)}
	newest := func() *actor.Registry { mu.Lock(); defer mu.Unlock(); return masters[len(masters)-1] }
	do := func(op actor.Op) any {
		for {
			r := newest()
			if random(4) == 0 { // a caller that has not heard of the new master
				mu.Lock()
				r = masters[rnd.IntN(len(masters))]
				mu.Unlock()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			answer, err := r.Do(ctx, w.owner, op)
			cancel()
			if err == nil {
				return answer
			}
			time.Sleep(time.Duration(random(100)) * time.Millisecond)
		}
	}
	do(actor.RegisterDevice{Device: w.phone, Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})

	const senders, each = 4, 30
	want := map[string][]string{}
	var wg sync.WaitGroup
	for range senders {
		s := newSender()
		var ids []string
		for range each {
			ids = append(ids, uuid.NewString())
		}
		want[s.user] = ids
		wg.Go(func() {
			for i := 0; i < len(ids); i++ {
				s.last = ""
				if i > 0 {
					s.last = ids[i-1]
				}
				resp := do(s.message(ids[i])).(*chatv1.SendResponse)
				switch resp.Result {
				case chatv1.SendResult_SEND_RESULT_SAVED, chatv1.SendResult_SEND_RESULT_DUPLICATE:
				case chatv1.SendResult_SEND_RESULT_PREV_MISSING:
					// An old master that does not know yet. Like the app, send
					// everything again that follows the message it has.
					i = slices.Index(ids, resp.LastId)
				default:
					t.Errorf("result %v", resp.Result)
				}
			}
		})
	}
	wg.Go(func() {
		for epoch := int64(2); epoch < 6; epoch++ {
			time.Sleep(time.Duration(random(1500)) * time.Millisecond)
			r := w.master(epoch)
			mu.Lock()
			masters = append(masters, r)
			mu.Unlock()
		}
	})
	wg.Wait()
	late.Wait()
	mu.Lock()
	healthy = true
	mu.Unlock()
	time.Sleep(2 * time.Minute) // the last tasks are sent

	got := map[string][]string{}
	seen := map[int64]bool{}
	for _, e := range w.store.InLog(w.owner) {
		m := e.GetMessage()
		got[m.SenderId] = append(got[m.SenderId], m.MessageId)
		if seen[e.Seq] {
			t.Error("a seq was used twice")
		}
		seen[e.Seq] = true
	}
	for user, ids := range want {
		if !slices.Equal(got[user], ids) {
			t.Errorf("seed %d: %d messages of a sender, want %d in order, each once", seed, len(got[user]), len(ids))
		}
	}
	do(actor.Wake{}) // the sweep
	time.Sleep(2 * time.Minute)
	copies := map[string]bool{}
	w.mu.Lock()
	for _, task := range w.kafka {
		if c := task.GetCopy(); c != nil {
			copies[c.Message.MessageId] = true
		}
	}
	w.mu.Unlock()
	if len(copies) != senders*each || w.tasksLeft() != 0 {
		t.Errorf("seed %d: %d copies were sent, want %d", seed, len(copies), senders*each)
	}
	for _, r := range masters {
		r.Close()
	}
}

func TestLogsHaveNoText(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := newSender()
		w.send(s)
		w.store.Around = func(string, func() error) error { return actor.ErrUnknown }
		w.set(func() { w.down = true })
		_, _ = w.actors.Do(t.Context(), w.owner, s.message(uuid.NewString()))
		time.Sleep(time.Minute)
		w.actors.Close()
		if text := w.logs.String(); text == "" || strings.Contains(text, secret) {
			t.Errorf("logs: %s", text)
		}
	})
}
