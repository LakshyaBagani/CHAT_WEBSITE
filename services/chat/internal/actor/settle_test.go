package actor_test

import (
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
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// others are Kafka, its workers and the logs of all other users.
type others struct {
	mu      sync.Mutex
	masters []*actor.Registry   // that get reports
	groups  map[string][]string // members without the owner of the log
	logs    map[string][]string // ids of copies by user, in the order in which they came
	ticks   map[string]int      // that a user got
	away    map[string]bool     // nobody is the master of these users
	broken  func() bool         // the members of a group cannot be read

	down   bool                    // Kafka takes nothing
	silent bool                    // Kafka does not say how far the workers are
	lose   func(userlog.Task) bool // the record is gone, or its report
	lag    bool                    // the workers stand still
	answer time.Duration           // that Kafka takes to confirm
	report time.Duration           // that a report takes
	takes  time.Duration           // that a direct try takes
	places time.Duration           // that a direct try waits before it begins
	waits  []record
	read   int64
	last   int64

	sent, given []try
	waited      userlog.Task // the last one that waited for a place
	gaveUp      int          // that did not get one
}

type record struct {
	user userlog.UserID
	task userlog.Task
	at   int64
}

type try struct {
	userlog.Task
	at time.Time
}

func (t try) event() string {
	return t.GetCopy().GetMeta().GetEventId() + t.GetReceipts().GetMeta().GetEventId()
}

func newOthers() *others {
	return &others{groups: map[string][]string{}, logs: map[string][]string{}, ticks: map[string]int{}, away: map[string]bool{},
		report: 5 * time.Millisecond, takes: 3 * time.Millisecond}
}

func (o *others) set(f func()) { o.mu.Lock(); defer o.mu.Unlock(); f() }

func (o *others) Send(_ context.Context, u userlog.UserID, tasks []userlog.Task) (map[string]actor.Place, error) {
	o.mu.Lock()
	if o.down {
		o.mu.Unlock()
		return nil, errors.New("kafka is down")
	}
	taken := map[string]actor.Place{}
	for _, t := range tasks {
		o.last++
		taken[t.Key] = actor.Place{Topic: "tasks", Offset: o.last}
		if !t.Report {
			continue
		}
		o.sent = append(o.sent, try{t, time.Now()})
		o.waits = append(o.waits, record{u, t, o.last})
	}
	takes := o.answer
	o.mu.Unlock()
	time.AfterFunc(5*time.Millisecond, o.work)
	time.Sleep(takes)
	return taken, nil
}

// work lets the workers read what is in Kafka.
func (o *others) work() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.lag {
		return
	}
	told := map[userlog.UserID][]actor.Report{} // a server sends what it has for a master at once
	for _, r := range o.waits {
		o.read = r.at + 1
		if o.lose != nil && o.lose(r.task) {
			continue
		}
		told[r.user] = append(told[r.user], actor.Report{EventID: try{Task: r.task}.event(), Left: o.bring(r.task)})
	}
	o.waits = nil
	time.AfterFunc(o.report, func() {
		for user, reports := range told {
			o.settle(user, reports)
		}
	})
}

func (o *others) tell(u userlog.UserID, t userlog.Task, left []string) {
	o.settle(u, []actor.Report{{EventID: try{Task: t}.event(), Left: left}})
}

func (o *others) settle(u userlog.UserID, reports []actor.Report) {
	var masters []*actor.Registry
	o.set(func() { masters = slices.Clone(o.masters) })
	for _, m := range masters {
		m.Settle(u, reports)
	}
}

// bring does what the logs do: a copy that must follow another one is refused if
// that one is not there. The caller holds the lock.
func (o *others) bring(t userlog.Task) (left []string) {
	if ticks := t.GetReceipts(); ticks != nil {
		if o.away[ticks.ToUserId] {
			return []string{ticks.ToUserId}
		}
		o.ticks[ticks.ToUserId]++
		return nil
	}
	targets := t.Left
	if targets == nil {
		if targets = []string{t.GetCopy().Message.SenderId}; t.GetCopy().GetGroup() != nil {
			targets = o.groups[t.GetCopy().GetGroup().GroupId]
		}
	}
	for _, user := range targets {
		id := t.GetCopy().Message.MessageId
		switch {
		case o.away[user], t.After != "" && !slices.Contains(o.logs[user], t.After):
			left = append(left, user)
		case !slices.Contains(o.logs[user], id):
			o.logs[user] = append(o.logs[user], id)
		}
	}
	return left
}

func (o *others) Give(ctx context.Context, _ userlog.UserID, t userlog.Task) ([]string, error) {
	var takes, places time.Duration
	o.set(func() { takes, places, o.waited = o.takes, o.places, t })
	if places > 0 {
		select {
		case <-ctx.Done():
			o.set(func() { o.gaveUp++ })
			return nil, ctx.Err()
		case <-time.After(places):
		}
	}
	time.Sleep(takes)
	o.mu.Lock()
	defer o.mu.Unlock()
	o.given = append(o.given, try{t, time.Now()})
	if o.broken != nil && o.broken() {
		return nil, errors.New("cannot read the members")
	}
	return o.bring(t), nil
}

func (o *others) Passed(p actor.Place) (passed, known bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return p.Offset < o.read, !o.silent
}

// placeless returns the last try that waited for a place, and how many did not get one.
func (o *others) placeless() (last userlog.Task, n int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.waited, o.gaveUp
}

func (o *others) tries() []try   { o.mu.Lock(); defer o.mu.Unlock(); return slices.Clone(o.given) }
func (o *others) records() []try { o.mu.Lock(); defer o.mu.Unlock(); return slices.Clone(o.sent) }
func (o *others) got(u string) []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.logs[u])
}

// serveWith makes the actors of a server that has just taken this number.
func (w *world) serveWith(epoch int64, o *others, budget int64) *actor.Registry {
	m := metrics.New(prometheus.NewRegistry())
	r := actor.NewRegistry(w.config, actor.Deps{
		Log: w.store, Plain: w.store, Hints: w.store, Devices: w, Routes: w, Tasks: o, Users: w, Slaves: w, Metrics: m,
		Logger: slog.New(slog.NewJSONHandler(&w.logs, nil)),
	}, w.mastership(epoch), actor.NewBudget(budget, m))
	o.set(func() { o.masters = append(o.masters, r) })
	return r
}

// runJournal starts a master with the journal, for a user with a phone that is
// connected.
func runJournal(t *testing.T, test func(t *testing.T, w *world, o *others)) {
	t.Helper()
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w, o := newWorld(t, userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}), newOthers()
		w.actors = w.serveWith(1, o, 64<<20)
		defer func() { w.actors.Close() }()
		w.must(actor.RegisterDevice{Device: w.phone, Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})
		w.connect("c1")
		w.attach("c1")
		synctest.Wait()
		test(t, w, o)
	})
}

// chat is a group in which only the owner of the log writes.
type chat struct {
	w    *world
	id   string
	last string
}

func (w *world) group(o *others, members ...string) *chat {
	c := &chat{w: w, id: uuid.NewString()}
	o.set(func() { o.groups[c.id] = members })
	return c
}

func (c *chat) send() string {
	c.w.t.Helper()
	id := uuid.NewString()
	resp := c.w.must(actor.Send{Send: userlog.Send{Chat: userlog.Group(c.id), SendRequest: &chatv1.SendRequest{
		Sender:    &chatv1.Sender{UserId: c.w.owner.String(), DeviceId: c.w.phone.String()},
		MessageId: id, PrevId: c.last,
		Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: secret}}},
	}}}).(*chatv1.SendResponse)
	if resp.Result != chatv1.SendResult_SEND_RESULT_SAVED {
		c.w.t.Fatalf("result %v", resp.Result)
	}
	c.last = id
	return id
}

func users(n int) (ids []string) {
	for range n {
		ids = append(ids, uuid.NewString())
	}
	return ids
}

func want[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("%s: got %v, want %v", what, got, want)
	}
}

// atRest checks that nothing is left of the work, and that the actor goes away once
// the phone has confirmed everything.
func (w *world) atRest() {
	w.t.Helper()
	time.Sleep(time.Minute)
	synctest.Wait()
	w.ackAll("c1")
	time.Sleep(time.Hour)
	synctest.Wait()
	if w.tasksLeft() != 0 || w.actors.Has(w.owner) || w.store.Hints(w.owner) != 0 {
		w.t.Errorf("%d tasks, %d hints, an actor: %v", w.tasksLeft(), w.store.Hints(w.owner), w.actors.Has(w.owner))
	}
}

func TestReportFinishesTheWork(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		s := newSender()
		w.send(s)
		synctest.Wait()
		w.ackAll("c1")
		time.Sleep(32 * time.Second) // there was no other write that could say it
		want(t, "unfinished", w.tasksLeft(), 0)
		w.atRest()
		want(t, "records", len(o.records()), 2) // the copy for the sender, and his tick
		want(t, "direct tries", len(o.tries()), 0)
		want(t, "ticks", o.ticks[s.user], 1)
	})
}

// The numbers for the monitoring do not wait for the write that deletes the rows. If
// they did, every server would seem to be half a minute behind.
func TestFinishedWorkIsNotCounted(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		o.set(func() { o.lag = true })
		s := newSender()
		w.send(s)
		synctest.Wait()
		w.ackAll("c1")
		began := time.Now()
		time.Sleep(3 * time.Second)
		waiting, oldest := w.actors.Tasks()
		want(t, "waiting for the workers", waiting, 2)
		if age := time.Since(oldest); age < time.Since(began) || age > 4*time.Second {
			t.Errorf("the oldest one is %v old", age)
		}
		o.set(func() { o.lag = false })
		o.work()
		time.Sleep(100 * time.Millisecond)
		waiting, oldest = w.actors.Tasks()
		want(t, "after the reports", waiting, 0)
		want(t, "the oldest one is known", !oldest.IsZero(), false)
		if w.tasksLeft() == 0 {
			t.Error("the rows are gone already, so this test shows nothing")
		}
	})
}

// One member cannot be reached. The others get everything at once, and only he is
// asked again, and only for the first message that he is without.
func TestOneMemberWithoutAMaster(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		members := users(5)
		o.set(func() { o.away[members[0]] = true })
		c, other := w.group(o, members...), w.group(o, members[1:]...)
		var ids []string
		for range 50 {
			ids = append(ids, c.send())
			other.send()
		}
		time.Sleep(10 * time.Second)
		for _, m := range members[1:] {
			want(t, "messages of a member", len(o.got(m)), 100)
		}
		time.Sleep(10 * time.Minute)
		tries := o.tries()
		if n := len(tries); n < 15 || n > 60 {
			t.Errorf("%d direct tries in 10 minutes", n)
		}
		for _, g := range tries {
			want(t, "asked", g.Left, members[:1])
			want(t, "message", g.GetCopy().Message.MessageId, ids[0])
		}
		want(t, "records", len(o.records()), 100)
		o.set(func() { delete(o.away, members[0]) })
		time.Sleep(32 * time.Second)
		if !slices.Equal(o.got(members[0]), ids) {
			t.Error("the messages came in another order, or not all")
		}
		want(t, "more tries", len(o.tries())-len(tries), 50)
		w.atRest()
	})
}

func TestKafkaLosesARecord(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		o.set(func() { o.lose = func(userlog.Task) bool { return true } })
		s := newSender()
		start := time.Now()
		w.send(s)
		synctest.Wait()
		w.ackAll("c1")
		w.atRest()
		tries := o.tries()
		want(t, "direct tries", len(tries), 2)
		for _, g := range tries {
			if after := g.at.Sub(start); after < 10*time.Second || after > 20*time.Second || g.Left != nil {
				t.Errorf("a try after %v for %v", after, g.Left)
			}
		}
		want(t, "ticks", o.ticks[s.user], 1)
		want(t, "copies", len(o.got(s.user)), 1)
	})
}

func TestKafkaDoesNotAnswer(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		o.set(func() { o.lag, o.silent = true, true })
		start := time.Now()
		w.send(newSender())
		w.atRest()
		tries := o.tries()
		want(t, "direct tries", len(tries), 2) // the copy, and later its tick
		if after := tries[0].at.Sub(start); after < 30*time.Second || after > 40*time.Second {
			t.Errorf("a try after %v", after)
		}
	})
}

// Slow workers do not get more to do.
func TestWorkersAreSlowForAnHour(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		o.set(func() { o.lag = true })
		m := users(3)
		c := w.group(o, m...)
		var ids []string
		for range 120 {
			ids = append(ids, c.send())
			time.Sleep(30 * time.Second)
		}
		want(t, "records", len(o.records()), 120)
		o.set(func() { o.lag = false })
		o.work()
		w.atRest()
		want(t, "records", len(o.records()), 120)
		want(t, "direct tries", len(o.tries()), 0)
		want(t, "messages", o.got(m[2]), ids)
	})
}

func TestKafkaIsDown(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		o.set(func() { o.down = true })
		m := users(3)
		c := w.group(o, m...)
		var ids []string
		for range 20 {
			ids = append(ids, c.send())
		}
		w.send(newSender()) // its notification needs Kafka
		time.Sleep(time.Second)
		want(t, "messages", o.got(m[1]), ids)
		want(t, "direct tries", len(o.tries()), 21)
		time.Sleep(31 * time.Second)
		want(t, "unfinished", w.tasksLeft(), 1)
		o.set(func() { o.down = false })
		w.ackAll("c1")
		w.atRest()
	})
}

// The first of two copies has not reached anybody, because the members could not
// be read. The second one waits for it, and costs no call.
// Each try waits for a write in the log of somebody else. Somebody who is in many
// chats must not wait for them one after the other.
func TestDirectTriesOfManyChats(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		o.set(func() { o.down, o.takes = true, 100*time.Millisecond })
		var chats []*chat
		var members []string
		for range 16 {
			member := users(1)
			members = append(members, member...)
			chats = append(chats, w.group(o, member...))
		}
		sent := map[string][]string{}
		for range 5 {
			for i, c := range chats {
				sent[members[i]] = append(sent[members[i]], c.send())
			}
		}
		time.Sleep(3 * time.Second) // one after the other they need 8 s
		for _, m := range members {
			if !slices.Equal(o.got(m), sent[m]) {
				t.Errorf("a member has %d of 5 messages, or another order", len(o.got(m)))
			}
		}
		w.atRest()
	})
}

func TestALaterCopyWaitsForTheFirst(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		broken := true
		o.set(func() { o.down, o.broken = true, func() bool { return broken } })
		m := users(3)
		c := w.group(o, m...)
		ids := []string{c.send(), c.send(), c.send()}
		time.Sleep(time.Minute)
		for _, g := range o.tries() {
			want(t, "message", g.GetCopy().Message.MessageId, ids[0])
		}
		o.set(func() { broken = false })
		time.Sleep(30*time.Second + 100*time.Millisecond)
		want(t, "messages", o.got(m[0]), ids)
		w.atRest()
	})
}

// A member who joins after a message that is still open has nothing to wait for.
func TestAMemberJoinsBetweenTwoCopies(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		m := users(3)
		o.set(func() { o.away[m[0]] = true })
		c := w.group(o, m[:2]...)
		c.send()
		time.Sleep(time.Second)
		o.set(func() { o.groups[c.id] = m })
		second := c.send()
		time.Sleep(time.Second)
		want(t, "messages of the new member", o.got(m[2]), []string{second})
		o.set(func() { delete(o.away, m[0]) })
		w.atRest()
		want(t, "messages of the other", len(o.got(m[0])), 2)
	})
}

func TestReportBeforeKafkaHasAnswered(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		m := users(2)
		o.set(func() { o.answer, o.away[m[0]] = time.Second, true })
		c := w.group(o, m...)
		c.send()
		time.Sleep(900 * time.Millisecond)
		if len(o.tries()) == 0 {
			t.Error("the actor waits for Kafka's answer")
		}
		o.set(func() { delete(o.away, m[0]) })
		c.send()
		w.group(o, m[1]).send()
		w.atRest()
		want(t, "records", len(o.records()), 3)
		for _, g := range o.tries() { // the second message has reached everybody through Kafka, or waits for the first
			want(t, "asked", g.Left, m[:1])
		}
	})
}

// So much has to be done directly that a try waits a minute for its place. Giving up
// before would only mean to wait again, and with everybody doing that nothing at all
// would get done.
func TestADirectTryWaitsForItsPlace(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		o.set(func() { o.down, o.places = true, time.Minute })
		m := users(2)
		first, second := w.group(o, m...).send(), w.group(o, m...).send()
		time.Sleep(2*time.Minute + time.Second)
		both := o.got(m[0]) // of two chats, so in any order
		slices.Sort(both)
		want(t, "messages", both, slices.Sorted(slices.Values([]string{first, second})))
		if _, n := o.placeless(); n != 0 {
			t.Errorf("%d tries without a place", n)
		}
		want(t, "direct tries", len(o.tries()), 2)

		// A worker brings the copy meanwhile: the place is for others.
		w.group(o, m...).send()
		time.Sleep(time.Second)
		third, _ := o.placeless()
		o.tell(w.owner, third, nil)
		time.Sleep(time.Second)
		if _, n := o.placeless(); n != 1 {
			t.Errorf("%d tries without a place, want 1", n)
		}
		want(t, "direct tries", len(o.tries()), 2)
		w.atRest()
	})
}

// A worker that was only slow brings the copy while the direct try runs.
func TestReportDuringADirectTry(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		o.set(func() { o.lag, o.silent, o.takes = true, true, 10*time.Second })
		c := w.group(o, users(2)...)
		c.send()
		c.send()
		time.Sleep(38 * time.Second)
		want(t, "tries that are over", len(o.tries()), 0)
		o.set(func() { o.lag = false })
		o.work()
		time.Sleep(32 * time.Second)
		want(t, "unfinished", w.tasksLeft(), 0)
		w.atRest()
		want(t, "direct tries", len(o.tries()), 1)
	})
}

// Reports can come twice, late, for something else, or with more people than are
// still left.
func TestReportsThatChangeNothing(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		m := users(3)
		o.set(func() { o.away[m[0]], o.away[m[1]] = true, true })
		c := w.group(o, m...)
		c.send()
		time.Sleep(time.Second)
		o.set(func() { delete(o.away, m[1]) })
		time.Sleep(30 * time.Second)
		event := o.records()[0].event()
		w.actors.Settle(w.owner, []actor.Report{{EventID: uuid.NewString()}, {EventID: ""}, {EventID: event, Left: m}})
		time.Sleep(time.Minute)
		tries := o.tries()
		want(t, "asked in the end", tries[len(tries)-1].Left, m[:1])
		want(t, "unfinished", w.tasksLeft(), 1)
		w.actors.Settle(w.owner, []actor.Report{{EventID: event}, {EventID: event, Left: m}})
		time.Sleep(32 * time.Second)
		want(t, "unfinished", w.tasksLeft(), 0)

		if w.actors.Settle(userlog.UserID(uuid.New()), []actor.Report{{EventID: event}}) {
			t.Error("a user without an actor took a report")
		}
		w.atRest()
		if w.actors.Settle(w.owner, []actor.Report{{EventID: event}}) || w.actors.Has(w.owner) {
			t.Error("a report has started an actor")
		}
	})
}

// Everything about the way of the tasks is only in memory. A new master begins
// again with Kafka, wherever the old one was.
func TestNewMasterRepeatsWhatIsOpen(t *testing.T) {
	for name, before := range map[string]func(o *others, m []string){
		"in Kafka": func(o *others, _ []string) { o.lag = true },
		"lost":     func(o *others, _ []string) { o.lose = func(userlog.Task) bool { return true } },
		"direct":   func(o *others, m []string) { o.away[m[0]] = true },
		"down":     func(o *others, m []string) { o.down, o.broken = true, func() bool { return true } },
	} {
		t.Run(name, func(t *testing.T) {
			runJournal(t, func(t *testing.T, w *world, o *others) {
				m := users(3)
				o.set(func() { before(o, m) })
				c := w.group(o, m...)
				ids := []string{c.send(), c.send(), c.send()}
				time.Sleep(12 * time.Second)
				w.actors.Close()
				o.set(func() {
					o.lag, o.lose, o.down, o.broken = false, nil, false, nil
					clear(o.away)
				})
				w.actors = w.serveWith(2, o, 64<<20)
				w.must(actor.Wake{})
				time.Sleep(5 * time.Second)
				for _, member := range m {
					want(t, "messages", o.got(member), ids)
				}
				w.atRest()
			})
		})
	}
}

// If the log is loaded again, Kafka does not get the open tasks once more.
func TestLoadingAgainKeepsWhatIsKnown(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		m := users(2)
		o.set(func() { o.away[m[0]] = true })
		c := w.group(o, m...)
		ids := []string{c.send(), c.send(), c.send()}
		time.Sleep(time.Second)
		failed := false
		w.store.Around = func(operation string, do func() error) error {
			if operation == "write" && !failed {
				failed = true
				return actor.ErrUnknown
			}
			return do()
		}
		if _, err := w.actors.Do(t.Context(), w.owner, newSender().message(uuid.NewString())); err == nil {
			t.Fatal("the message was saved")
		}
		time.Sleep(time.Minute)
		if !failed {
			t.Fatal("no write has failed")
		}
		want(t, "records", len(o.records()), 3)
		o.set(func() { delete(o.away, m[0]) })
		w.atRest()
		want(t, "messages", o.got(m[0]), ids)
	})
}

// An actor with open copies stays, also when the memory is needed: the sweep would
// start it again, and it would give everything to Kafka again.
func TestOpenWorkIsNotEvicted(t *testing.T) {
	runJournal(t, func(t *testing.T, w *world, o *others) {
		w.actors.Close()
		w.actors = w.serveWith(2, o, 1)
		m := users(1)
		o.set(func() { o.away[m[0]] = true })
		w.group(o, m...).send()
		for range 5 {
			time.Sleep(time.Minute)
			w.must(actor.Wake{})
		}
		want(t, "records", len(o.records()), 1)
		o.set(func() { delete(o.away, m[0]) })
		w.atRest()
	})
}

// Whatever fails, every member gets every message, in the order of each chat, and
// Kafka gets each only once.
func TestRandomTroubleBetweenTheLogs(t *testing.T) {
	for seed := range uint64(60) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			runJournal(t, func(t *testing.T, w *world, o *others) {
				r, trouble := rand.New(rand.NewPCG(seed, 1)), rand.New(rand.NewPCG(seed, 2))
				everybody := users(6)
				var chats []*chat
				sent := map[string][]string{}
				for i := range 3 {
					chats = append(chats, w.group(o, everybody[i:i+4]...))
				}
				people := []*sender{newSender(), newSender()}
				lost := map[string]bool{}
				o.set(func() {
					o.lose = func(t userlog.Task) bool { return lost[try{Task: t}.event()] }
					o.broken = func() bool { return trouble.IntN(5) == 0 }
				})
				for range 120 {
					switch n := r.IntN(12); {
					case n < 5:
						c := chats[r.IntN(len(chats))]
						sent[c.id] = append(sent[c.id], c.send())
					case n < 7:
						s := people[r.IntN(len(people))]
						sent[s.user] = append(sent[s.user], w.send(s))
					case n == 7:
						w.ackAll("c1")
					case n == 8:
						who := append(everybody, people[0].user)[r.IntN(7)]
						o.set(func() { o.away[who] = !o.away[who] })
					case n == 9:
						o.set(func() { o.down = !o.down })
					case n == 10:
						o.set(func() { o.lag, o.silent = r.IntN(2) == 0, r.IntN(2) == 0 })
						o.work()
					case n == 11:
						o.set(func() {
							for _, waits := range o.waits {
								lost[try{Task: waits.task}.event()] = r.IntN(2) == 0
							}
							o.report = time.Duration(r.IntN(2000)) * time.Millisecond
						})
					}
					time.Sleep(time.Duration(r.IntN(4)*r.IntN(4)) * time.Second)
				}
				o.set(func() {
					clear(o.away)
					o.down, o.silent, o.lag, o.broken = false, false, false, nil
				})
				o.work()
				w.ackAll("c1")
				w.atRest()
				for _, c := range chats {
					for _, member := range o.groups[c.id] {
						of := slices.DeleteFunc(o.got(member), func(id string) bool { return !slices.Contains(sent[c.id], id) })
						if !slices.Equal(of, sent[c.id]) {
							t.Errorf("a member has %d of %d messages, or in another order", len(of), len(sent[c.id]))
						}
					}
				}
				for _, s := range people {
					if !slices.Equal(o.got(s.user), sent[s.user]) {
						t.Errorf("a sender has %d of %d own messages, or in another order", len(o.got(s.user)), len(sent[s.user]))
					}
				}
				events := map[string]bool{}
				for _, s := range o.records() {
					if events[s.event()] {
						t.Error("Kafka got a task twice")
					}
					events[s.event()] = true
				}
				if strings.Contains(w.logs.String(), secret) {
					t.Error("a log line has the text of a message")
				}
			})
		})
	}
}
