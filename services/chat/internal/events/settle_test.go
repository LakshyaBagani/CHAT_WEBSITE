package events

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// settler keeps the reports.
type settler struct {
	mu   sync.Mutex
	done []*chatv1.Settled
}

func (s *settler) Settle(_ context.Context, done []*chatv1.Settled) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = append(s.done, done...)
}

// take returns the reports since the last call.
func (s *settler) take() []*chatv1.Settled {
	s.mu.Lock()
	defer s.mu.Unlock()
	done := s.done
	s.done = nil
	return done
}

// list is a member list that says everything.
type list struct {
	access.GroupAcl
	err error
}

func (l *list) AllMembers(_ context.Context, _ string, atLeast int64) (access.GroupAcl, error) {
	if l.err == nil && l.Version < atLeast {
		return access.GroupAcl{}, errors.New("too old")
	}
	return l.GroupAcl, l.err
}

func listOf(users ...string) *list {
	l := &list{GroupAcl: access.GroupAcl{Known: true, Version: 3, Roles: map[string]access.Role{}, JoinedMs: map[string]int64{}}}
	for _, u := range users {
		l.Roles[u] = access.Member
	}
	return l
}

func reporting(l Logs, m Members) (FanoutDeps, *settler) {
	d, s := deps(l, m), &settler{}
	d.Settler = s
	return d, s
}

func TestWorkerReportsWhoIsLeft(t *testing.T) {
	t.Parallel()
	const saved = 1_000_000
	us := ids(5)
	sender, down, early, late, fine := us[0], us[1], us[2], us[3], us[4]
	earlier := uuid.NewString()
	for _, tt := range []struct {
		name    string
		change  func(*chatv1.CopyTask, *list)
		want    []string // who is left
		got     []string
		nothing bool // no report at all
	}{
		{name: "everybody", want: []string{down}, got: []string{early, late, fine}},
		{name: "after another one", want: []string{down, early, late}, got: []string{fine},
			change: func(c *chatv1.CopyTask, _ *list) { c.AfterMessageId = earlier }},
		{name: "only some", got: []string{fine},
			change: func(c *chatv1.CopyTask, _ *list) { c.OnlyUserIds = []string{fine, sender, uuid.NewString()} }},
		{name: "joined later", want: []string{down}, got: []string{early, fine},
			change: func(_ *chatv1.CopyTask, l *list) {
				l.JoinedMs[late], l.JoinedMs[early] = saved+20_000, saved+3_000 // a clock that is 3 s ahead
			}},
		{name: "nobody is there", change: func(_ *chatv1.CopyTask, l *list) { l.Roles = map[string]access.Role{sender: access.Admin} }},
		{name: "group is deleted", change: func(_ *chatv1.CopyTask, l *list) { *l = list{err: fmt.Errorf("load: %w", access.ErrNotFound)} }},
		{name: "members are not known", nothing: true, change: func(_ *chatv1.CopyTask, l *list) { l.err = errors.New("away") }},
		{name: "list is too old", nothing: true, change: func(c *chatv1.CopyTask, _ *list) { c.GetGroup().Version = 4 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			l, m := newLogs(down), listOf(us...)
			l.got[fine] = []*chatv1.LogEntry{{EntryId: earlier}}
			task := groupCopy(sender)
			task.Report, task.Message.SavedAtMs, task.GetGroup().Version = true, saved, 3
			if tt.change != nil {
				tt.change(task, m)
			}
			d, reports := reporting(l, m)
			p := &producer{}
			start := time.Now()
			if err := Copies(d, p, tel()).Handle(t.Context(), []*chatv1.CopyTask{task}); err != nil {
				t.Fatal(err)
			}
			if len(p.got) != 0 || time.Since(start) >= firstWait/2 {
				t.Errorf("%d records in the retry topic after %v", len(p.got), time.Since(start))
			}
			done := reports.take()
			if tt.nothing {
				if len(done) != 0 || l.calls != 0 {
					t.Errorf("reports %v, %d calls", done, l.calls)
				}
				return
			}
			if len(done) != 1 || done[0].UserId != sender || done[0].EventId != task.Meta.EventId {
				t.Fatalf("reports %v", done)
			}
			same(t, "left", done[0].LeftUserIds, tt.want)
			var got []string
			for _, u := range l.users() {
				if e := l.got[u]; e[len(e)-1].EntryId == task.Message.MessageId {
					got = append(got, u)
				}
			}
			same(t, "got it", got, tt.got)
			if l.calls > 2 { // one for each shard
				t.Errorf("%d calls", l.calls)
			}
		})
	}
}

// The master is given a report only by a worker that has really tried.
func TestNoReportWhenAWorkerStops(t *testing.T) {
	t.Parallel()
	us := ids(2)
	d, reports := reporting(newLogs(us...), listOf(us...))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	task, ticks := groupCopy(us[0]), tick(us[0], us[1], 1)
	task.Report, ticks.Report = true, true
	if err := Copies(d, nil, tel()).Handle(ctx, []*chatv1.CopyTask{task}); !errors.Is(err, context.Canceled) {
		t.Errorf("copy: %v", err)
	}
	if err := Receipts(d).Handle(ctx, []*chatv1.ReceiptBatch{ticks}); !errors.Is(err, context.Canceled) {
		t.Errorf("ticks: %v", err)
	}
	if done := reports.take(); len(done) != 0 {
		t.Errorf("reports %v", done)
	}
}

func tick(from, to string, at int64) *chatv1.ReceiptBatch {
	return &chatv1.ReceiptBatch{Meta: &commonv1.EventMeta{EventId: uuid.NewString()}, ToUserId: to,
		Receipts: []*chatv1.Receipt{{Chat: userlog.Direct(from), FromUserId: from, Kind: chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED,
			UpTo: &commonv1.Position{SavedAtMs: at, MessageId: "m"}}}}
}

// Ticks of several masters for one user are one entry, and each master hears of
// its own. Records of a server without the journal are not mixed with them.
func TestTicksAreReportedToEachMaster(t *testing.T) {
	t.Parallel()
	us := ids(4)
	a, b, old, to := us[0], us[1], us[2], us[3]
	for _, down := range []bool{false, true} {
		l := newLogs()
		d, reports := reporting(l, nil)
		batches := []*chatv1.ReceiptBatch{tick(a, to, 1), tick(old, to, 2), tick(b, to, 3), tick(a, to, 4), {ToUserId: to, Report: true}}
		for i, batch := range batches {
			batch.Report = i != 1
		}
		var left []string
		if l.down[to] = down; down {
			batches, left = slices.Delete(batches, 1, 2), []string{to} // the old one would wait
		}
		if err := Receipts(d).Handle(t.Context(), batches); err != nil {
			t.Fatal(err)
		}
		done := reports.take()
		if len(done) != 3 {
			t.Fatalf("reports %v", done)
		}
		for _, s := range done {
			i := slices.IndexFunc(batches, func(b *chatv1.ReceiptBatch) bool { return b.Meta.GetEventId() == s.EventId })
			if i < 0 || batches[i].Receipts[0].FromUserId != s.UserId || !slices.Equal(s.LeftUserIds, left) {
				t.Errorf("report %v", s)
			}
		}
		if down {
			continue
		}
		if len(l.got[to]) != 2 || len(l.got[to][0].GetReceipts().Receipts) != 2 || l.got[to][1].GetReceipts().Receipts[0].FromUserId != old {
			t.Errorf("entries %v", l.got[to])
		}
		if id := l.got[to][0].EntryId; id == batches[0].Meta.EventId {
			t.Error("an entry with more than one event has the id of one of them")
		}
	}
}

// Ticks of many users go in a few calls. One user who does not get his is not a
// reason to say that the others are without theirs.
func TestTicksOfManyUsers(t *testing.T) {
	t.Parallel()
	us := ids(300)
	from, down := us[0], us[7]
	l := newLogs(down)
	d, reports := reporting(l, nil)
	d.TicksTogether = true
	var batches []*chatv1.ReceiptBatch
	for i, to := range us[1:] {
		batches = append(batches, tick(from, to, int64(i)))
	}
	batches = append(batches, tick(us[1], us[2], 9)) // goes along in the entry of this user
	for _, b := range batches {
		b.Report = true
	}
	if err := Receipts(d).Handle(t.Context(), batches); err != nil {
		t.Fatal(err)
	}
	if l.calls > 6 || l.most > eachItems { // 299 users of two shards
		t.Errorf("%d calls, the largest for %d users", l.calls, l.most)
	}
	if len(l.got) != 298 || len(l.got[us[2]]) != 1 || len(l.got[us[2]][0].GetReceipts().Receipts) != 2 {
		t.Errorf("%d users got ticks, one of them %v", len(l.got), l.got[us[2]])
	}
	done := reports.take()
	if len(done) != len(batches) {
		t.Fatalf("%d reports for %d batches", len(done), len(batches))
	}
	for i, s := range done {
		var left []string
		if batches[i].ToUserId == down {
			left = []string{down}
		}
		if s.EventId != batches[i].Meta.EventId || s.UserId != batches[i].Receipts[0].FromUserId || !slices.Equal(s.LeftUserIds, left) {
			t.Errorf("batch %d: report %v", i, s)
		}
	}
}

func copyTask(key string, c *chatv1.CopyTask) userlog.Task {
	return userlog.Task{Key: key, TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Copy{Copy: c}}, Report: true}
}

// What Kafka gets says what the task says. The saved row stays as it is.
func TestRecordsWithReport(t *testing.T) {
	t.Parallel()
	us := ids(3)
	saved, batch := groupCopy(us[0]), tick(us[0], us[1], 1)
	before, _ := proto.Marshal(saved)
	first, later := copyTask("1", saved), copyTask("2", saved)
	later.After, later.Left = us[1], us[2:]
	ticks := userlog.Task{Key: "3", Report: true, TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{Receipts: batch}}}
	old := copyTask("4", saved)
	old.Report = false
	p := &producer{}
	taken, err := NewTasks(p, tel()).Send(t.Context(), userlog.UserID(uuid.New()), []userlog.Task{first, later, ticks, old})
	if err != nil || len(taken) != 4 || taken["1"].Topic != topicCopies || taken["3"].Topic != topicReceipts {
		t.Fatalf("taken %v: %v", taken, err)
	}
	for i, want := range []func(*chatv1.CopyTask){
		func(c *chatv1.CopyTask) { c.Report = true },
		func(c *chatv1.CopyTask) { c.Report, c.AfterMessageId, c.OnlyUserIds = true, us[1], us[2:] },
		nil,
		func(*chatv1.CopyTask) {},
	} {
		if want == nil {
			continue
		}
		have, c := &chatv1.CopyTask{}, proto.CloneOf(saved)
		want(c)
		if err := proto.Unmarshal(p.got[i].Value, have); err != nil || !proto.Equal(have, c) {
			t.Errorf("record %d: %v, want %v", i, have, c)
		}
	}
	have := &chatv1.ReceiptBatch{}
	if err := proto.Unmarshal(p.got[2].Value, have); err != nil || !have.Report || batch.Report || !proto.Equal(have.Receipts[0], batch.Receipts[0]) {
		t.Errorf("ticks %v", have)
	}
	if after, _ := proto.Marshal(saved); !slices.Equal(before, after) || !slices.Equal(before, p.got[3].Value) {
		t.Error("the saved row has changed, or a record without a report is not that row")
	}
}

// slowKafka answers nothing until it is told to.
type slowKafka struct {
	mu       sync.Mutex
	hang     bool
	fail     error
	records  int
	promises []func()
}

func (k *slowKafka) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.records++
	if err := k.fail; !k.hang {
		go promise(r, err)
		return
	}
	k.promises = append(k.promises, func() { promise(r, nil) })
}

func TestTasksDoNotWaitForKafka(t *testing.T) {
	t.Parallel()
	for name, hang := range map[string]bool{"slow": true, "refuses": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			telemetry := tel()
			synctest.Test(t, func(t *testing.T) {
				k := &slowKafka{hang: hang, fail: errors.New("no")}
				tasks, u := NewTasks(k, telemetry), userlog.UserID(uuid.New())
				copied := copyTask("1", groupCopy(uuid.NewString()))
				send := func(list ...userlog.Task) (taken int, took time.Duration, err error) {
					start := time.Now()
					places, err := tasks.Send(t.Context(), u, list)
					return len(places), time.Since(start), err
				}
				want := time.Duration(0)
				if hang {
					want = reportWait
				}
				if taken, took, err := send(copied, copied); taken != 0 || took != want || err == nil || k.records != 2 {
					t.Fatalf("%d taken after %v, %d records: %v", taken, took, k.records, err)
				}
				// Late answers do no harm.
				for _, answer := range k.promises {
					answer()
				}
				k.hang, k.fail = false, nil
				if taken, took, err := send(copied); taken != 0 || took != 0 || !errors.Is(err, errKafkaRests) || k.records != 2 {
					t.Errorf("while Kafka rests: %d taken after %v, %d records: %v", taken, took, k.records, err)
				}
				link := userlog.Task{Key: "2", TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_MediaLink{MediaLink: &chatv1.MediaLinkChanged{MessageId: "m"}}}}
				if taken, _, _ := send(copied, link); taken != 1 || k.records != 3 {
					t.Errorf("only Kafka can take a link: %d taken, %d records", taken, k.records)
				}
				time.Sleep(kafkaRest)
				if taken, _, err := send(copied); taken != 1 || err != nil {
					t.Errorf("afterwards: %d taken: %v", taken, err)
				}
			})
		})
	}
}

// While Kafka is away, not every user of the server writes a line for each message.
func TestOneWarningWhileKafkaIsAway(t *testing.T) {
	t.Parallel()
	telemetry := tel()
	synctest.Test(t, func(t *testing.T) {
		var lines bytes.Buffer
		d := deps(newLogs(), nil)
		d.Log = slog.New(slog.NewTextHandler(&lines, nil)) // it locks
		k := &slowKafka{fail: errors.New("no broker")}
		tasks := NewTasks(k, telemetry)
		tasks.Connect(d, nil)
		var wg sync.WaitGroup
		for range 100 {
			wg.Go(func() {
				for range 60 {
					if _, err := tasks.Send(t.Context(), userlog.UserID(uuid.New()), []userlog.Task{copyTask("1", groupCopy(uuid.NewString()))}); err == nil {
						t.Error("no error")
					}
					time.Sleep(time.Second)
				}
			})
		}
		wg.Wait()
		if n := strings.Count(lines.String(), "\n"); n != 1 || !strings.Contains(lines.String(), "no broker") {
			t.Errorf("%d lines in a minute: %s", n, lines.String())
		}
	})
}

// While Kafka hangs, only one copy after the other waits for it, not all of them at
// the end of each rest. When it is back, it gets all copies again.
func TestOneCopyLooksForKafka(t *testing.T) {
	t.Parallel()
	telemetry := tel()
	synctest.Test(t, func(t *testing.T) {
		k := &slowKafka{hang: true}
		tasks := NewTasks(k, telemetry)
		send := func(times int) (waited, taken int) {
			var mu sync.Mutex
			var wg sync.WaitGroup
			for range 100 {
				wg.Go(func() {
					for range times {
						start := time.Now()
						places, _ := tasks.Send(t.Context(), userlog.UserID(uuid.New()), []userlog.Task{copyTask("1", groupCopy(uuid.NewString()))})
						mu.Lock()
						taken += len(places)
						if time.Since(start) > 0 {
							waited++
						}
						mu.Unlock()
						time.Sleep(100 * time.Millisecond)
					}
				})
			}
			wg.Wait()
			return waited, taken
		}
		if waited, taken := send(600); waited < 105 || waited > 110 || taken != 0 { // 100 at the beginning
			t.Errorf("in a minute without Kafka %d copies waited for it, and it took %d", waited, taken)
		}
		k.mu.Lock()
		k.hang = false
		k.mu.Unlock()
		time.Sleep(kafkaRest + reportWait)
		send(1) // one of them sees that it is back
		if _, taken := send(1); taken != 100 {
			t.Errorf("Kafka is back and takes %d of 100", taken)
		}
	})
}

// An actor that stops says nothing about Kafka.
func TestAStoppedActorDoesNotStopKafka(t *testing.T) {
	t.Parallel()
	k := &slowKafka{hang: true}
	tasks := NewTasks(k, tel())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := tasks.Send(ctx, userlog.UserID(uuid.New()), []userlog.Task{copyTask("1", groupCopy(uuid.NewString()))}); err == nil {
		t.Error("no error")
	}
	if tasks.kafkaRests() {
		t.Error("the tasks of all others go directly now")
	}
}

// A user misses a copy while newer ones go on. The master gives what is missing
// itself, and the user gets everything in order.
func TestGive(t *testing.T) {
	t.Parallel()
	us := ids(4)
	sender, slow := us[0], us[2]
	l := newLogs(slow)
	d, _ := reporting(l, listOf(us...))
	tasks := NewTasks(&producer{}, tel())
	owner := userlog.UserID(uuid.MustParse(sender))
	if _, err := tasks.Give(t.Context(), owner, copyTask("1", groupCopy(sender))); err == nil {
		t.Error("Give works without Connect")
	}
	tasks.Connect(d, nil)
	give := func(task userlog.Task, want ...string) {
		t.Helper()
		left, err := tasks.Give(t.Context(), owner, task)
		if err != nil {
			t.Fatal(err)
		}
		same(t, "left", left, want)
	}
	one, two := copyTask("1", groupCopy(sender)), copyTask("2", groupCopy(sender))
	give(one, slow)
	l.down[slow] = false
	two.After = one.GetCopy().Message.MessageId
	give(two, slow) // it does not have the first one
	calls := l.calls
	one.Left, two.Left = []string{slow}, []string{slow}
	give(one)
	two.After = ""
	give(two)
	if l.calls != calls+2 {
		t.Errorf("%d calls for one user and two copies", l.calls-calls)
	}
	two.Left = []string{}
	give(two)
	for _, u := range []string{us[1], slow, us[3]} {
		if e := l.got[u]; len(e) != 2 || e[0].EntryId != one.GetCopy().Message.MessageId || e[1].EntryId != two.GetCopy().Message.MessageId {
			t.Errorf("log %v", e)
		}
	}
	if len(l.got[sender]) != 0 {
		t.Error("the sender got his own message")
	}

	// His other devices, and ticks.
	own := groupCopy(sender)
	own.Target = &chatv1.CopyTask_Direct{Direct: &chatv1.DirectCopy{ReceiverId: us[1]}}
	give(copyTask("3", own))
	batch := tick(us[1], sender, 1)
	give(userlog.Task{Key: "4", Report: true, TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{Receipts: batch}}})
	if e := l.got[sender]; len(e) != 2 || e[0].GetMessage().GetChat().GetId() != us[1] || e[1].EntryId != batch.Meta.EventId {
		t.Errorf("log of the sender %v", e)
	}
	link := userlog.Task{TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_MediaLink{MediaLink: &chatv1.MediaLinkChanged{MessageId: "m"}}}}
	if _, err := tasks.Give(t.Context(), owner, link); err == nil {
		t.Error("a media link was given to nobody")
	}
}

// hanging has servers that never answer for some users. Each user has a shard of his own.
type hanging struct {
	*logs
	users map[string]bool
}

func (h hanging) Append(ctx context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult {
	if h.users[items[0].UserId] {
		<-ctx.Done()
		return make([]chatv1.AppendResult, len(items))
	}
	return h.logs.Append(ctx, items)
}

func (h hanging) ShardOf(user string) (shardroute.ShardID, bool) {
	return shardroute.ShardID(user), true
}

// A server that hangs holds up a record only for the time of one call, and only for
// a moment if the others answer.
func TestAHangingServer(t *testing.T) {
	t.Parallel()
	telemetry := tel()
	const sender, fine, stuck, other = "00000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", "30000000-0000-4000-8000-000000000001"
	for name, tt := range map[string]struct {
		stuck, fine []string
		took        time.Duration
	}{
		"half of them answer": {[]string{stuck}, []string{fine}, lastOnes},
		"one of three":        {[]string{stuck, other}, []string{fine}, callLimit}, // perhaps everything is slow now
		"nobody":              {[]string{stuck}, nil, callLimit},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := newLogs()
				away := map[string]bool{}
				for _, u := range tt.stuck {
					away[u] = true
				}
				d, reports := reporting(hanging{l, away}, listOf(append([]string{sender}, append(tt.fine, tt.stuck...)...)...))
				task := groupCopy(sender)
				task.Report = true
				start := time.Now()
				if err := Copies(d, nil, telemetry).Handle(t.Context(), []*chatv1.CopyTask{task}); err != nil {
					t.Fatal(err)
				}
				if took := time.Since(start); took != tt.took {
					t.Errorf("it took %v, want %v", took, tt.took)
				}
				same(t, "left", reports.take()[0].LeftUserIds, tt.stuck)
				same(t, "got it", l.users(), tt.fine)
			})
		})
	}
}

// slowLogs need a second for each call, and each user has a shard of his own.
type slowLogs struct{ *logs }

func (s slowLogs) Append(ctx context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult {
	select {
	case <-time.After(time.Second):
		return s.logs.Append(ctx, items)
	case <-ctx.Done():
		return make([]chatv1.AppendResult, len(items))
	}
}

func (s slowLogs) ShardOf(user string) (shardroute.ShardID, bool) {
	return shardroute.ShardID(user), true
}

// Twenty times more to do than this server can at once: the last ones wait longer
// than a try may take, and still each one is done with its first try.
func TestDirectTriesWaitInOrder(t *testing.T) {
	t.Parallel()
	telemetry := tel()
	synctest.Test(t, func(t *testing.T) {
		const places, all = 4, 80
		l := newLogs()
		d, _ := reporting(slowLogs{l}, nil)
		d.Calls = places
		tasks := NewTasks(nil, telemetry)
		tasks.Connect(d, nil)
		start := time.Now()
		var wg sync.WaitGroup
		for _, u := range ids(all) {
			wg.Go(func() {
				left, err := tasks.Give(t.Context(), userlog.UserID{}, userlog.Task{TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{Receipts: tick(uuid.NewString(), u, 1)}}})
				if err != nil || len(left) != 0 {
					t.Errorf("left %v: %v", left, err)
				}
			})
		}
		wg.Wait()
		if took := time.Since(start); took != all/places*time.Second || len(l.got) != all {
			t.Errorf("%d users after %v", len(l.got), took)
		}
	})
}

// A group whose servers are so slow that one try cannot reach everybody: who has
// the copy is not asked again, so the next tries come to an end.
func TestALargeGroupOnSlowServers(t *testing.T) {
	t.Parallel()
	telemetry := tel()
	synctest.Test(t, func(t *testing.T) {
		us := ids(41)
		l := newLogs()
		d, _ := reporting(slowLogs{l}, listOf(us...))
		d.Calls = 1
		tasks := NewTasks(nil, telemetry)
		tasks.Connect(d, nil)
		task := copyTask("1", groupCopy(us[0]))
		tries := 0
		for tries = 1; tries < 10; tries++ {
			left, err := tasks.Give(t.Context(), userlog.UserID{}, task)
			if err != nil {
				t.Fatal(err)
			}
			if task.Left = left; len(left) == 0 {
				break
			}
		}
		if tries != 3 || len(l.got) != 40 {
			t.Errorf("%d users after %d tries", len(l.got), tries)
		}
	})
}

// Tasks of many users do not take all servers at the same time.
func TestDirectTriesAreLimited(t *testing.T) {
	t.Parallel()
	telemetry := tel()
	synctest.Test(t, func(t *testing.T) {
		users := ids(2)
		d, _ := reporting(hanging{newLogs(), map[string]bool{users[0]: true}}, nil)
		d.Calls = 8
		tasks := NewTasks(nil, telemetry)
		tasks.Connect(d, nil)
		var wg sync.WaitGroup
		start := time.Now()
		give := func(ctx context.Context) error {
			_, err := tasks.Give(ctx, userlog.UserID{}, userlog.Task{TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{Receipts: tick(users[1], users[0], 1)}}})
			return err
		}
		for range 2 * d.Calls {
			wg.Go(func() {
				if err := give(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := give(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("one more: %v", err)
		}
		wg.Wait()
		if took := time.Since(start); took != 2*callLimit {
			t.Errorf("it took %v", took)
		}
	})
}
