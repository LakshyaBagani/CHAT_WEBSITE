package events

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

var (
	quiet = slog.New(slog.NewTextHandler(io.Discard, nil))
	tel   = sync.OnceValue(func() *telemetry.Telemetry {
		t, err := telemetry.New(context.Background(), telemetry.Options{Service: "chat", Instance: "test"}, quiet)
		if err != nil {
			panic(err)
		}
		return t
	})
)

// logs is a fake of all Chat servers. Users in down do not answer.
type logs struct {
	mu    sync.Mutex
	down  map[string]bool
	calls int
	most  int                           // items in one call
	got   map[string][]*chatv1.LogEntry // by user, each entry id once
	items []*chatv1.AppendItem          // all that came
}

func newLogs(down ...string) *logs {
	l := &logs{down: map[string]bool{}, got: map[string][]*chatv1.LogEntry{}}
	for _, u := range down {
		l.down[u] = true
	}
	return l
}

func (l *logs) Append(_ context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls++
	l.most = max(l.most, len(items))
	results := make([]chatv1.AppendResult, len(items))
	l.items = append(l.items, items...)
	for i, item := range items {
		if l.down[item.UserId] {
			results[i] = chatv1.AppendResult_APPEND_RESULT_RETRY
			continue
		}
		has := func(id string) bool {
			return slices.ContainsFunc(l.got[item.UserId], func(e *chatv1.LogEntry) bool { return e.EntryId == id })
		}
		if after := item.AfterMessageId; after != "" && !has(after) && !has(item.Entry.EntryId) {
			results[i] = chatv1.AppendResult_APPEND_RESULT_OUT_OF_ORDER
			continue
		}
		results[i] = chatv1.AppendResult_APPEND_RESULT_DONE
		if !slices.ContainsFunc(l.got[item.UserId], func(e *chatv1.LogEntry) bool { return e.EntryId == item.Entry.EntryId }) {
			l.got[item.UserId] = append(l.got[item.UserId], item.Entry)
		}
	}
	return results
}

func (l *logs) ShardOf(user string) (shardroute.ShardID, bool) {
	return shardroute.ShardID("s" + string('0'+user[0]%2)), true
}

func (l *logs) users() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Sorted(maps.Keys(l.got))
}

// members is a fake of access.Checker for one group.
type members struct {
	mu      sync.Mutex
	version int64
	list    []string
	gone    bool
}

func (m *members) AllMembers(_ context.Context, _ string, atLeast int64) (access.GroupAcl, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gone {
		return access.GroupAcl{}, access.ErrNotFound
	}
	if m.version < atLeast {
		return access.GroupAcl{}, errors.New("too old")
	}
	g := access.GroupAcl{Known: true, Version: m.version, Roles: map[string]access.Role{}}
	for _, u := range m.list {
		g.Roles[u] = access.Member
	}
	return g, nil
}

func deps(l Logs, m Members) FanoutDeps {
	return FanoutDeps{Logs: l, Members: m, Calls: 16, Metrics: metrics.New(prometheus.NewRegistry()), Log: quiet}
}

// producer is a fake of Kafka.
type producer struct {
	mu   sync.Mutex
	got  []*kgo.Record
	fail func(*kgo.Record) error
}

func (p *producer) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail != nil {
		if err := p.fail(r); err != nil {
			go promise(r, err)
			return
		}
	}
	p.got = append(p.got, r)
	go promise(r, nil)
}

func ids(n int) (list []string) {
	for range n {
		list = append(list, uuid.NewString())
	}
	slices.Sort(list)
	return list
}

func same(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s: %v, want %v", what, got, want)
	}
}

func groupCopy(sender string) *chatv1.CopyTask {
	return &chatv1.CopyTask{Meta: &commonv1.EventMeta{EventId: uuid.NewString()}, SourceUserId: sender,
		Message: &chatv1.Message{MessageId: uuid.NewString(), SenderId: sender, SenderDeviceId: uuid.NewString(), SavedAtMs: 1},
		Target:  &chatv1.CopyTask_Group{Group: &chatv1.GroupCopy{GroupId: uuid.NewString()}}}
}

func TestOffsetsMoveOnlyOverFinishedRecords(t *testing.T) {
	t.Parallel()
	p := newPartition(t.Context())
	var rs []*kgo.Record
	for offset := range int64(5) {
		r := &kgo.Record{Offset: offset * 2} // offsets can have gaps
		rs = append(rs, r)
		p.start(r)
	}
	for _, step := range []struct {
		finish int
		want   *kgo.Record
	}{{1, nil}, {2, nil}, {0, rs[2]}, {4, nil}, {3, rs[4]}} {
		if got := p.finish(rs[step.finish]); got != step.want {
			t.Errorf("after record %d: commit %v, want %v", step.finish, got, step.want)
		}
	}
}

func TestGroupCopies(t *testing.T) {
	t.Parallel()
	users := ids(700)
	l, m := newLogs(), &members{version: 1, list: users}
	task := groupCopy(users[0])
	if err := Copies(deps(l, m), &producer{}, tel()).Handle(t.Context(), []*chatv1.CopyTask{task}); err != nil {
		t.Fatal(err)
	}
	same(t, "receivers", l.users(), users[1:])
	if l.most > callItems {
		t.Errorf("%d items in one call", l.most)
	}
	if e := l.got[users[1]][0]; e.EntryId != task.Message.MessageId || e.GetMessage().Chat.Id != task.GetGroup().GroupId {
		t.Errorf("entry %v", e)
	}
}

func TestDirectCopyGoesToTheSender(t *testing.T) {
	t.Parallel()
	l := newLogs()
	task := groupCopy(uuid.NewString())
	receiver := uuid.NewString()
	task.Target = &chatv1.CopyTask_Direct{Direct: &chatv1.DirectCopy{ReceiverId: receiver}}
	if err := Copies(deps(l, &members{}), &producer{}, tel()).Handle(t.Context(), []*chatv1.CopyTask{task}); err != nil {
		t.Fatal(err)
	}
	same(t, "receivers", l.users(), []string{task.Message.SenderId})
	if chat := l.got[task.Message.SenderId][0].GetMessage().Chat; chat.Id != receiver || chat.Kind != commonv1.ChatKind_CHAT_KIND_DIRECT {
		t.Errorf("chat %v", chat)
	}
}

// Someone is removed while their copy is tried again.
func TestRemovedMemberGetsNoLateCopy(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		users := ids(4)
		l, m := newLogs(users[2], users[3]), &members{version: 1, list: users}
		done := make(chan error, 1)
		go func() {
			done <- Copies(deps(l, m), &producer{}, tel()).Handle(t.Context(), []*chatv1.CopyTask{groupCopy(users[0])})
		}()
		time.Sleep(5 * time.Second)
		m.mu.Lock()
		m.version, m.list = 2, users[:3]
		m.mu.Unlock()
		l.mu.Lock()
		clear(l.down)
		l.mu.Unlock()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		same(t, "receivers", l.users(), users[1:3])
	})
}

func TestSlowCopiesAreDoneLater(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		users := ids(5)
		l, m, p := newLogs(users[3], users[4]), &members{version: 1, list: users}, &producer{}
		start := time.Now()
		if err := Copies(deps(l, m), p, tel()).Handle(t.Context(), []*chatv1.CopyTask{groupCopy(users[0])}); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took < moveOnAfter || took > moveOnAfter+longestWait {
			t.Errorf("moved on after %v", took)
		}
		if len(p.got) != 1 || p.got[0].Topic != topicCopyRetry || string(p.got[0].Key) != users[0] {
			t.Fatalf("records %v", p.got)
		}
		rest, err := decodeCopy(p.got[0].Value)
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(rest.OnlyUserIds)
		same(t, "left", rest.OnlyUserIds, users[3:])

		clear(l.down)
		if err := CopyRetries(deps(l, m), tel()).Handle(t.Context(), []*chatv1.CopyTask{rest}); err != nil {
			t.Fatal(err)
		}
		same(t, "receivers", l.users(), users[1:])
	})
}

// Who misses a message of a sender gets the later ones through the retry topic
// too, behind it. The others get them at once.
func TestACopyWaitsForTheOneBefore(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		users := ids(5)
		l, m, p := newLogs(users[3], users[4]), &members{version: 1, list: users}, &producer{}
		first := groupCopy(users[0])
		second := proto.CloneOf(first)
		second.Message.MessageId, second.AfterMessageId = uuid.NewString(), first.Message.MessageId
		topic := Copies(deps(l, m), p, tel())
		if err := topic.Handle(t.Context(), []*chatv1.CopyTask{first}); err != nil {
			t.Fatal(err)
		}
		delete(l.down, users[3]) // is back before the first message came from the retry topic
		start := time.Now()
		if err := topic.Handle(t.Context(), []*chatv1.CopyTask{second}); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took < moveOnAfter { // users[4] is still away
			t.Errorf("moved on after %v", took)
		}
		if got := l.got[users[3]]; len(got) != 0 {
			t.Errorf("a log took the second message without the first: %v", got)
		}
		clear(l.down)
		var left []string
		retries := CopyRetries(deps(l, m), tel())
		for _, r := range p.got {
			rest, err := decodeCopy(r.Value)
			if err != nil {
				t.Fatal(err)
			}
			if r.Topic != topicCopyRetry || string(r.Key) != users[0] || rest.AfterMessageId != "" {
				t.Errorf("record %v: %v", r, rest)
			}
			left = append(left, rest.Message.MessageId)
			if err := retries.Handle(t.Context(), []*chatv1.CopyTask{rest}); err != nil {
				t.Fatal(err)
			}
		}
		// The second message has one record for who refused it, and one for who was away.
		same(t, "records", left, []string{first.Message.MessageId, second.Message.MessageId, second.Message.MessageId})
		for _, u := range users[1:] {
			var got []string
			for _, e := range l.got[u] {
				got = append(got, e.EntryId)
			}
			same(t, "the log of "+u, got, left[:2])
		}
	})
}

// One change of a group can cause two events with the same version.
func TestTwoGroupEventsWithOneVersion(t *testing.T) {
	t.Parallel()
	group := uuid.NewString()
	event := func(version int64, change *groupv1.GroupEvent) *groupv1.GroupEvent {
		change.Meta, change.GroupId = &commonv1.EventMeta{EventId: uuid.NewString(), Version: version}, group
		return change
	}
	users := ids(3)
	left := func(u string) *groupv1.GroupEvent {
		return &groupv1.GroupEvent{Change: &groupv1.GroupEvent_MembersRemoved{MembersRemoved: &groupv1.MembersRemoved{UserIds: []string{u}, Left: true}}}
	}
	t.Run("the last admin leaves", func(t *testing.T) {
		l, m := newLogs(), &members{version: 7, list: users[1:]}
		removed := event(7, left(users[0]))
		role := event(7, &groupv1.GroupEvent{Change: &groupv1.GroupEvent_RoleChanged{RoleChanged: &groupv1.RoleChanged{UserId: users[1], Role: groupv1.Role_ROLE_ADMIN}}})
		topic := Groups(deps(l, m))
		for _, e := range []*groupv1.GroupEvent{removed, role, removed} { // the last one is a repeat
			if err := topic.Handle(t.Context(), []*groupv1.GroupEvent{e}); err != nil {
				t.Fatal(err)
			}
		}
		same(t, "receivers", l.users(), users)
		if list := l.got[users[0]]; len(list) != 1 || list[0].EntryId != removed.Meta.EventId {
			t.Errorf("who left got %v", list)
		}
		for _, u := range users[1:] {
			if list := l.got[u]; len(list) != 2 || list[0].EntryId != removed.Meta.EventId || list[1].EntryId != role.Meta.EventId {
				t.Errorf("a member got %v", list)
			}
		}
	})
	for name, m := range map[string]*members{"empty": {version: 9}, "unknown": {gone: true}} {
		t.Run("the last member leaves, the group is "+name, func(t *testing.T) {
			l := newLogs()
			err := Groups(deps(l, m)).Handle(t.Context(), []*groupv1.GroupEvent{
				event(9, left(users[0])), event(9, &groupv1.GroupEvent{Change: &groupv1.GroupEvent_Deleted{Deleted: &groupv1.GroupDeleted{}}}),
			})
			if err != nil {
				t.Fatal(err)
			}
			same(t, "receivers", l.users(), users[:1])
			if len(l.got[users[0]]) != 1 {
				t.Errorf("got %v", l.got[users[0]])
			}
		})
	}
	t.Run("the list is older than the event", func(t *testing.T) {
		l := newLogs()
		err := Groups(deps(l, &members{version: 6, list: users})).Handle(t.Context(), []*groupv1.GroupEvent{event(7, left(users[0]))})
		if err == nil || errors.Is(err, errHopeless) || len(l.got) != 0 {
			t.Errorf("error %v, want one that is tried again", err)
		}
	})
}

func TestReceiptsAreMerged(t *testing.T) {
	t.Parallel()
	sender, a, b := uuid.NewString(), uuid.NewString(), uuid.NewString()
	receipt := func(from string, kind chatv1.ReceiptKind, at int64) *chatv1.Receipt {
		return &chatv1.Receipt{Chat: userlog.Direct(from), FromUserId: from, Kind: kind, UpTo: &commonv1.Position{SavedAtMs: at, MessageId: "m"}}
	}
	const delivered, read = chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED, chatv1.ReceiptKind_RECEIPT_KIND_READ
	batch := func(rs ...*chatv1.Receipt) *chatv1.ReceiptBatch {
		return &chatv1.ReceiptBatch{Meta: &commonv1.EventMeta{EventId: uuid.NewString()}, ToUserId: sender, Receipts: rs}
	}
	l := newLogs()
	err := Receipts(deps(l, nil)).Handle(t.Context(), []*chatv1.ReceiptBatch{
		batch(receipt(a, delivered, 5)), batch(receipt(a, delivered, 9), receipt(b, delivered, 1)), batch(receipt(a, read, 5), receipt(a, delivered, 7)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(l.got[sender]) != 1 {
		t.Fatalf("entries %v", l.got[sender])
	}
	got := l.got[sender][0].GetReceipts().Receipts
	if len(got) != 3 || got[0].UpTo.SavedAtMs != 9 || got[1].FromUserId != b || got[2].Kind != read {
		t.Errorf("receipts %v", got)
	}
}

// Kafka repeats records after a crash, and then others can be collected together
// with them. An app skips an entry whose id it knows, so an id must never stand
// for less than the entry holds.
func TestTicksSurviveAReplay(t *testing.T) {
	t.Parallel()
	const delivered = chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED
	sender, readers := uuid.NewString(), ids(3)
	var records []*chatv1.ReceiptBatch
	for i, from := range slices.Concat(readers, readers) {
		records = append(records, &chatv1.ReceiptBatch{Meta: &commonv1.EventMeta{EventId: uuid.NewString()}, ToUserId: sender,
			Receipts: []*chatv1.Receipt{{Chat: userlog.Group("g"), FromUserId: from, Kind: delivered,
				UpTo: &commonv1.Position{SavedAtMs: int64(i + 1), MessageId: "m"}}}})
	}
	for name, collected := range map[string][][2]int{ // from and to of the records that came together
		"no replay":                  {{0, 3}, {3, 6}},
		"one more than before":       {{0, 1}, {0, 2}, {2, 6}},
		"many more than before":      {{0, 2}, {0, 6}},
		"fewer than before":          {{0, 4}, {0, 1}, {1, 6}},
		"the same again":             {{0, 6}, {0, 6}},
		"from the middle":            {{0, 3}, {1, 4}, {3, 6}},
		"twice, and each time other": {{0, 1}, {0, 2}, {0, 3}, {0, 6}},
	} {
		t.Run(name, func(t *testing.T) {
			l := newLogs() // knows each entry id once, as an app does
			d := deps(l, nil)
			d.Fixes.TickIDs = true
			topic := Receipts(d)
			for _, c := range collected {
				if err := topic.Handle(t.Context(), records[c[0]:c[1]]); err != nil {
					t.Fatal(err)
				}
			}
			at := map[string]int64{}
			for _, e := range l.got[sender] {
				for _, r := range e.GetReceipts().Receipts {
					at[r.FromUserId] = max(at[r.FromUserId], r.UpTo.SavedAtMs)
				}
			}
			for i, from := range readers {
				if want := int64(i + 4); at[from] != want {
					t.Errorf("the tick of reader %d is at %d, want %d", i, at[from], want)
				}
			}
		})
	}
	t.Run("a repeat alone has the same id", func(t *testing.T) {
		l := newLogs()
		d := deps(l, nil)
		d.Fixes.TickIDs = true
		topic := Receipts(d)
		for range 2 {
			if err := topic.Handle(t.Context(), records[:3]); err != nil {
				t.Fatal(err)
			}
			if err := topic.Handle(t.Context(), records[3:4]); err != nil {
				t.Fatal(err)
			}
		}
		if list := l.got[sender]; len(list) != 2 || list[1].EntryId != records[3].Meta.EventId {
			t.Errorf("entries %v", list)
		}
	})
}

// Without the fix the entry has the id of the first event, as it always did.
func TestTicksHaveTheIDOfTheFirstEvent(t *testing.T) {
	t.Parallel()
	sender := uuid.NewString()
	var batches []*chatv1.ReceiptBatch
	for i, from := range ids(3) {
		batches = append(batches, &chatv1.ReceiptBatch{Meta: &commonv1.EventMeta{EventId: uuid.NewString()}, ToUserId: sender,
			Receipts: []*chatv1.Receipt{{Chat: userlog.Direct(from), FromUserId: from, UpTo: &commonv1.Position{SavedAtMs: int64(i + 1), MessageId: "m"}}}})
	}
	l := newLogs()
	if err := Receipts(deps(l, nil)).Handle(t.Context(), batches); err != nil {
		t.Fatal(err)
	}
	if list := l.got[sender]; len(list) != 1 || list[0].EntryId != batches[0].Meta.EventId {
		t.Errorf("entries %v", list)
	}
}

func TestRecordsThatCannotBeHandled(t *testing.T) {
	t.Parallel()
	good := groupCopy(uuid.NewString())
	encode := func(m proto.Message) []byte {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	bad := proto.CloneOf(good)
	bad.SourceUserId = "x"
	if _, err := decodeCopy(encode(good)); err != nil {
		t.Error(err)
	}
	for name, value := range map[string][]byte{"rubbish": {0xff}, "empty": nil, "bad id": encode(bad)} {
		if _, err := decodeCopy(value); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if _, err := Users(nil).Decode(encode(&userv1.UserEvent{UserId: uuid.NewString()})); err == nil {
		t.Error("an event without an id was accepted")
	}
	if _, err := Receipts(deps(nil, nil)).Decode(encode(&chatv1.ReceiptBatch{ToUserId: "x"})); err == nil {
		t.Error("ticks for nobody were accepted")
	}
	if _, err := Groups(deps(nil, nil)).Decode(encode(&groupv1.GroupEvent{GroupId: "x"})); err == nil {
		t.Error("an event of no group was accepted")
	}
}

func TestSendingTasks(t *testing.T) {
	t.Parallel()
	owner := userlog.UserID(uuid.New())
	copied := groupCopy(uuid.NewString())
	trace := map[string]string{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}
	tasks := []userlog.Task{
		{Key: "1", TaskRow: &chatv1.TaskRow{Trace: trace, Work: &chatv1.TaskRow_Copy{Copy: copied}}},
		{Key: "2", TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{Receipts: &chatv1.ReceiptBatch{ToUserId: "to"}}}},
		{Key: "3", TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_MediaLink{MediaLink: &chatv1.MediaLinkChanged{MessageId: "m"}}}},
		{Key: "4", TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Push{Push: &chatv1.PushTask{Command: &notificationv1.PushCommand{UserId: owner.String()}}}}},
		{Key: "5", TaskRow: &chatv1.TaskRow{}},
	}
	p := &producer{fail: func(r *kgo.Record) error {
		if r.Topic == topicMediaLinks {
			return errors.New("no")
		}
		return nil
	}}
	done, err := NewTasks(p, tel()).Send(t.Context(), owner, tasks)
	if err == nil {
		t.Error("no error")
	}
	same(t, "done", slices.Sorted(maps.Keys(done)), []string{"1", "2", "4"})
	var topics, keys []string
	for _, r := range p.got {
		topics, keys = append(topics, r.Topic), append(keys, string(r.Key))
	}
	same(t, "topics", topics, []string{topicCopies, topicReceipts, topicPush})
	same(t, "keys", keys, []string{copied.SourceUserId, "to", owner.String()})
	traced := false
	for _, h := range p.got[0].Headers {
		traced = traced || h.Key == "traceparent" && string(h.Value[3:35]) == "0af7651916cd43dd8448eb211c80319c"
	}
	if !traced {
		t.Errorf("the trace is lost: %v", p.got[0].Headers)
	}
}
