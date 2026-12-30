package userlog

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
)

const (
	alice = "aaaaaaaa-0000-4000-8000-000000000001"
	bob   = "bbbbbbbb-0000-4000-8000-000000000001"
	carol = "cccccccc-0000-4000-8000-000000000001"
	team  = "99999999-0000-4000-8000-000000000001"

	alicePhone = "aaaaaaaa-0000-4000-8000-0000000000d1"
	aliceWeb   = "aaaaaaaa-0000-4000-8000-0000000000d2"
	bobPhone   = "bbbbbbbb-0000-4000-8000-0000000000d1"
	bobWeb     = "bbbbbbbb-0000-4000-8000-0000000000d2"
	bobOther   = "bbbbbbbb-0000-4000-8000-0000000000d3"

	phone = commonv1.DeviceKind_DEVICE_KIND_PHONE
	web   = commonv1.DeviceKind_DEVICE_KIND_WEB
)

var start = time.UnixMilli(1_800_000_000_000)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// user is a log with a clock. Rows that a plan asks for do not exist, unless
// they are in rows.
type user struct {
	t    *testing.T
	s    *State
	now  time.Time
	rows map[RowKey]proto.Message
	last *Batch
}

func newUser(t *testing.T, id string) *user {
	owner := must(ParseID[UserID](id))
	return &user{t: t, s: NewState(owner, Limits{MaxTasks: 1000, PushWait: 5 * time.Second}, Static{}, Loaded{}, start), now: start, rows: map[RowKey]proto.Message{}}
}

func (u *user) with(f Fixes) *user { u.s.limits.Fixes = f; return u }

// do plans one request, and applies the batch if it is not empty.
func (u *user) do(plan func(b *Batch) error) error {
	u.t.Helper()
	for {
		b := u.s.NewBatch(u.now)
		err := plan(b)
		var need *NeedError
		if errors.As(err, &need) {
			u.s.Remember(need.Key, u.rows[need.Key])
			continue
		}
		if err != nil {
			return err
		}
		b.Seal()
		u.last = b
		if b.Empty() {
			return nil
		}
		for _, r := range b.Puts {
			if r.OnlyIfNew && u.rows[r.RowKey] != nil {
				u.t.Fatalf("id %s is saved twice", r.Sort)
			}
			u.rows[r.RowKey] = r.Body
		}
		u.s.Apply(b)
		return nil
	}
}

func (u *user) send(r Send) *chatv1.SendResponse {
	u.t.Helper()
	var resp *chatv1.SendResponse
	if err := u.do(func(b *Batch) (err error) {
		resp, err = u.s.PlanSend(b, r)
		if err != nil && !b.Empty() {
			u.t.Fatal("a plan that failed has changed the batch")
		}
		return err
	}); err != nil {
		u.t.Fatal(err)
	}
	return resp
}

func (u *user) register(id string, kind commonv1.DeviceKind, inherit string) {
	u.t.Helper()
	if err := u.do(func(b *Batch) error { return u.s.PlanRegister(b, id, kind, inherit) }); err != nil {
		u.t.Fatal(err)
	}
}

func (u *user) ack(device string, seq int64) {
	u.t.Helper()
	_ = u.do(func(b *Batch) error {
		u.s.PlanAcks(b, Acks{must(ParseID[DeviceID](device)): seq}, nil)
		return nil
	})
}

func (u *user) entries() []Entry { return u.s.Entries(0, 1000, 1<<30, u.now) }

// tasks names the unfinished tasks.
func (u *user) tasks() (names []string) {
	for _, t := range u.s.Tasks() {
		names = append(names, taskName(t.TaskRow))
	}
	return names
}

func taskName(t *chatv1.TaskRow) string {
	switch work := t.Work.(type) {
	case *chatv1.TaskRow_Copy:
		return "copy"
	case *chatv1.TaskRow_MediaLink:
		return "link"
	case *chatv1.TaskRow_Receipts:
		return "ticks"
	case *chatv1.TaskRow_Push:
		return strings.TrimPrefix(fmt.Sprintf("%T", work.Push.Command.Command), "*notificationv1.PushCommand_")
	}
	return "?"
}

func newID() string { return must(uuid.NewV7()).String() }

func text(s string) *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: s}}}
}

func edit(target string) *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Edit{Edit: &chatv1.Edit{TargetId: target, Text: "new"}}}
}

func del(target string) *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: target}}}
}

func react(target string) *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Reaction{Reaction: &chatv1.Reaction{TargetId: target, Emoji: "x"}}}
}

func photo() *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Media{Media: &chatv1.Media{FileId: newID(), Kind: chatv1.MediaKind_MEDIA_KIND_PHOTO}}}
}

// fromAlice is a direct message to the owner of the log.
func fromAlice(id, prev string, c *chatv1.Content) Send {
	return Send{Chat: Direct(alice), SendRequest: &chatv1.SendRequest{
		Sender: &chatv1.Sender{UserId: alice, DeviceId: alicePhone}, MessageId: id, PrevId: prev, Chat: Direct(bob), Content: c,
	}}
}

// toTeam is a group message in Alice's own log.
func toTeam(id, prev string, c *chatv1.Content) Send {
	r := fromAlice(id, prev, c)
	r.Chat, r.SendRequest.Chat = Group(team), Group(team)
	return r
}

// sendNew saves a message of somebody in Bob's log.
func (u *user) sendNew(sender, prev string) (id string) {
	u.t.Helper()
	r := fromAlice(newID(), prev, text("x"))
	r.Chat, r.Sender = Direct(sender), &chatv1.Sender{UserId: sender, DeviceId: sender}
	want(u.t, u.send(r), saved)
	return r.MessageId
}

const (
	saved       = chatv1.SendResult_SEND_RESULT_SAVED
	duplicate   = chatv1.SendResult_SEND_RESULT_DUPLICATE
	prevMissing = chatv1.SendResult_SEND_RESULT_PREV_MISSING
	idConflict  = chatv1.SendResult_SEND_RESULT_ID_CONFLICT
	tooLate     = chatv1.SendResult_SEND_RESULT_TOO_LATE
	notAllowed  = chatv1.SendResult_SEND_RESULT_NOT_ALLOWED
	noTarget    = chatv1.SendResult_SEND_RESULT_TARGET_NOT_FOUND
	adminsOnly  = chatv1.SendResult_SEND_RESULT_ADMINS_ONLY
	notMember   = chatv1.SendResult_SEND_RESULT_NOT_MEMBER
	unknownChat = chatv1.SendResult_SEND_RESULT_UNKNOWN_CHAT
)

func want(t *testing.T, got *chatv1.SendResponse, result chatv1.SendResult) {
	t.Helper()
	if got.Result != result {
		t.Errorf("result %v, want %v", got.Result, result)
	}
}

func TestDirectMessages(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	one, two := newID(), newID()

	first := u.send(fromAlice(one, "", text("one")))
	want(t, first, saved)
	if first.SavedAtMs != start.UnixMilli() {
		t.Errorf("saved at %d", first.SavedAtMs)
	}
	if got := u.tasks(); !slices.Equal(got, []string{"copy", "Message"}) {
		t.Errorf("tasks %v", got)
	}
	second := u.send(fromAlice(two, one, photo()))
	want(t, second, saved)
	if second.SavedAtMs <= first.SavedAtMs {
		t.Error("two messages with the same time")
	}
	if got := u.tasks(); !slices.Equal(got, []string{"copy", "Message", "copy", "link", "Message"}) {
		t.Errorf("tasks %v", got)
	}

	u.now = u.now.Add(time.Hour)
	repeated := u.send(fromAlice(one, "", text("one")))
	want(t, repeated, duplicate)
	if repeated.SavedAtMs != first.SavedAtMs || !u.last.Empty() {
		t.Error("a repeat changed something")
	}
	wrong := u.send(fromAlice(newID(), one, text("x")))
	want(t, wrong, prevMissing)
	if wrong.LastId != two {
		t.Errorf("last id %q", wrong.LastId)
	}
	other := fromAlice(one, "", text("x"))
	other.Sender = &chatv1.Sender{UserId: carol, DeviceId: aliceWeb}
	other.Chat = Direct(carol)
	want(t, u.send(other), idConflict)

	// Each device has its own order.
	fromWeb := fromAlice(newID(), "", text("web"))
	fromWeb.Sender = &chatv1.Sender{UserId: alice, DeviceId: aliceWeb}
	want(t, u.send(fromWeb), saved)

	list := u.entries()
	if len(list) != 3 || list[0].EntryId != one || list[1].EntryId != two || list[1].GetMessage().PrevId != one {
		t.Errorf("entries %v", list)
	}
	copyTask := u.s.Tasks()[0].GetCopy()
	if copyTask.GetDirect().GetReceiverId() != bob || copyTask.Message.Chat != nil || copyTask.SourceUserId != bob {
		t.Errorf("copy task %v", copyTask)
	}
}

func TestSeveralRequestsInOneBatch(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	one, two := newID(), newID()
	var results []chatv1.SendResult
	requests := []Send{
		fromAlice(one, "", text("1")), fromAlice(one, "", text("1")), fromAlice(two, one, text("2")),
		fromAlice(newID(), one, text("3")), fromAlice(newID(), two, edit(one)),
	}
	err := u.do(func(b *Batch) error {
		results = nil
		for _, r := range requests {
			resp, err := u.s.PlanSend(b, r)
			if err != nil {
				return err
			}
			results = append(results, resp.Result)
		}
		return nil
	})
	if err != nil || !slices.Equal(results, []chatv1.SendResult{saved, duplicate, saved, prevMissing, saved}) {
		t.Errorf("results %v, %v", results, err)
	}
	if len(u.entries()) != 3 {
		t.Errorf("%d entries", len(u.entries()))
	}
}

func TestIDsThatAreNotInMemory(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	old := newID()
	u.rows[RowKey{KindID, old}] = &chatv1.IdRow{SenderId: alice, SenderDeviceId: alicePhone, Chat: Direct(alice), SavedAtMs: 77}
	u.rows[RowKey{KindLast, lastKey(Direct(alice), alicePhone)}] = &chatv1.LastRow{MessageId: old, SavedAtMs: 77}
	resp := u.send(fromAlice(old, "", text("x")))
	want(t, resp, duplicate)
	if resp.SavedAtMs != 77 {
		t.Errorf("time %d", resp.SavedAtMs)
	}
	want(t, u.send(fromAlice(newID(), old, text("next"))), saved)
}

func TestBlockedSender(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	a, b, c, d := newID(), newID(), newID(), newID()
	want(t, u.send(fromAlice(a, "", text("seen"))), saved)

	hidden := fromAlice(b, a, photo())
	hidden.Hidden = true
	want(t, u.send(hidden), saved)
	if len(u.entries()) != 1 {
		t.Error("a message of a blocked person was kept")
	}
	if got := u.tasks(); !slices.Equal(got, []string{"copy", "Message", "copy"}) {
		t.Errorf("tasks %v: only the sender's other devices may get it", got)
	}
	want(t, u.send(hidden), duplicate)

	// Unblocked: the next message does not wait for the hidden one.
	want(t, u.send(fromAlice(c, b, text("back"))), saved)
	if m := u.entries()[1].GetMessage(); m.MessageId != c || m.PrevId != "" {
		t.Errorf("message %v", m)
	}
	// A change of a hidden message stays hidden, also after the block.
	want(t, u.send(fromAlice(d, c, del(b))), saved)
	if len(u.entries()) != 2 {
		t.Error("a delete of a hidden message was shown")
	}
}

func TestLimitsOfEditsAndDeletes(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		change func(target string) *chatv1.Content
		after  time.Duration
		want   chatv1.SendResult
	}{
		"edit at 15 minutes":      {edit, 15 * time.Minute, saved},
		"edit after 15 minutes":   {edit, 15*time.Minute + time.Millisecond, tooLate},
		"delete at 3 hours":       {del, 3 * time.Hour, saved},
		"delete after 3 hours":    {del, 3*time.Hour + time.Millisecond, tooLate},
		"reaction after a year":   {react, 365 * 24 * time.Hour, saved},
		"edit of nothing":         {func(string) *chatv1.Content { return edit(newID()) }, 0, noTarget},
		"delete of nothing":       {func(string) *chatv1.Content { return del(newID()) }, 0, noTarget},
		"reaction to a lost one":  {func(string) *chatv1.Content { return react(newID()) }, 0, saved},
		"edit within the seconds": {edit, time.Second, saved},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			u := newUser(t, bob)
			target := newID()
			u.send(fromAlice(target, "", text("x")))
			u.now = u.now.Add(tt.after)
			change := fromAlice(newID(), target, tt.change(target))
			want(t, u.send(change), tt.want)
			if tt.want == saved {
				// The answer to a retry never depends on the time.
				u.now = u.now.Add(24 * time.Hour)
				want(t, u.send(change), duplicate)
			}
		})
	}
}

func TestWhoMayEditAndDelete(t *testing.T) {
	t.Parallel()
	u := newUser(t, alice) // the sender's own log
	mine, bobs := newID(), newID()
	want(t, u.send(toTeam(mine, "", text("mine"))), saved)
	err := u.do(func(b *Batch) error {
		return u.s.PlanAppend(b, &chatv1.LogEntry{EntryId: bobs, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
			MessageId: bobs, Chat: Group(team), SenderId: bob, SenderDeviceId: bobPhone, SavedAtMs: u.now.UnixMilli(), Content: text("bob's"),
		}}}, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name              string
		content           *chatv1.Content
		admin, adminsOnly bool
		want              chatv1.SendResult
	}{
		{"edit someone else's", edit(bobs), false, false, notAllowed},
		{"admin edits someone else's", edit(bobs), true, false, notAllowed},
		{"delete someone else's", del(bobs), false, false, notAllowed},
		{"admin deletes someone else's", del(bobs), true, false, saved},
		{"send while only admins may", text("x"), false, true, adminsOnly},
		{"admin sends while only admins may", text("x"), true, true, saved},
		{"react while only admins may", react(mine), false, true, saved},
		{"delete own while only admins may", del(mine), false, true, saved},
		{"edit own while only admins may", edit(mine), false, true, adminsOnly},
	} {
		t.Run(tt.name, func(t *testing.T) {
			last, _ := u.s.lasts.get(lastKey(Group(team), alicePhone))
			r := toTeam(newID(), last.(*chatv1.LastRow).MessageId, tt.content)
			r.Admin, r.AdminsOnly = tt.admin, tt.adminsOnly
			want(t, u.send(r), tt.want)
			if tt.want != saved || tt.content.GetDelete() == nil {
				return
			}
			list := u.entries()
			d := list[len(list)-1].GetMessage().Content.GetDelete()
			sender := alice
			if tt.admin {
				sender = bob
			}
			if d.ByAdmin != tt.admin || d.TargetSenderId != sender || d.TargetSavedAtMs == 0 {
				t.Errorf("delete %v", d)
			}
		})
	}
	// The same target from another chat.
	direct := fromAlice(newID(), "", edit(mine))
	want(t, u.send(direct), notAllowed)
}

func TestRefusals(t *testing.T) {
	t.Parallel()
	u := newUser(t, alice)
	id := newID()
	want(t, u.send(toTeam(id, "", text("x"))), saved)
	retry := toTeam(id, "", text("x"))
	retry.Refusal = notMember
	want(t, u.send(retry), duplicate) // it was saved before they were removed
	next := toTeam(newID(), id, text("y"))
	next.Refusal = notMember
	want(t, u.send(next), notMember)
	if len(u.entries()) != 1 {
		t.Error("a refused message was saved")
	}
}

func TestTooManyTasks(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.s.limits.MaxTasks = 3
	one, two := newID(), newID()
	u.send(fromAlice(one, "", text("x"))) // two tasks
	want(t, u.send(fromAlice(two, one, text("x"))), saved)
	err := u.do(func(b *Batch) error { _, err := u.s.PlanSend(b, fromAlice(newID(), two, text("x"))); return err })
	if !errors.Is(err, ErrBusy) {
		t.Errorf("error %v", err)
	}
	want(t, u.send(fromAlice(one, "", text("x"))), duplicate) // needs no task
}

func TestCursors(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	prev := ""
	var seqs []int64
	for range 4 {
		id := newID()
		u.send(fromAlice(id, prev, text("x")))
		prev = id
		seqs = append(seqs, u.s.LogSeq)
	}
	u.register(bobWeb, web, "")
	u.ack(bobWeb, seqs[3]) // it gets the four that are waiting too
	if u.last.DeleteMessagesUpTo != 0 || len(u.entries()) != 4 {
		t.Error("the phone still needs all four")
	}
	id := newID()
	u.send(fromAlice(id, prev, text("last")))

	u.ack(bobPhone, seqs[1])
	if n := len(u.entries()); n != 3 {
		t.Errorf("%d messages are left, want 3", n)
	}
	if got := u.last.DeleteMessagesUpTo; got != seqs[1] {
		t.Errorf("deleted up to %d", got)
	}
	u.ack(bobPhone, seqs[0]) // lower than before
	if !u.last.Empty() {
		t.Error("an old ack changed something")
	}
	u.ack(bobPhone, 1<<40) // more than there is
	if d := u.s.Device(must(ParseID[DeviceID](bobPhone))); d.AckedSeq > u.s.LogSeq {
		t.Errorf("cursor %d is above the log", d.AckedSeq)
	}
	if n := len(u.entries()); n != 1 {
		t.Errorf("%d messages are left: the website still needs the last one", n)
	}
	// A third device in between, and then the slowest one is removed.
	u.register(bobOther, web, "")
	err := u.do(func(b *Batch) error {
		return u.s.PlanUserEvent(b, &userv1.UserEvent{Meta: &commonv1.EventMeta{EventId: newID()}, UserId: bob,
			Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: bobWeb}}}, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range u.entries() {
		if e.GetMessage() != nil {
			t.Error("nobody waits for the message any more")
		}
	}
	if err := u.do(func(b *Batch) error { return u.s.PlanRegister(b, bobWeb, web, "") }); !errors.Is(err, ErrDeviceGone) {
		t.Errorf("a removed device came back: %v", err)
	}
}

func TestNewPhoneStartsWhereTheOldOneStopped(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	one, two := newID(), newID()
	u.send(fromAlice(one, "", text("1")))
	u.ack(bobPhone, u.s.LogSeq)
	at := u.s.Device(must(ParseID[DeviceID](bobPhone))).AckedSeq
	u.send(fromAlice(two, one, text("2")))
	u.register(bobOther, phone, bobPhone)
	if d := u.s.Device(must(ParseID[DeviceID](bobOther))); d.AckedSeq != at {
		t.Errorf("cursor %d, want %d", d.AckedSeq, at)
	}
	u.ack(bobPhone, u.s.LogSeq)
	if n := len(u.entries()); n != 1 {
		t.Errorf("%d messages: the new phone has not got it", n)
	}
	u.register(bobOther, phone, "") // a repeat
	if d := u.s.Device(must(ParseID[DeviceID](bobOther))); d.AckedSeq != at {
		t.Error("a repeat moved the cursor")
	}
}

func TestTicks(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	u.register(bobWeb, web, "")
	one, two := newID(), newID()
	u.send(fromAlice(one, "", text("1")))
	last := u.send(fromAlice(two, one, text("2")))
	u.send(fromAlice(newID(), two, edit(two))) // causes no tick
	u.ack(bobWeb, u.s.LogSeq)

	var ticks *chatv1.ReceiptBatch
	for _, task := range u.s.Tasks() {
		if r := task.GetReceipts(); r != nil {
			if ticks != nil {
				t.Fatal("two tasks for ticks")
			}
			ticks = r
		}
	}
	if ticks == nil || ticks.ToUserId != alice || len(ticks.Receipts) != 1 {
		t.Fatalf("ticks %v", ticks)
	}
	r := ticks.Receipts[0]
	if r.Kind != chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED || r.UpTo.MessageId != two || r.UpTo.SavedAtMs != last.SavedAtMs || r.Chat.Id != bob || r.FromUserId != bob {
		t.Errorf("tick %v", r)
	}
	if !slices.Contains(u.tasks(), "Message") {
		t.Error("the phone has not confirmed, but its push is gone")
	}
	before := u.s.TaskCount()
	u.ack(bobPhone, u.s.LogSeq) // the second device
	if got := u.tasks(); slices.Contains(got, "Message") || u.s.TaskCount() >= before {
		t.Errorf("tasks %v: want no push and no second tick", got)
	}
	if len(u.entries()) != 0 {
		t.Error("messages are left that every device has")
	}
}

// A website is linked while messages are still on their way to the phone. What it
// confirms must not tell a sender that one of those has arrived.
func TestALinkedWebsiteConfirmsOnlyWhatItGets(t *testing.T) {
	t.Parallel()
	for _, onPhone := range []int{0, 1, 2} {
		u := newUser(t, bob).with(Fixes{LinkedWebsite: true})
		u.register(bobPhone, phone, "")
		has := map[string]bool{} // some device of Bob has it
		var ids []string
		var seqs []int64
		prev := ""
		for range 2 {
			prev = u.sendNew(alice, prev)
			ids, seqs = append(ids, prev), append(seqs, u.s.LogSeq)
		}
		for i := range onPhone {
			u.ack(bobPhone, seqs[i])
			has[ids[i]] = true
		}
		u.register(bobWeb, web, "")
		u.sendNew(carol, "")
		for _, e := range u.s.Entries(u.s.Device(must(ParseID[DeviceID](bobWeb))).AckedSeq, 1000, 1<<30, u.now) {
			has[e.EntryId] = true
		}
		u.ack(bobWeb, u.s.LogSeq)
		for _, task := range u.s.Tasks() {
			for _, r := range task.GetReceipts().GetReceipts() {
				if !has[r.UpTo.MessageId] {
					t.Errorf("the phone has %d of 2 messages: %s gets a tick for one that no device has", onPhone, task.GetReceipts().ToUserId[:4])
				}
			}
		}
		if len(has) != 3 {
			t.Errorf("the phone has %d of 2 messages: Bob's devices together get %d of 3", onPhone, len(has))
		}
	}
}

func TestTicksForMessagesThatAreNotInMemory(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.s = NewState(u.s.owner, u.s.limits, Static{Rev: 9, LogSeq: 5000, DeliveredSeq: 10}, Loaded{
		Devices:      map[string]*chatv1.DeviceRow{bobPhone: {Kind: phone, State: active, AckedSeq: 10}},
		MessagesFrom: 4000,
	}, start)
	acks := Acks{must(ParseID[DeviceID](bobPhone)): 4500}
	if from, to := u.s.Unread(acks); from != 10 || to != 4000 {
		t.Errorf("read %d to %d", from, to)
	}
	older := Ticks{}
	older.Add(u.s.owner, &chatv1.LogEntry{Seq: 20, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: newID(), SenderId: alice, Chat: Direct(alice), SavedAtMs: 5, Content: text("x")}}})
	b := u.s.NewBatch(start)
	u.s.PlanAcks(b, acks, older)
	b.Seal()
	if b.DeleteMessagesUpTo != 4500 || !b.AddsTasks() || b.Static.DeliveredSeq != 4500 {
		t.Errorf("batch %+v", b)
	}
}

func TestRead(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	id := newID()
	resp := u.send(fromAlice(id, "", text("1")))
	read := Read{Device: bobPhone, Chat: Direct(alice), UpTo: []*chatv1.ReadUpTo{{SenderId: alice,
		UpTo: &commonv1.Position{SavedAtMs: resp.SavedAtMs, MessageId: id}}}}
	if err := u.do(func(b *Batch) error { return u.s.PlanRead(b, read) }); err != nil {
		t.Fatal(err)
	}
	if got := u.tasks(); !slices.Equal(got, []string{"copy", "Message", "ticks"}) || len(u.entries()) != 1 {
		t.Errorf("with one phone: tasks %v, %d entries", got, len(u.entries()))
	}
	u.register(bobWeb, web, "")
	read.Device = bobWeb
	if err := u.do(func(b *Batch) error { return u.s.PlanRead(b, read) }); err != nil {
		t.Fatal(err)
	}
	if got := u.tasks(); !slices.Equal(got, []string{"copy", "ticks", "ticks", "Dismiss"}) {
		t.Errorf("read on the website: tasks %v", got)
	}
	list := u.entries()
	if last := list[len(list)-1]; last.GetReadSync() == nil {
		t.Errorf("the phone is not told: %v", last)
	}
}

// A position later than now is only true if this log has just that message.
func TestReadCannotBeAheadOfTheClock(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	id := newID()
	saved := u.send(fromAlice(id, "", text("1"))).SavedAtMs
	later := saved + time.Hour.Milliseconds()
	before := len(u.tasks())
	for _, tt := range []struct {
		name string
		id   string
		at   int64
		tick bool
	}{
		{"no such message", newID(), later, false},
		{"this message, wrong time", id, later, false},
		{"true", id, saved, true},
	} {
		read := Read{Device: bobPhone, Chat: Direct(alice), UpTo: []*chatv1.ReadUpTo{{SenderId: alice,
			UpTo: &commonv1.Position{SavedAtMs: tt.at, MessageId: tt.id}}}}
		if err := u.do(func(b *Batch) error { return u.s.PlanRead(b, read) }); err != nil {
			t.Fatal(tt.name, err)
		}
		if got := len(u.tasks()) > before; got != tt.tick {
			t.Errorf("%s: blue tick %v", tt.name, got)
		}
	}
}

func TestDeletedMessageLosesItsPush(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	id := newID()
	u.send(fromAlice(id, "", photo()))
	u.send(fromAlice(newID(), id, del(id)))
	if got := u.tasks(); !slices.Equal(got, []string{"copy", "link", "copy", "link", "Retract"}) {
		t.Errorf("tasks %v", got)
	}
}

func appended(id, sender, device, prev string) *chatv1.LogEntry {
	return &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: id, Chat: Group(team), SenderId: sender, SenderDeviceId: device, PrevId: prev, SavedAtMs: 5, Content: text("x"),
	}}}
}

func TestCopies(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	add := func(e *chatv1.LogEntry) {
		t.Helper()
		if err := u.do(func(b *Batch) error { return u.s.PlanAppend(b, e, nil) }); err != nil {
			t.Fatal(err)
		}
	}
	one, two := newID(), newID()
	add(appended(one, alice, alicePhone, newID())) // the one before was sent before Bob joined
	if m := u.entries()[0].GetMessage(); m.PrevId != "" {
		t.Error("the app would wait for a message that never comes")
	}
	add(appended(two, alice, alicePhone, one))
	if m := u.entries()[1].GetMessage(); m.PrevId != one {
		t.Error("the previous message is lost")
	}
	add(appended(one, alice, alicePhone, ""))
	if len(u.entries()) != 2 || !u.last.Empty() {
		t.Error("a second copy was saved")
	}
	if got := u.tasks(); !slices.Equal(got, []string{"Message", "Message"}) {
		t.Errorf("tasks %v", got)
	}

	own := newID()
	add(appended(own, bob, bobPhone, ""))
	if len(u.entries()) != 2 {
		t.Error("the only device got its own message")
	}
	u.register(bobWeb, web, "")
	add(appended(own, bob, bobPhone, ""))
	if len(u.entries()) != 3 || len(u.tasks()) != 2 {
		t.Error("the other device needs it, without a push")
	}
}

func TestDeletedAccount(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	id := newID()
	u.send(fromAlice(id, "", text("x")))
	if err := u.do(u.s.PlanDeleteAccount); !errors.Is(err, ErrBusy) {
		t.Fatalf("the copy for the sender would be lost: %v", err)
	}
	_ = u.do(func(b *Batch) error { u.s.PlanDone(b, map[string]bool{u.s.Tasks()[0].Key: true}); return nil })
	if err := u.do(u.s.PlanDeleteAccount); err != nil {
		t.Fatal(err)
	}
	clear(u.rows)
	want(t, u.send(fromAlice(newID(), "", text("x"))), unknownChat)
	if err := u.do(func(b *Batch) error { return u.s.PlanAppend(b, appended(newID(), alice, alicePhone, ""), nil) }); err != nil {
		t.Error(err)
	}
	if len(u.entries()) != 0 || u.s.TaskCount() != 0 || !u.s.Deleted {
		t.Error("something was kept")
	}
	if err := u.do(func(b *Batch) error { return u.s.PlanRegister(b, bobOther, phone, "") }); !errors.Is(err, ErrDeviceGone) {
		t.Errorf("a device was added: %v", err)
	}
}

func TestDailyCheck(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	u.register(bobWeb, web, "")
	if !u.s.DevicesDue(start) {
		t.Error("never checked, but not due")
	}
	noted := u.s.DevicesNow()
	u.register(bobOther, web, "") // while User is asked
	fourth := newID()
	_ = u.do(func(b *Batch) error {
		u.s.PlanDevicesChecked(b, noted, []Listed{{ID: bobPhone, Kind: phone, Active: true}, {ID: fourth, Kind: web, Active: true}})
		return nil
	})
	got := u.s.DevicesNow()
	slices.Sort(got)
	wanted := []string{bobPhone, bobOther, fourth}
	slices.Sort(wanted)
	if !slices.Equal(got, wanted) {
		t.Errorf("devices %v, want %v", got, wanted)
	}
	if u.s.DevicesDue(u.now.Add(24*time.Hour)) || !u.s.DevicesDue(u.now.Add(24*time.Hour+time.Second)) {
		t.Error("the next check is not after a day")
	}
}

func TestMemoryIsLimited(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	prev := ""
	for range maxTail + 50 {
		id := newID()
		r := fromAlice(id, prev, text("x"))
		r.Hidden = false
		u.s.limits.MaxTasks = 1 << 20
		u.send(r)
		prev = id
	}
	if len(u.s.tail) != maxTail || u.s.ids.len() > maxIDs {
		t.Errorf("%d messages and %d ids in memory", len(u.s.tail), u.s.ids.len())
	}
	if first := u.s.tail[0].entry.Seq; u.s.TailFrom() >= first {
		t.Error("memory claims to have messages that it has not")
	}
}
