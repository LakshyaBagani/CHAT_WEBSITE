package storetest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// Store is what both stores offer.
type Store interface {
	actor.LogStore
	actor.PlainStore
	actor.HintStore
	Hinted(ctx context.Context, slot shardroute.Slot, epoch int64, f func(userlog.UserID)) error
}

type user struct {
	t     *testing.T
	store Store
	id    userlog.UserID
	epoch int64
	state *userlog.State
}

func (u *user) load() {
	u.t.Helper()
	st, err := u.store.Claim(u.t.Context(), u.id, u.epoch, actor.ClaimOptions{})
	if err != nil {
		u.t.Fatal(err)
	}
	loaded, err := u.store.Load(u.t.Context(), u.id)
	if err != nil {
		u.t.Fatal(err)
	}
	u.state = userlog.NewState(u.id, userlog.Limits{MaxTasks: 100, PushWait: time.Second}, st.Static, loaded, time.Now())
}

// batch returns a batch with one message and its id.
func (u *user) batch(id string) *userlog.Batch {
	u.t.Helper()
	b := u.state.NewBatch(time.Now())
	from := uuid.NewString()
	entry := &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: id, SenderId: from, SenderDeviceId: uuid.NewString(), Chat: userlog.Direct(from), SavedAtMs: 1,
		Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "hello"}}},
	}}}
	if err := u.state.PlanAppend(b, entry, nil); err != nil {
		u.t.Fatal(err)
	}
	return b
}

func (u *user) write(b *userlog.Batch) error { return u.store.Write(u.t.Context(), u.id, u.epoch, b) }

func (u *user) save(b *userlog.Batch) {
	u.t.Helper()
	if err := u.write(b); err != nil {
		u.t.Fatal(err)
	}
	u.state.Apply(b)
}

// Run checks a store. Each part uses users of its own.
func Run(t *testing.T, store Store) {
	fresh := func(t *testing.T) *user {
		t.Parallel()
		u := &user{t: t, store: store, id: userlog.UserID(uuid.New()), epoch: 5}
		u.load()
		return u
	}

	t.Run("a new user is claimed and written", func(t *testing.T) {
		u := fresh(t)
		if u.state.Rev != 0 || u.state.OwnerEpoch != 5 || u.state.LogSeq != 0 {
			t.Fatalf("static %+v", u.state.Static)
		}
		id := uuid.NewString()
		b := u.batch(id)
		u.save(b)
		u.load()
		if u.state.Static != b.Static {
			t.Errorf("static %+v, want %+v", u.state.Static, b.Static)
		}
		if got := u.state.Entries(0, 10, 1000, time.Now()); len(got) != 1 || got[0].EntryId != id || got[0].GetMessage().Content.GetText().Text != "hello" {
			t.Errorf("entries %v", got)
		}
		if u.state.TaskCount() != 1 {
			t.Errorf("%d tasks", u.state.TaskCount())
		}
		row, err := store.Row(t.Context(), u.id, userlog.RowKey{Kind: userlog.KindID, Sort: id})
		if err != nil || row.(*chatv1.IdRow).Seq != 1 {
			t.Errorf("id row %v, %v", row, err)
		}
		if row, err := store.Row(t.Context(), u.id, userlog.RowKey{Kind: userlog.KindID, Sort: uuid.NewString()}); err != nil || row != nil {
			t.Errorf("missing row: %v, %v", row, err)
		}
	})

	t.Run("an id that exists refuses the whole batch", func(t *testing.T) {
		u := fresh(t)
		id := uuid.NewString()
		u.save(u.batch(id))
		u.load() // does not know the id any more
		b := u.batch(uuid.NewString())
		for _, r := range u.batch(id).Puts {
			if r.Kind == userlog.KindID {
				b.Puts = append(b.Puts, r)
			}
		}
		if err := u.write(b); !errors.Is(err, actor.ErrConflict) {
			t.Fatalf("error %v", err)
		}
		before := u.state.Static
		u.load()
		if u.state.Static != before || len(u.state.Entries(0, 10, 1000, time.Now())) != 1 {
			t.Error("a part of the batch was saved")
		}
	})

	t.Run("an old revision is refused", func(t *testing.T) {
		u := fresh(t)
		late := u.batch(uuid.NewString())
		u.save(u.batch(uuid.NewString()))
		if err := u.write(late); !errors.Is(err, actor.ErrConflict) {
			t.Errorf("error %v", err)
		}
	})

	t.Run("an old master is refused", func(t *testing.T) {
		old := fresh(t)
		b := old.batch(uuid.NewString())
		newer := &user{t: t, store: store, id: old.id, epoch: 6}
		newer.load()
		if err := old.write(b); !errors.Is(err, actor.ErrConflict) {
			t.Errorf("write: %v", err)
		}
		if _, err := store.Claim(t.Context(), old.id, 5, actor.ClaimOptions{}); !errors.Is(err, actor.ErrNewerMaster) {
			t.Errorf("claim: %v", err)
		}
		newer.save(newer.batch(uuid.NewString()))
		if _, err := store.Claim(t.Context(), old.id, 6, actor.ClaimOptions{}); err != nil {
			t.Errorf("a claim cannot be repeated: %v", err)
		}
	})

	t.Run("a write before the claim is found by the new master", func(t *testing.T) {
		old := fresh(t)
		old.save(old.batch(uuid.NewString()))
		newer := &user{t: t, store: store, id: old.id, epoch: 6}
		newer.load()
		if newer.state.Rev != 1 || len(newer.state.Entries(0, 10, 1000, time.Now())) != 1 {
			t.Error("the message is lost")
		}
	})

	t.Run("only one of two writers wins", func(t *testing.T) {
		u := fresh(t)
		const writers = 6
		batches := make([]*userlog.Batch, writers)
		for i := range batches {
			batches[i] = u.batch(uuid.NewString())
		}
		errs := make([]error, writers)
		var wg sync.WaitGroup
		for i, b := range batches {
			wg.Go(func() { errs[i] = u.write(b) })
		}
		wg.Wait()
		u.load()
		saved := len(u.state.Entries(0, 10, 1000, time.Now()))
		won := 0
		for _, err := range errs {
			if err == nil {
				won++
			}
		}
		if won > 1 || saved > 1 || won > saved {
			t.Errorf("%d writers were told that they won, %d messages: %v", won, saved, errs)
		}
	})

	t.Run("deleting", func(t *testing.T) {
		u := fresh(t)
		var ids []string
		for range 4 {
			ids = append(ids, uuid.NewString())
			u.save(u.batch(ids[len(ids)-1]))
		}
		b := u.state.NewBatch(time.Now())
		b.DeleteMessagesUpTo = u.state.Entries(0, 10, 10000, time.Now())[2].Seq
		b.Deletes = []userlog.RowKey{{Kind: userlog.KindTask, Sort: u.state.Tasks()[0].Key}}
		u.save(b)
		u.load()
		left := u.state.Entries(0, 10, 10000, time.Now())
		if len(left) != 1 || left[0].EntryId != ids[3] || u.state.TaskCount() != 3 {
			t.Errorf("%d messages and %d tasks are left", len(left), u.state.TaskCount())
		}
		b = u.state.NewBatch(time.Now())
		b.Static.Deleted = true
		u.save(b)
		u.load()
		if !u.state.Deleted || u.state.TaskCount() != 0 || len(u.state.Entries(0, 10, 10000, time.Now())) != 0 {
			t.Error("the account is not deleted")
		}
		row, err := store.Row(t.Context(), u.id, userlog.RowKey{Kind: userlog.KindID, Sort: ids[0]})
		if row != nil || err != nil {
			t.Errorf("an id is left: %v, %v", row, err)
		}
		if u.state.LogSeq != b.Static.LogSeq || u.state.Rev != b.ToRev {
			t.Error("the static columns are gone")
		}
	})

	t.Run("when a sender was blocked", func(t *testing.T) {
		u := fresh(t)
		device, sender := uuid.NewString(), uuid.NewString()
		row := &chatv1.HiddenRow{Ranges: []*chatv1.TimeRange{{FirstMs: 5, LastMs: 9}}, Open: true}
		b := u.batch(uuid.NewString())
		if err := u.state.PlanRegister(b, device, commonv1.DeviceKind_DEVICE_KIND_PHONE, ""); err != nil {
			t.Fatal(err)
		}
		b.Puts = append(b.Puts, userlog.Row{RowKey: userlog.RowKey{Kind: userlog.KindHidden, Sort: sender}, Body: row})
		u.save(b)
		l, err := store.Load(t.Context(), u.id)
		if err != nil || len(l.Hidden) != 1 || !proto.Equal(l.Hidden[sender], row) || len(l.Devices) != 1 || l.Devices[device] == nil {
			t.Errorf("loaded %v and %v, %v", l.Hidden, l.Devices, err)
		}
		b = u.state.NewBatch(time.Now())
		b.Static.Deleted = true
		u.save(b)
		if l, err := store.Load(t.Context(), u.id); err != nil || len(l.Hidden)+len(l.Devices) != 0 {
			t.Errorf("left after the account was deleted: %v and %v, %v", l.Hidden, l.Devices, err)
		}
	})

	t.Run("messages in parts", func(t *testing.T) {
		u := fresh(t)
		var want []int64
		for range 5 {
			b := u.batch(uuid.NewString())
			u.save(b)
			want = append(want, b.Static.LogSeq)
		}
		var got []int64
		after := int64(0)
		for {
			list, err := store.Messages(t.Context(), u.id, after, want[3], 2)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range list {
				got = append(got, e.Seq)
				after = e.Seq
			}
			if len(list) < 2 {
				break
			}
		}
		if !slices.Equal(got, want[:4]) {
			t.Errorf("got %v, want %v", got, want[:4])
		}
	})

	t.Run("a large batch", func(t *testing.T) {
		u := fresh(t)
		b := u.state.NewBatch(time.Now())
		for range 32 {
			from := uuid.NewString()
			id := uuid.NewString()
			err := u.state.PlanAppend(b, &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
				MessageId: id, SenderId: from, SenderDeviceId: uuid.NewString(), Chat: userlog.Direct(from), SavedAtMs: 1,
				Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: strings.Repeat("ß", 4096)}}},
			}}}, nil)
			if err != nil {
				t.Fatal(err)
			}
		}
		u.save(b)
		u.load()
		if n := len(u.state.Entries(0, 100, 10<<20, time.Now())); n != 32 {
			t.Errorf("%d messages", n)
		}
	})

	t.Run("only the newest 1 MiB is loaded", func(t *testing.T) {
		u := fresh(t)
		for range 6 {
			b := u.state.NewBatch(time.Now())
			for range 15 { // 210 KB
				id, from := uuid.NewString(), uuid.NewString()
				err := u.state.PlanAppend(b, &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
					MessageId: id, SenderId: from, SenderDeviceId: uuid.NewString(), Chat: userlog.Direct(from), SavedAtMs: 1,
					Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: strings.Repeat("x", 14<<10)}}},
				}}}, nil)
				if err != nil {
					t.Fatal(err)
				}
			}
			u.save(b)
		}
		l, err := store.Load(t.Context(), u.id)
		if err != nil {
			t.Fatal(err)
		}
		size := 0
		for _, m := range l.Messages {
			size += proto.Size(m.Entry)
		}
		n := len(l.Messages)
		if n == 0 || size > loadBytes || size < loadBytes-15<<10 || l.Messages[0].Entry.Seq != l.MessagesFrom+1 || l.Messages[n-1].Entry.Seq != u.state.LogSeq {
			t.Errorf("%d messages of %d bytes above %d", n, size, l.MessagesFrom)
		}
	})

	runClaim(t, store, fresh)
	runPlain(t, store, fresh)

	t.Run("hints", func(t *testing.T) {
		u := fresh(t)
		other := userlog.UserID(uuid.New())
		ctx := t.Context()
		err := errors.Join(store.PutHint(ctx, u.id, 5), store.PutHint(ctx, u.id, 5), store.PutHint(ctx, u.id, 7), store.PutHint(ctx, other, 5))
		if err != nil {
			t.Fatal(err)
		}
		hinted := func() (n int) {
			err := store.Hinted(ctx, shardroute.SlotOf(uuid.UUID(u.id)), u.epoch, func(id userlog.UserID) {
				if id == u.id {
					n++
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
		if n := hinted(); n != 1 {
			t.Errorf("named %d times", n)
		}
		if err := store.DeleteHints(ctx, u.id, 6); err != nil {
			t.Fatal(err)
		}
		if hinted() != 1 {
			t.Error("the hint of a newer master is gone")
		}
		if err := store.DeleteHints(ctx, u.id, 7); err != nil {
			t.Fatal(err)
		}
		if hinted() != 0 {
			t.Error("the hint is still there")
		}
	})
}
