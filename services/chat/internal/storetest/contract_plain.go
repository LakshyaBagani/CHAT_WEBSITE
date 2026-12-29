package storetest

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

func ticks(id string, seqs ...int64) (list []*chatv1.LogEntry) {
	for _, seq := range seqs {
		list = append(list, &chatv1.LogEntry{Seq: seq, EntryId: id, Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{
			Receipts: []*chatv1.Receipt{{FromUserId: id, Kind: chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED}},
		}}})
	}
	return list
}

func tasks(who string, keys ...string) (list []userlog.PlainTask) {
	for _, key := range keys {
		list = append(list, userlog.PlainTask{Key: key, Row: &chatv1.TaskRow{Work: &chatv1.TaskRow_Push{
			Push: &chatv1.PushTask{Command: &notificationv1.PushCommand{UserId: who}}}}})
	}
	return list
}

func ids(seq int64, names ...string) (list []userlog.IDRow) {
	for _, id := range names {
		list = append(list, userlog.IDRow{ID: id, Row: &chatv1.IdRow{Seq: seq}})
	}
	return list
}

func (u *user) ids(names ...string) map[string]*chatv1.IdRow {
	u.t.Helper()
	found, err := u.store.IDs(u.t.Context(), u.id, names)
	if err != nil {
		u.t.Fatal(err)
	}
	return found
}

func (u *user) plain(writes ...userlog.PlainWrite) {
	u.t.Helper()
	for _, w := range writes {
		if err := u.store.WritePlain(u.t.Context(), u.id, w); err != nil {
			u.t.Fatal(err)
		}
	}
}

func (u *user) rows() userlog.PlainRows {
	u.t.Helper()
	rows, err := u.store.LoadPlain(u.t.Context(), u.id)
	if err != nil {
		u.t.Fatal(err)
	}
	return rows
}

func (u *user) wantSeqs(want ...int64) {
	u.t.Helper()
	var got []int64
	for _, m := range u.rows().Entries {
		got = append(got, m.Entry.Seq)
	}
	if !slices.Equal(got, want) {
		u.t.Errorf("ticks %v, want %v", got, want)
	}
}

// runPlain checks the tables that are written without a condition. Whatever
// order the writes arrive in, the result must be the same.
func runPlain(t *testing.T, store Store, fresh func(*testing.T) *user) {
	device := uuid.NewString()

	t.Run("plain: nothing at first", func(t *testing.T) {
		u := fresh(t)
		if rows := u.rows(); len(rows.Entries) != 0 || rows.EntriesFrom != 0 || len(rows.Finished) != 0 || len(rows.Confirmed) != 0 {
			t.Errorf("rows %+v", rows)
		}
	})

	t.Run("plain: all at once", func(t *testing.T) {
		u := fresh(t)
		u.plain(userlog.PlainWrite{Entries: ticks("a", 3, 4, 5)}, userlog.PlainWrite{
			Entries: ticks("b", 6), Finished: map[userlog.Work]int64{userlog.WorkCopy: 5, userlog.WorkPush: 2},
			Confirmed: map[string]int64{device: 4}, DeleteEntriesTo: 4,
		})
		u.wantSeqs(5, 6)
		rows := u.rows()
		if rows.Finished[userlog.WorkCopy] != 5 || rows.Finished[userlog.WorkPush] != 2 || len(rows.Finished) != 2 ||
			rows.Confirmed[device] != 4 || len(rows.Confirmed) != 1 {
			t.Errorf("rows %+v", rows)
		}
		e := rows.Entries[1]
		if e.Entry.EntryId != "b" || e.Entry.GetReceipts().Receipts[0].FromUserId != "b" ||
			e.TTL > userlog.TickTTL || e.TTL < userlog.TickTTL-time.Hour {
			t.Errorf("entry %v with %v left", e.Entry, e.TTL)
		}
	})

	t.Run("plain: lower numbers lose, in any order", func(t *testing.T) {
		u := fresh(t)
		for _, n := range []int64{7, 9, 8, 9, 1} {
			u.plain(userlog.PlainWrite{Finished: map[userlog.Work]int64{userlog.WorkReceipts: n}, Confirmed: map[string]int64{device: n}})
		}
		if rows := u.rows(); rows.Finished[userlog.WorkReceipts] != 9 || rows.Confirmed[device] != 9 {
			t.Errorf("rows %+v", rows)
		}
	})

	t.Run("plain: a delete also hides what comes later", func(t *testing.T) {
		u := fresh(t)
		u.plain(userlog.PlainWrite{Entries: ticks("a", 1, 2, 8)}, userlog.PlainWrite{DeleteEntriesTo: 6},
			userlog.PlainWrite{DeleteEntriesTo: 3}, userlog.PlainWrite{Entries: ticks("late", 2, 6, 7)})
		u.wantSeqs(7, 8)
	})

	t.Run("plain: twice is once", func(t *testing.T) {
		u := fresh(t)
		w := userlog.PlainWrite{Entries: ticks("a", 4, 5), Finished: map[userlog.Work]int64{userlog.WorkCopy: 3},
			Confirmed: map[string]int64{device: 3}, DeleteEntriesTo: 4}
		u.plain(w, w)
		u.wantSeqs(5)
	})

	t.Run("plain: at the same time", func(t *testing.T) {
		u := fresh(t)
		var wg sync.WaitGroup
		for n := int64(1); n <= 20; n++ {
			wg.Go(func() {
				err := store.WritePlain(t.Context(), u.id, userlog.PlainWrite{Entries: ticks("a", n),
					Finished: map[userlog.Work]int64{userlog.WorkCopy: n}, DeleteEntriesTo: n - 10})
				if err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		u.wantSeqs(11, 12, 13, 14, 15, 16, 17, 18, 19, 20)
		if n := u.rows().Finished[userlog.WorkCopy]; n != 20 {
			t.Errorf("finished up to %d", n)
		}
	})

	t.Run("plain: ticks in parts", func(t *testing.T) {
		u := fresh(t)
		u.plain(userlog.PlainWrite{Entries: ticks("a", 2, 3, 5, 8, 9)})
		var got []int64
		for after := int64(2); ; {
			list, err := store.Entries(t.Context(), u.id, after, 8, 2)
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
		if !slices.Equal(got, []int64{3, 5, 8}) {
			t.Errorf("got %v", got)
		}
	})

	t.Run("plain: only the newest ticks are loaded", func(t *testing.T) {
		u := fresh(t)
		for from := int64(1); from <= 1100; from += 100 {
			var seqs []int64
			for seq := from; seq < from+100; seq++ {
				seqs = append(seqs, seq)
			}
			u.plain(userlog.PlainWrite{Entries: ticks("a", seqs...)})
		}
		rows := u.rows()
		if n := len(rows.Entries); n != loadMessages || rows.EntriesFrom != 100 || rows.Entries[0].Entry.Seq != 101 || rows.Entries[n-1].Entry.Seq != 1100 {
			t.Errorf("%d ticks from %d", n, rows.EntriesFrom)
		}
	})

	t.Run("plain: users do not mix", func(t *testing.T) {
		u, other := fresh(t), &user{t: t, store: store, id: userlog.UserID(uuid.New()), epoch: 5}
		u.plain(userlog.PlainWrite{Entries: ticks("a", 1, 2)})
		other.plain(userlog.PlainWrite{DeleteEntriesTo: 5, Finished: map[userlog.Work]int64{userlog.WorkCopy: 5}})
		u.wantSeqs(1, 2)
		if len(u.rows().Finished) != 0 {
			t.Error("finished tasks of another user")
		}
	})

	t.Run("plain: of two writes the later one stays", func(t *testing.T) {
		u := fresh(t)
		for i, id := range []string{"b", "a"} { // the clock decides, not the content
			u.plain(userlog.PlainWrite{Entries: ticks(id, 4), Tasks: tasks(id, "1"), IDs: ids(int64(9-i), "x")})
			time.Sleep(5 * time.Millisecond)
		}
		rows := u.rows()
		if len(rows.Entries) != 1 || rows.Entries[0].Entry.EntryId != "a" || rows.Tasks["1"].GetPush().GetCommand().GetUserId() != "a" {
			t.Errorf("rows %+v", rows)
		}
		if found := u.ids("x"); found["x"].GetSeq() != 8 {
			t.Errorf("ids %v", found)
		}
	})

	t.Run("plain: a message that comes late has less time", func(t *testing.T) {
		u := fresh(t)
		const day = 24 * time.Hour
		copied := func(seq int64, age time.Duration) *chatv1.LogEntry {
			return &chatv1.LogEntry{Seq: seq, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{SavedAtMs: time.Now().Add(-age).UnixMilli()}}}
		}
		u.plain(userlog.PlainWrite{Entries: []*chatv1.LogEntry{copied(1, 0), copied(2, 29*day)}})
		err := store.WritePlain(t.Context(), u.id, userlog.PlainWrite{
			Entries: []*chatv1.LogEntry{copied(3, 0), copied(4, 31*day)}, Finished: map[userlog.Work]int64{userlog.WorkIDs: 4}})
		if !errors.Is(err, actor.ErrExpired) || len(u.rows().Finished) != 0 {
			t.Errorf("a message whose time is over: %v", err)
		}
		u.wantSeqs(1, 2)
		for i, want := range []time.Duration{30 * day, day} {
			if ttl := u.rows().Entries[i].TTL; ttl > want || ttl < want-time.Hour {
				t.Errorf("entry %d has %v left, want %v", i+1, ttl, want)
			}
		}
	})

	t.Run("plain: burnt numbers", func(t *testing.T) {
		u := fresh(t)
		u.plain(userlog.PlainWrite{Entries: ticks("a", 1, 2, 3, 6, 9)},
			userlog.PlainWrite{Entries: ticks("b", 10), Burnt: []userlog.Gap{{After: 1, Before: 3}, {After: 3, Before: 9}}},
			userlog.PlainWrite{Entries: ticks("late", 2, 4, 8)})
		u.wantSeqs(1, 3, 9, 10)
	})

	t.Run("plain: tasks", func(t *testing.T) {
		u := fresh(t)
		const first, second, third = "0000000000000004:00", "0000000000000004:01", "0000000000000010:00"
		u.plain(userlog.PlainWrite{Tasks: tasks("a", first, second, third)})
		if rows := u.rows(); len(rows.Tasks) != 3 || rows.Tasks[second].GetPush().GetCommand().GetUserId() != "a" {
			t.Errorf("tasks %v", rows.Tasks)
		}
		// Finished ones are there until they are deleted.
		u.plain(userlog.PlainWrite{Finished: map[userlog.Work]int64{userlog.WorkPush: 16}, DeleteTasksTo: second},
			userlog.PlainWrite{Tasks: tasks("late", first)})
		if rows := u.rows(); len(rows.Tasks) != 1 || rows.Tasks[third] == nil {
			t.Errorf("tasks %v", rows.Tasks)
		}
	})

	t.Run("plain: what is finished", func(t *testing.T) {
		u := fresh(t)
		want := map[userlog.Work]int64{userlog.WorkDelivered: 3, userlog.WorkIDs: 4, userlog.WorkReal: time.Now().UnixMilli()}
		u.plain(userlog.PlainWrite{Finished: want}, userlog.PlainWrite{Finished: map[userlog.Work]int64{userlog.WorkReal: 5}})
		if got := u.rows().Finished; !maps.Equal(got, want) {
			t.Errorf("finished %v, want %v", got, want)
		}
	})

	t.Run("plain: ids of both tables", func(t *testing.T) {
		u := fresh(t)
		sent := uuid.NewString()
		u.save(u.batch(sent))
		u.plain(userlog.PlainWrite{IDs: ids(7, "copied", "other")})
		found := u.ids(sent, "copied", "missing")
		if len(found) != 2 || found[sent].GetSeq() != 1 || found["copied"].GetSeq() != 7 {
			t.Errorf("ids %v", found)
		}
		if found := u.ids(); len(found) != 0 {
			t.Errorf("without a question: %v", found)
		}
	})

	t.Run("plain: many ids at once", func(t *testing.T) {
		u := fresh(t)
		sent := uuid.NewString()
		u.save(u.batch(sent))
		var names []string
		for i := range 250 {
			names = append(names, fmt.Sprintf("%03d", i))
		}
		for page := range slices.Chunk(names, 100) {
			u.plain(userlog.PlainWrite{IDs: ids(7, page...)})
		}
		if found := u.ids(append(names, sent, "missing")...); len(found) != 251 || found[sent].GetSeq() != 1 || found["249"].GetSeq() != 7 {
			t.Errorf("%d ids", len(found))
		}
	})

	t.Run("plain: rows of the log are deleted", func(t *testing.T) {
		u := fresh(t)
		var sent []string
		for range 4 {
			sent = append(sent, uuid.NewString())
			u.save(u.batch(sent[len(sent)-1]))
		}
		late := u.state.Tasks()[0]
		u.plain(userlog.PlainWrite{DeleteMessagesTo: u.state.Entries(0, 10, 10000, time.Now())[1].Seq},
			userlog.PlainWrite{DeleteLogTasksTo: u.state.Tasks()[2].Key})
		u.load()
		left := u.state.Entries(0, 10, 10000, time.Now())
		if len(left) != 2 || left[0].EntryId != sent[2] || u.state.TaskCount() != 1 {
			t.Errorf("%d messages and %d tasks are left", len(left), u.state.TaskCount())
		}
		if len(u.ids(sent...)) != 4 {
			t.Error("an id is gone")
		}
		// Later rows have higher numbers. One with an old number stays hidden.
		b := u.batch(uuid.NewString())
		b.Puts = append(b.Puts, userlog.Row{RowKey: userlog.RowKey{Kind: userlog.KindTask, Sort: late.Key}, Body: late.TaskRow})
		u.save(b)
		u.load()
		if n := len(u.state.Entries(0, 10, 10000, time.Now())); n != 3 || u.state.TaskCount() != 2 {
			t.Errorf("%d messages and %d tasks after another one", n, u.state.TaskCount())
		}
	})

	// Rows of failed writes can be anywhere above the saved number of ids, so a load
	// must have all of them.
	many := func(u *user, body int, journal bool) {
		for from := int64(1); from <= 1300; from += 100 {
			var w userlog.PlainWrite
			for seq := from; seq < from+100; seq++ {
				e := &chatv1.LogEntry{Seq: seq, EntryId: strings.Repeat("e", body), Body: &chatv1.LogEntry_ReadSync{ReadSync: &chatv1.ReadSync{}}}
				if journal {
					e.PrevSeq = proto.Int64(seq - 1)
				}
				w.Entries = append(w.Entries, e)
			}
			u.plain(w)
		}
	}
	for _, tt := range []struct {
		name    string
		body    int
		journal bool
		ids     int64
		from    int64
	}{
		{"the newest ones are enough", 10, true, 1290, 300},
		{"all above the number of ids", 10, true, 50, 50},
		{"all, if that number is not known", 10, true, 0, 0},
		{"from before the journal", 10, false, 0, 300},
		{"large ones", 2000, true, 1290, 778}, // 522 of them are 1 MiB
		{"large ones above the number of ids", 2000, true, 700, 700},
	} {
		t.Run("plain: a load of many entries: "+tt.name, func(t *testing.T) {
			u := fresh(t)
			many(u, tt.body, tt.journal)
			if tt.ids > 0 {
				u.plain(userlog.PlainWrite{Finished: map[userlog.Work]int64{userlog.WorkIDs: tt.ids}})
			}
			rows := u.rows()
			n := len(rows.Entries)
			if n == 0 || rows.EntriesFrom != tt.from || rows.Entries[0].Entry.Seq != tt.from+1 || rows.Entries[n-1].Entry.Seq != 1300 || int64(n) != 1300-tt.from {
				t.Errorf("%d entries from %d, want those from %d", n, rows.EntriesFrom, tt.from)
			}
		})
	}

	t.Run("plain: everything of an account is deleted", func(t *testing.T) {
		u := fresh(t)
		all := userlog.PlainWrite{Entries: ticks("a", 1, 2), Tasks: tasks("a", "1"), IDs: ids(1, "a"),
			Finished: map[userlog.Work]int64{userlog.WorkCopy: 5, userlog.WorkReal: time.Now().UnixMilli()}, Confirmed: map[string]int64{device: 1}}
		u.plain(all)
		if err := store.DropPlain(t.Context(), u.id); err != nil {
			t.Fatal(err)
		}
		all.Entries = ticks("late", 3)
		u.plain(all) // of an old master
		if rows := u.rows(); len(rows.Entries)+len(rows.Tasks)+len(rows.Finished)+len(rows.Confirmed)+len(u.ids("a")) != 0 {
			t.Errorf("left: %+v", rows)
		}
	})
}
