package storetest

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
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
	for _, m := range u.rows().Receipts {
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
		if rows := u.rows(); len(rows.Receipts) != 0 || rows.ReceiptsFrom != 0 || len(rows.Finished) != 0 || len(rows.Confirmed) != 0 {
			t.Errorf("rows %+v", rows)
		}
	})

	t.Run("plain: all at once", func(t *testing.T) {
		u := fresh(t)
		u.plain(userlog.PlainWrite{Receipts: ticks("a", 3, 4, 5)}, userlog.PlainWrite{
			Receipts: ticks("b", 6), Finished: map[userlog.Work]int64{userlog.WorkCopy: 5, userlog.WorkPush: 2},
			Confirmed: map[string]int64{device: 4}, DeleteReceiptsTo: 4,
		})
		u.wantSeqs(5, 6)
		rows := u.rows()
		if rows.Finished[userlog.WorkCopy] != 5 || rows.Finished[userlog.WorkPush] != 2 || len(rows.Finished) != 2 ||
			rows.Confirmed[device] != 4 || len(rows.Confirmed) != 1 {
			t.Errorf("rows %+v", rows)
		}
		e := rows.Receipts[1]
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
		u.plain(userlog.PlainWrite{Receipts: ticks("a", 1, 2, 8)}, userlog.PlainWrite{DeleteReceiptsTo: 6},
			userlog.PlainWrite{DeleteReceiptsTo: 3}, userlog.PlainWrite{Receipts: ticks("late", 2, 6, 7)})
		u.wantSeqs(7, 8)
	})

	t.Run("plain: twice is once", func(t *testing.T) {
		u := fresh(t)
		w := userlog.PlainWrite{Receipts: ticks("a", 4, 5), Finished: map[userlog.Work]int64{userlog.WorkCopy: 3},
			Confirmed: map[string]int64{device: 3}, DeleteReceiptsTo: 4}
		u.plain(w, w)
		u.wantSeqs(5)
	})

	t.Run("plain: at the same time", func(t *testing.T) {
		u := fresh(t)
		var wg sync.WaitGroup
		for n := int64(1); n <= 20; n++ {
			wg.Go(func() {
				err := store.WritePlain(t.Context(), u.id, userlog.PlainWrite{Receipts: ticks("a", n),
					Finished: map[userlog.Work]int64{userlog.WorkCopy: n}, DeleteReceiptsTo: n - 10})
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
		u.plain(userlog.PlainWrite{Receipts: ticks("a", 2, 3, 5, 8, 9)})
		var got []int64
		for after := int64(2); ; {
			list, err := store.Ticks(t.Context(), u.id, after, 8, 2)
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
			u.plain(userlog.PlainWrite{Receipts: ticks("a", seqs...)})
		}
		rows := u.rows()
		if n := len(rows.Receipts); n != loadMessages || rows.ReceiptsFrom != 100 || rows.Receipts[0].Entry.Seq != 101 || rows.Receipts[n-1].Entry.Seq != 1100 {
			t.Errorf("%d ticks from %d", n, rows.ReceiptsFrom)
		}
	})

	t.Run("plain: users do not mix", func(t *testing.T) {
		u, other := fresh(t), &user{t: t, store: store, id: userlog.UserID(uuid.New()), epoch: 5}
		u.plain(userlog.PlainWrite{Receipts: ticks("a", 1, 2)})
		other.plain(userlog.PlainWrite{DeleteReceiptsTo: 5, Finished: map[userlog.Work]int64{userlog.WorkCopy: 5}})
		u.wantSeqs(1, 2)
		if len(u.rows().Finished) != 0 {
			t.Error("finished tasks of another user")
		}
	})

	t.Run("plain: everything of an account is deleted", func(t *testing.T) {
		u := fresh(t)
		all := userlog.PlainWrite{Receipts: ticks("a", 1, 2), Finished: map[userlog.Work]int64{userlog.WorkCopy: 5}, Confirmed: map[string]int64{device: 1}}
		u.plain(all)
		if err := store.DropPlain(t.Context(), u.id); err != nil {
			t.Fatal(err)
		}
		all.Receipts = ticks("late", 3)
		u.plain(all) // of an old master
		if rows := u.rows(); len(rows.Receipts)+len(rows.Finished)+len(rows.Confirmed) != 0 {
			t.Errorf("left: %+v", rows)
		}
	})
}
