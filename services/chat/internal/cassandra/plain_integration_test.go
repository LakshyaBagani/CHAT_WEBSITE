//go:build integration

package cassandra

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// owned is a user with a master, and what that master has loaded.
type owned struct {
	*testing.T
	store *Store
	id    userlog.UserID
	epoch int64
	state *userlog.State
}

func claimed(t *testing.T, store *Store, o actor.ClaimOptions) *owned {
	t.Helper()
	u := &owned{T: t, store: store, id: userlog.UserID(uuid.New()), epoch: 5}
	u.load(o)
	return u
}

func (u *owned) load(o actor.ClaimOptions) userlog.Claimed {
	u.Helper()
	c, err := u.store.Claim(u.Context(), u.id, u.epoch, o)
	if err != nil {
		u.Fatal(err)
	}
	l, err := u.store.Load(u.Context(), u.id)
	if err != nil {
		u.Fatal(err)
	}
	u.state = userlog.NewState(u.id, userlog.Limits{MaxTasks: 1000, PushWait: time.Second}, c.Static, l, time.Now())
	return c
}

// add plans one message with a text of this many bytes.
func (u *owned) add(b *userlog.Batch, size int) (id string) {
	u.Helper()
	id = uuid.NewString()
	from := uuid.NewString()
	err := u.state.PlanAppend(b, &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: id, SenderId: from, SenderDeviceId: uuid.NewString(), Chat: userlog.Direct(from), SavedAtMs: time.Now().UnixMilli(),
		Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: strings.Repeat("x", size)}}},
	}}}, nil)
	if err != nil {
		u.Fatal(err)
	}
	return id
}

func (u *owned) save(b *userlog.Batch) {
	u.Helper()
	if err := u.store.Write(u.Context(), u.id, u.epoch, b); err != nil {
		u.Fatal(err)
	}
	u.state.Apply(b)
}

func (u *owned) send() (id string) {
	u.Helper()
	b := u.state.NewBatch(time.Now())
	id = u.add(b, 10)
	u.save(b)
	return id
}

func (u *owned) plain(w userlog.PlainWrite) {
	u.Helper()
	if err := u.store.WritePlain(u.Context(), u.id, w); err != nil {
		u.Fatal(err)
	}
}

func (u *owned) numbers(query string, into ...any) {
	u.Helper()
	if err := u.store.session.Query(query, gocql.UUID(u.id)).ScanContext(u.Context(), into...); err != nil {
		u.Fatal(err)
	}
}

func event(seq int64, size int) *chatv1.LogEntry {
	return &chatv1.LogEntry{Seq: seq, EntryId: strings.Repeat("e", size), PrevSeq: proto.Int64(seq - 1),
		Body: &chatv1.LogEntry_ReadSync{ReadSync: &chatv1.ReadSync{}}}
}

func pushTask(user string) *chatv1.TaskRow {
	return &chatv1.TaskRow{Work: &chatv1.TaskRow_Push{Push: &chatv1.PushTask{Command: &notificationv1.PushCommand{UserId: user}}}}
}

// before returns the store of another server: f runs once, just before its call
// with this name.
func before(store *Store, operation string, f func()) *Store {
	s := *store
	var once sync.Once
	s.measure = func(_ context.Context, _, name string) func(error) {
		if name == operation {
			once.Do(f)
		}
		return func(error) {}
	}
	return &s
}

func testPlain(t *testing.T, store *Store) {
	t.Run("timestamps and times to live", func(t *testing.T) {
		u := claimed(t, store, actor.ClaimOptions{})
		from := time.Now().UnixMicro()
		ms := time.Now().UnixMilli()
		u.plain(userlog.PlainWrite{
			Entries: []*chatv1.LogEntry{event(4, 1)}, Tasks: []userlog.PlainTask{{Key: "k", Row: pushTask("a")}},
			IDs: []userlog.IDRow{{ID: "a", Row: &chatv1.IdRow{Seq: 3}}}, Finished: map[userlog.Work]int64{userlog.WorkReal: ms},
			Confirmed: map[string]int64{"d": 3},
		})
		to := time.Now().UnixMicro()
		const day = 24 * 60 * 60
		for _, tt := range []struct {
			table, column string
			days          int   // 0: for ever
			number        int64 // the timestamp; 0: the clock
		}{
			{"user_entries", "body", 30, 0},
			{"plain_tasks", "body", 0, 0},
			{"entry_ids", "body", 60, 0},
			{"finished_tasks", "up_to", 0, ms},
			{"receipt_progress", "up_to", 60, 3},
		} {
			var at int64
			var ttl int
			u.numbers(`SELECT WRITETIME(`+tt.column+`), TTL(`+tt.column+`) FROM `+tt.table+` WHERE user_id = ?`, &at, &ttl)
			if ttl > tt.days*day || ttl < tt.days*day-60 {
				t.Errorf("%s: %d s left, want %d days", tt.table, ttl, tt.days)
			}
			if tt.number > 0 && at != tt.number || tt.number == 0 && (at < from || at > to) {
				t.Errorf("%s: timestamp %d", tt.table, at)
			}
		}
	})

	// The limit of Cassandra for a batch is 50 KB, but not if it is one mutation.
	t.Run("a large write", func(t *testing.T) {
		u := claimed(t, store, actor.ClaimOptions{Reserve: 1000})
		w := userlog.PlainWrite{Finished: map[userlog.Work]int64{userlog.WorkIDs: 1, userlog.WorkCopy: 1}, Confirmed: map[string]int64{"d": 1},
			Burnt: []userlog.Gap{{After: 200, Before: 300}}, DeleteTasksTo: "0", DeleteMessagesTo: 1, DeleteLogTasksTo: "0"}
		for seq := int64(1); seq <= 100; seq++ {
			w.Entries = append(w.Entries, event(seq, 3500))
			w.IDs = append(w.IDs, userlog.IDRow{ID: uuid.NewString(), Row: &chatv1.IdRow{Seq: seq}})
			w.Tasks = append(w.Tasks, userlog.PlainTask{Key: userlog.SeqKey(seq), Row: pushTask(strings.Repeat("t", 500))})
		}
		u.plain(w)
		rows, err := store.LoadPlain(t.Context(), u.id)
		if err != nil || len(rows.Entries) != 100 || len(rows.Tasks) != 100 || len(rows.Finished) != 2 || len(rows.Confirmed) != 1 {
			t.Errorf("%d entries, %d tasks, %v", len(rows.Entries), len(rows.Tasks), err)
		}
	})

	t.Run("a large batch with a condition", func(t *testing.T) {
		u := claimed(t, store, actor.ClaimOptions{Reserve: 1000})
		b := u.state.NewBatch(time.Now())
		for range 100 { // each one has a row for the id, the message, the order and the task
			u.add(b, 4300)
		}
		size := 0
		for _, r := range b.Puts {
			size += proto.Size(r.Body)
		}
		if size < 450<<10 || size > 512<<10 {
			t.Fatalf("the batch has %d bytes", size)
		}
		u.save(b)
		u.load(actor.ClaimOptions{})
		if n := len(u.state.Entries(0, 200, 10<<20, time.Now())); n != 100 || u.state.Rev != 1 {
			t.Errorf("%d messages, %+v", n, u.state.Static)
		}
	})

	// The timestamps of the batches come from the clock of the server, and those of
	// plain deletes are a day ahead of ours.
	t.Run("plain deletes between batches with a condition", func(t *testing.T) {
		u := claimed(t, store, actor.ClaimOptions{Reserve: 1000})
		var sent []string
		for range 4 {
			sent = append(sent, u.send())
		}
		messages := u.state.Entries(0, 10, 1<<20, time.Now())
		tasks := u.state.Tasks()
		u.plain(userlog.PlainWrite{DeleteMessagesTo: messages[2].Seq, DeleteLogTasksTo: tasks[1].Key})
		check := func(when string, wantMessages []int64, wantTasks int) {
			t.Helper()
			l, err := store.Load(t.Context(), u.id)
			var got []int64
			for _, m := range l.Messages {
				got = append(got, m.Entry.Seq)
			}
			if err != nil || !slices.Equal(got, wantMessages) || len(l.Tasks) != wantTasks {
				t.Errorf("%s: messages %v, want %v; %d tasks, want %d; %v", when, got, wantMessages, len(l.Tasks), wantTasks, err)
			}
		}
		check("after the delete", []int64{messages[3].Seq}, 2)

		sent = append(sent, u.send()) // the state still has all rows, and the master goes on with it
		last := u.state.LogSeq
		check("after another message", []int64{messages[3].Seq, last}, 3)

		// The ids are not touched: each one is still refused.
		for _, id := range sent {
			b := u.state.NewBatch(time.Now())
			b.Puts = append(b.Puts, userlog.Row{RowKey: userlog.RowKey{Kind: userlog.KindID, Sort: id}, Body: &chatv1.IdRow{}, TTL: time.Hour, OnlyIfNew: true})
			if err := store.Write(t.Context(), u.id, u.epoch, b); !errors.Is(err, actor.ErrConflict) {
				t.Errorf("an id was saved twice: %v", err)
			}
		}
		found, err := store.IDs(t.Context(), u.id, sent)
		if err != nil || len(found) != len(sent) {
			t.Errorf("%d of %d ids, %v", len(found), len(sent), err)
		}
		if c := u.load(actor.ClaimOptions{}); c.Rev != 5 || c.LogSeq != last {
			t.Errorf("static %+v", c)
		}
	})

	t.Run("all above the number of ids is one query", func(t *testing.T) {
		u := claimed(t, store, actor.ClaimOptions{Reserve: 1000})
		for from := int64(1); from <= 400; from += 100 {
			var w userlog.PlainWrite
			for seq := from; seq < from+100; seq++ {
				w.Entries = append(w.Entries, event(seq, 300))
			}
			u.plain(w)
		}
		u.plain(userlog.PlainWrite{Finished: map[userlog.Work]int64{userlog.WorkIDs: 50}})
		s, queries := *store, 0
		s.measure = func(_ context.Context, _, name string) func(error) {
			if name == "load_entries" { // one after the other
				queries++
			}
			return func(error) {}
		}
		rows, err := s.LoadPlain(t.Context(), u.id)
		if err != nil || len(rows.Entries) != 400 || queries != 2 { // the second one is for those below
			t.Errorf("%d entries with %d queries, %v", len(rows.Entries), queries, err)
		}
	})

	// Between two queries something can change, or another replica answers. If the rows
	// came from both, they could have a half of one write.
	t.Run("also if there are many", func(t *testing.T) {
		for _, saved := range []int64{0, 50} { // the number of ids
			u := claimed(t, store, actor.ClaimOptions{Reserve: 1000})
			for from := int64(1); from <= 700; from += 100 {
				var w userlog.PlainWrite
				for seq := from; seq < from+100; seq++ {
					w.Entries = append(w.Entries, event(seq, 300))
				}
				u.plain(w)
			}
			if saved > 0 {
				u.plain(userlog.PlainWrite{Finished: map[userlog.Work]int64{userlog.WorkIDs: saved}})
			}
			s, queries := *store, 0
			s.measure = func(_ context.Context, _, name string) func(error) {
				if name == "load_entries" {
					if queries++; queries == 2 {
						u.plain(userlog.PlainWrite{Burnt: []userlog.Gap{{After: 300, Before: 500}}})
					}
				}
				return func(error) {}
			}
			rows, err := s.LoadPlain(t.Context(), u.id)
			if err != nil || len(rows.Entries) != 700-199 {
				t.Errorf("number %d: %d entries with %d queries, %v", saved, len(rows.Entries), queries, err)
			}
		}
	})

	// The old master says that nothing of a failed write is left up to 3, while the
	// new one loads.
	for _, operation := range []string{"load_finished", "load_entries"} {
		t.Run("an old master cleans up before "+operation, func(t *testing.T) {
			u := claimed(t, store, actor.ClaimOptions{Reserve: 1000})
			top := event(3, 1)
			top.PrevSeq = proto.Int64(1)
			u.plain(userlog.PlainWrite{Entries: []*chatv1.LogEntry{event(1, 1), event(2, 1), top}})
			late := userlog.PlainWrite{Burnt: []userlog.Gap{{After: 1, Before: 3}}, Finished: map[userlog.Work]int64{userlog.WorkIDs: 3}}
			rows, err := before(store, operation, func() { u.plain(late) }).LoadPlain(t.Context(), u.id)
			if err != nil {
				t.Fatal(err)
			}
			if rows.Finished[userlog.WorkIDs] >= 2 && slices.ContainsFunc(rows.Entries, func(m userlog.Message) bool { return m.Entry.Seq == 2 }) {
				t.Errorf("seq 2 counts as real: %+v", rows)
			}
		})
	}
}

func testLateClaim(t *testing.T, store *Store) {
	// The new master has read the columns, and then a claim of the old one lands that
	// sets numbers aside.
	u := claimed(t, store, actor.ClaimOptions{Reserve: 10})
	late := func() {
		if _, err := store.Claim(t.Context(), u.id, 5, actor.ClaimOptions{Reserve: 1000}); err != nil {
			t.Error(err)
		}
	}
	c, err := before(store, "claim", late).Claim(t.Context(), u.id, 6, actor.ClaimOptions{Reserve: 1000})
	if err != nil || c.OwnerEpoch != 6 || c.LastSeq != 1010 || c.LogSeq != 2010 {
		t.Errorf("claimed %+v, %v", c, err)
	}
}
