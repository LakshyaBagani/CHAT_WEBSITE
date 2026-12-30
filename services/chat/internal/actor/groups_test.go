package actor_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// room is a group with its own log. The owner of the world is a member from the start.
type room struct {
	w    *world
	id   string
	last int64
}

// withGroups is withJournal, but groups have their own logs and nobody has copies.
func withGroups(t *testing.T, test func(t *testing.T, w *world, c *calls, r *room)) {
	t.Helper()
	withJournal(t, func(t *testing.T, w *world, c *calls) {
		w.actors.Close()
		w.config.Limits.Shared, w.config.Limits.Fixes.ExpiredTicks = true, true
		since := time.Now().UnixMilli()
		w.stays = func() ([]userlog.Stay, error) { return []userlog.Stay{{JoinedVersion: 1, JoinedMs: since}}, nil }
		w.actors = w.master(2)
		r := &room{w: w, id: uuid.NewString()}
		w.must(r.post(uuid.NewString()))
		w.attach("c1")
		synctest.Wait()
		w.ackAll("c1")
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		c.reset()
		test(t, w, c, r)
	})
}

// post saves a message in the log of the group, and returns the news of it for a member.
func (r *room) post(id string) actor.Offer {
	r.w.t.Helper()
	synctest.Wait()
	e := copied(id, uuid.NewString(), r.id, "").Entry
	e.Seq, e.PrevSeq, e.GroupVersion = r.last+1, proto.Int64(r.last), 1
	around := r.w.store.Around
	r.w.store.Around = nil // it is not the owner's write
	err := storetest.Groups{Memory: r.w.store}.WritePlain(r.w.t.Context(), must(userlog.ParseID[userlog.UserID](r.id)), userlog.PlainWrite{Entries: []*chatv1.LogEntry{e}})
	r.w.store.Around = around
	if err != nil {
		r.w.t.Fatal(err)
	}
	r.last++
	return actor.Offer{Entry: e, Place: &chatv1.LogPlace{Seq: e.Seq, PrevSeq: e.PrevSeq}}
}

// messages returns the ids of messages that a connection got.
func (w *world) messages(conn string) (ids []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.got[conn] {
		if e.GetMessage() != nil {
			ids = append(ids, e.EntryId)
		}
	}
	return ids
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// The numbers here are the reason for the logs of groups.
func TestWhatAGroupMessageCostsAMember(t *testing.T) {
	for _, tt := range []struct {
		name string
		do   func(w *world, r *room)
		want map[string]int
	}{
		{"one", func(w *world, r *room) { w.must(r.post(uuid.NewString())) },
			map[string]int{"write_plain": 2, "confirm": 1}},
		{"100, one a second", func(w *world, r *room) {
			for range 100 {
				w.must(r.post(uuid.NewString()))
				synctest.Wait()
				w.ackAll("c1")
				time.Sleep(time.Second)
			}
		}, map[string]int{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
				tt.do(w, r)
				synctest.Wait()
				w.ackAll("c1")
				time.Sleep(3 * time.Minute)
				synctest.Wait()
				t.Logf("%s: %v", tt.name, c.n)
				if len(tt.want) > 0 && !sameCounts(c.n, tt.want) {
					t.Errorf("got %v, want %v", c.n, tt.want)
				}
				if c.count("write_plain") > 210 || c.count("write") > 0 {
					t.Errorf("more than with copies: %v", c.n)
				}
				w.nothingIsLeft("c1")
			})
		})
	}
}

func sameCounts(got, want map[string]int) bool {
	for name, n := range got {
		if want[name] != n {
			return false
		}
	}
	return len(got) == len(want)
}

// Whoever was told that a member will get a message forgets it. So there must be a trace
// of it, and this server must still be the master.
func TestAnOfferIsAnsweredWhenItIsSafe(t *testing.T) {
	for _, lost := range []string{"put_hint", "confirm"} {
		t.Run(lost, func(t *testing.T) {
			withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
				time.Sleep(10 * time.Minute) // the actor has stopped, and there is no hint
				c.next(lost, func(func() error) error { time.Sleep(time.Second); return context.DeadlineExceeded })
				id := uuid.NewString()
				offer := r.post(id)
				answer := w.start(offer)
				time.Sleep(500 * time.Millisecond)
				if answered(answer) || slices.Contains(w.received("c1"), id) {
					t.Fatal("too early")
				}
				time.Sleep(time.Second)
				err := <-answer
				if err != nil {
					w.must(offer)
				}
				time.Sleep(time.Second)
				w.wantOnce("c1", id)
				w.nothingIsLeft("c1")
			})
		})
	}
}

// The master dies right after its answer. Nothing but the hint is there.
func TestANewMasterFindsWhatWasOffered(t *testing.T) {
	for _, acked := range []bool{false, true} {
		withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
			ids := []string{uuid.NewString(), uuid.NewString()}
			for _, id := range ids {
				w.must(r.post(id))
			}
			synctest.Wait()
			if acked { // in memory only
				w.ackAll("c1")
			}
			old := w.actors
			w.store.Around = nil
			w.actors = w.master(3)
			w.attach("c1")
			time.Sleep(5 * time.Second)
			old.Close()
			for _, id := range ids {
				w.wantTimes("c1", id, 2)
			}
			w.ackAll("c1")
			time.Sleep(10 * time.Second)
			if n := w.sent("Receipts"); n < 2 {
				t.Errorf("%d ticks", n)
			}
			w.nothingIsLeft("c1")
		})
	}
}

func TestAnOldMasterCannotTakeAnOffer(t *testing.T) {
	withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
		old := w.actors
		offer := r.post(uuid.NewString())
		next := w.master(3)
		if _, err := old.Do(t.Context(), w.owner, offer); err == nil {
			t.Error("the old master said yes")
		}
		w.actors = next
		w.attach("c1")
		w.must(offer)
		synctest.Wait()
		w.wantOnce("c1", offer.Entry.EntryId)
		old.Close()
		w.nothingIsLeft("c1")
	})
}

// A direct message is saved at the same time.
func TestOffersAndABatch(t *testing.T) {
	withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
		s := newSender()
		var want []string
		for range 30 {
			id := uuid.NewString()
			offer := r.post(id)
			c.next("write", func(do func() error) error { time.Sleep(20 * time.Millisecond); return do() })
			answer := w.start(offer)
			want = append(want, w.send(s), id)
			if err := <-answer; err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(5 * time.Second)
		for _, id := range want {
			w.wantOnce("c1", id)
		}
		w.nothingIsLeft("c1")
	})
}

// The first message of a group: nobody knows yet where it begins for the member.
func TestANewGroupNeedsItsStart(t *testing.T) {
	withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
		stays := w.stays
		other := &room{w: w, id: uuid.NewString()}
		offer := other.post(uuid.NewString())
		w.stays = func() ([]userlog.Stay, error) { return nil, errors.New("the Group service is away") }
		if err := w.try(offer); err == nil {
			t.Error("it is taken without a start")
		}
		w.stays = stays
		w.must(offer)
		synctest.Wait()
		w.wantOnce("c1", offer.Entry.EntryId)
		w.nothingIsLeft("c1")
	})
}

// The phone was away. The actor has stopped, and the messages are only in the group.
func TestCatchingUpInAGroup(t *testing.T) {
	withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
		w.set(func() { w.alive["c1"] = false; clear(w.routes) })
		var want []string
		for i := range 1300 {
			id := uuid.NewString()
			want = append(want, id)
			w.must(r.post(id))
			if i%100 == 0 {
				time.Sleep(time.Minute)
			}
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		c.reset()
		w.connect("c2")
		w.attach("c2")
		for range 40 {
			time.Sleep(time.Second)
			synctest.Wait()
			w.ackAll("c2")
		}
		got := w.messages("c2")
		if !slices.Equal(got, want) {
			t.Errorf("got %d of %d messages, or in another order", len(got), len(want))
		}
		if n := len(w.received("c2")) - len(got); n > 2 {
			t.Errorf("%d entries that say nothing", n)
		}
		t.Logf("for %d messages: %v", len(want), c.n)
		w.nothingIsLeft("c2")
	})
}

// The phone confirms nothing for a while, and more comes than fits into memory.
func TestASlowPhoneInABusyGroup(t *testing.T) {
	withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
		var want []string
		for range 1300 {
			id := uuid.NewString()
			want = append(want, id)
			w.must(r.post(id))
			time.Sleep(100 * time.Millisecond)
		}
		if n := c.count("group_after"); n > 20 {
			t.Errorf("%d reads", n)
		}
		for range 60 {
			time.Sleep(time.Second)
			synctest.Wait()
			w.ackAll("c1")
		}
		got := map[string]bool{}
		for _, id := range w.messages("c1") {
			got[id] = true
		}
		for _, id := range want {
			if !got[id] {
				t.Fatal("one is missing")
			}
		}
		t.Logf("for %d messages: %v", len(want), c.n)
		w.nothingIsLeft("c1")
	})
}

// He left. What was sent before is still for him, and the rest is not.
func TestAFormerMemberCatchesUp(t *testing.T) {
	withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
		w.set(func() { w.alive["c1"] = false; clear(w.routes) })
		before := uuid.NewString()
		w.must(r.post(before))
		stays := must(w.stays())
		stays[0].LeftVersion, stays[0].LeftMs = 2, time.Now().UnixMilli()
		after := r.post(uuid.NewString())
		after.Entry.GroupVersion = 2 // the row says so too
		r.last--
		row := proto.CloneOf(after.Entry)
		w.store.Around = nil
		if err := (storetest.Groups{Memory: w.store}).WritePlain(t.Context(), must(userlog.ParseID[userlog.UserID](r.id)), userlog.PlainWrite{Entries: []*chatv1.LogEntry{row}}); err != nil {
			t.Fatal(err)
		}
		r.last++
		w.stays = func() ([]userlog.Stay, error) { return stays, nil }
		w.actors.Close()
		w.actors = w.master(3)
		w.connect("c2")
		w.attach("c2")
		time.Sleep(time.Minute)
		if got := w.received("c2"); !slices.Contains(got, before) || slices.Contains(got, row.EntryId) {
			t.Errorf("got %v, want only %s", got, before)
		}
		w.nothingIsLeft("c2")
	})
}

// An admin deletes a message of somebody else. It is only in the log of the group.
func TestAnAdminDeletesAMessageOfAnother(t *testing.T) {
	for _, tt := range []struct {
		name   string
		admin  bool
		target func(r *room) *chatv1.LogEntry
		want   chatv1.SendResult
	}{
		{"a message of the group", true, func(r *room) *chatv1.LogEntry { return r.post(uuid.NewString()).Entry }, chatv1.SendResult_SEND_RESULT_SAVED},
		{"he is no admin", false, func(r *room) *chatv1.LogEntry { return r.post(uuid.NewString()).Entry }, chatv1.SendResult_SEND_RESULT_NOT_ALLOWED},
		{"nobody has sent it", true, func(r *room) *chatv1.LogEntry {
			return copied(uuid.NewString(), uuid.NewString(), r.id, "").Entry
		}, chatv1.SendResult_SEND_RESULT_TARGET_NOT_FOUND},
	} {
		t.Run(tt.name, func(t *testing.T) {
			withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
				target := tt.target(r)
				for range 300 { // more than a page
					w.must(r.post(uuid.NewString()))
				}
				time.Sleep(time.Hour)
				answer := w.must(actor.Send{Send: userlog.Send{Chat: userlog.Group(r.id), Admin: tt.admin, GroupVersion: 1, SendRequest: &chatv1.SendRequest{
					Sender: &chatv1.Sender{UserId: w.owner.String(), DeviceId: w.phone.String()}, MessageId: uuid.NewString(),
					Content: &chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{TargetId: target.EntryId}}},
				}}}).(*chatv1.SendResponse)
				if answer.Result != tt.want {
					t.Fatalf("result %v, want %v", answer.Result, tt.want)
				}
				if tt.want != chatv1.SendResult_SEND_RESULT_SAVED {
					return
				}
				time.Sleep(time.Second)
				w.mu.Lock()
				defer w.mu.Unlock()
				for _, task := range w.kafka {
					if d := task.GetCopy().GetMessage().GetContent().GetDelete(); d != nil {
						if d.TargetSenderId != target.GetMessage().SenderId || !d.ByAdmin {
							t.Errorf("the copies say %v", d)
						}
						return
					}
				}
				t.Error("no copies")
			})
		})
	}
}

// A phone says a number that another master gave it, and the frame with a message of a
// group was lost. The ack says nothing about the message, so it must come again.
func TestAForeignAckDoesNotEndTheWait(t *testing.T) {
	withGroups(t, func(t *testing.T, w *world, c *calls, r *room) {
		w.connect("c1")
		id := uuid.NewString()
		w.must(r.post(id))
		time.Sleep(time.Second)
		synctest.Wait()
		w.wantOnce("c1", id)
		w.must(actor.Ack{Device: w.phone, Seq: w.highest("c1") + 100, Conn: "c1"})
		time.Sleep(40 * time.Second)
		synctest.Wait()
		w.wantTimes("c1", id, 2)
		w.ackAll("c1")
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		w.wantTimes("c1", id, 2)
	})
}

// highest is the highest number that a connection got.
func (w *world) highest(conn string) (seq int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.got[conn] {
		seq = max(seq, e.Seq)
	}
	return seq
}
