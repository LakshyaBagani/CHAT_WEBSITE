package events

import (
	"testing"
	"testing/synctest"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// Whatever a relay does not take goes to Kafka, as if there was no relay.
func TestAFullRelayTakesNothing(t *testing.T) {
	tasks := map[string]userlog.Task{
		"copy":  {Key: "a", TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Copy{Copy: &chatv1.CopyTask{}}}},
		"ticks": {Key: "b", TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{Receipts: &chatv1.ReceiptBatch{}}}},
	}
	for name, task := range tasks {
		for state, r := range map[string]*Relay{"full": {under: maxRelayed}, "closed": {closed: true}} {
			if _, ok := r.take(userlog.UserID{}, task); ok || len(r.waiting)+len(r.batch) > 0 {
				t.Errorf("a relay that is %s has taken a %s", state, name)
			}
		}
	}
}

// A server that stops finishes the try that runs and starts no other one. The rest stay
// tasks in the log of their user, where the next master finds them.
func TestAClosingRelayStartsNoTry(t *testing.T) {
	telemetry := tel()
	synctest.Test(t, func(t *testing.T) {
		owner := uuid.New()
		l := slowLogs{newLogs()}
		d, reports := reporting(l, listOf(owner.String(), uuid.NewString()))
		r := NewRelay(d, telemetry)
		for _, key := range []string{"1", "2", "3"} {
			if _, ok := r.take(userlog.UserID(owner), copyTask(key, groupCopy(owner.String()))); !ok {
				t.Fatal("refused")
			}
		}
		synctest.Wait() // the first call is under way and needs a second
		r.Close()
		if done := reports.take(); len(done) != 1 || len(done[0].LeftUserIds) > 0 {
			t.Errorf("reports %v, want one, of the copy that was under way", done)
		}
		if l.calls != 1 || r.under != 0 || len(r.waiting) != 0 {
			t.Errorf("%d calls, %d tasks counted, %d users wait; want 1, 0 and 0", l.calls, r.under, len(r.waiting))
		}
	})
}

// Ticks of several members become one entry with all of them, and its id depends on
// what is in it, not on the order of coming.
func TestMergeTicks(t *testing.T) {
	entry := func(id, from string, kind chatv1.ReceiptKind) *chatv1.LogEntry {
		return &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{Receipts: []*chatv1.Receipt{{
			FromUserId: from, Kind: kind, Chat: &commonv1.ChatRef{Id: "g", Kind: commonv1.ChatKind_CHAT_KIND_GROUP},
			UpTo: &commonv1.Position{SavedAtMs: 7, MessageId: "m"},
		}}}}}
	}
	const delivered, read = chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED, chatv1.ReceiptKind_RECEIPT_KIND_READ
	a, b, c := entry("1", "ann", delivered), entry("2", "bob", delivered), entry("3", "ann", read)
	got, again := MergeTicks([]*chatv1.LogEntry{a, b, c}), MergeTicks([]*chatv1.LogEntry{c, a, b})
	if n := len(got.GetReceipts().GetReceipts()); n != 3 {
		t.Errorf("%d ticks, want all 3", n)
	}
	if got.EntryId != again.EntryId || got.EntryId == a.EntryId {
		t.Errorf("ids %s and %s, want one new id for the same ticks", got.EntryId, again.EntryId)
	}
	if one := MergeTicks([]*chatv1.LogEntry{a}); !proto.Equal(one, a) {
		t.Errorf("one entry became %v", one)
	}
}
