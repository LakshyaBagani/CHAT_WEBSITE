package shard

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

var (
	limits = userlog.Limits{MaxTasks: 1000, PushWait: time.Second}
	quiet  = slog.New(slog.NewTextHandler(io.Discard, nil))
)

// master is a user's log on the master.
type master struct {
	t    *testing.T
	hub  *Hub
	s    *userlog.State
	seen uint64
}

func newMaster(t *testing.T, hub *Hub) *master {
	owner := userlog.UserID(uuid.New())
	m := &master{t: t, hub: hub, s: userlog.NewState(owner, limits, userlog.Static{}, userlog.Loaded{}, time.Now())}
	m.save(func(b *userlog.Batch) error {
		return m.s.PlanRegister(b, uuid.NewString(), commonv1.DeviceKind_DEVICE_KIND_PHONE, "")
	})
	return m
}

func (m *master) save(plan func(*userlog.Batch) error) {
	m.t.Helper()
	b := m.s.NewBatch(time.Now())
	if err := plan(b); err != nil {
		m.t.Fatal(err)
	}
	m.s.Apply(b)
	m.seen = m.hub.Publish(m.s, b, m.seen)
}

func (m *master) message() {
	m.t.Helper()
	id, sender := uuid.NewString(), uuid.NewString()
	m.save(func(b *userlog.Batch) error {
		return m.s.PlanAppend(b, &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
			MessageId: id, SenderId: sender, SenderDeviceId: sender, Chat: userlog.Direct(sender), SavedAtMs: 1,
			Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "x"}}}}}}, nil)
	})
}

func newTestCopies(limit int64) *copies {
	return newCopies(limits, actor.NewBudget(limit, metrics.New(prometheus.NewRegistry())))
}

func drain(t *testing.T, f *Follower, into *copies) {
	t.Helper()
	for {
		select {
		case u := <-f.Updates:
			if err := into.apply(u); err != nil {
				t.Fatal(err)
			}
		default:
			return
		}
	}
}

func TestSlaveHasTheSameState(t *testing.T) {
	t.Parallel()
	hub := NewHub(quiet)
	m := newMaster(t, hub)
	m.message() // before there is a slave
	slave := newTestCopies(1 << 20)
	f := hub.Join()
	defer hub.Leave(f)
	m.message()
	m.message()
	drain(t, f, slave)
	got := slave.take(m.s.Owner())
	if got == nil || got.Rev != m.s.Rev || len(got.Entries(0, 10, 1<<20, time.Now())) != 3 || got.TaskCount() != 3 || len(got.DevicesNow()) != 1 {
		t.Fatalf("the slave has %+v, want %+v", got, m.s.Static)
	}
	if slave.take(m.s.Owner()) != nil {
		t.Error("a copy was given out twice")
	}
}

func TestSlaveDropsACopyWithAGap(t *testing.T) {
	t.Parallel()
	hub := NewHub(quiet)
	slave := newTestCopies(1 << 20)
	f := hub.Join()
	m := newMaster(t, hub)
	drain(t, f, slave)
	m.message()
	<-f.Updates // lost
	m.message()
	drain(t, f, slave)
	if slave.take(m.s.Owner()) != nil {
		t.Error("the slave would serve an incomplete log")
	}
	// A slave that joins again gets everything with the next change.
	hub.Leave(f)
	f = hub.Join()
	m.message()
	drain(t, f, slave)
	if got := slave.take(m.s.Owner()); got == nil || got.Rev != m.s.Rev {
		t.Errorf("copy %v", got)
	}
}

func TestSlowSlaveIsDisconnected(t *testing.T) {
	t.Parallel()
	hub := NewHub(quiet)
	f := hub.Join()
	m := newMaster(t, hub)
	for range followerQueue + 1 {
		m.save(func(b *userlog.Batch) error { b.Static.DeliveredSeq++; return nil })
	}
	select {
	case <-f.Gone:
	default:
		t.Error("the slave is still connected")
	}
	hub.Leave(f) // after it was removed: does nothing
	hub.Close()
}

func TestCopiesStayInTheirBudget(t *testing.T) {
	t.Parallel()
	hub := NewHub(quiet)
	f := hub.Join()
	slave := newTestCopies(20_000)
	var last *master
	for range 50 {
		last = newMaster(t, hub)
	}
	drain(t, f, slave)
	if n := slave.len(); n == 0 || n >= 50 {
		t.Errorf("%d copies", n)
	}
	if slave.take(last.s.Owner()) == nil {
		t.Error("the newest copy is gone")
	}
}
