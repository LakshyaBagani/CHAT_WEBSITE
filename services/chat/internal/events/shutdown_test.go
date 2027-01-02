package events_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// silentKafka takes the first records, and answers nothing for all others, whatever
// happens to their ctx. So did a client whose brokers were gone.
type silentKafka struct {
	mu     sync.Mutex
	takes  int
	topics []string
}

func (k *silentKafka) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.topics = append(k.topics, r.Topic)
	if k.takes--; k.takes >= 0 {
		go promise(r, nil)
	}
}

func (k *silentKafka) asked(topic string) (n int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, t := range k.topics {
		if t == topic {
			n++
		}
	}
	return n
}

func noTelemetry(t *testing.T) *telemetry.Telemetry {
	t.Helper()
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "test"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return tel
}

func TestSendEndsWithItsContext(t *testing.T) {
	t.Parallel()
	tel := noTelemetry(t)
	synctest.Test(t, func(t *testing.T) {
		link := func(key string) userlog.Task {
			return userlog.Task{Key: key, TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_MediaLink{MediaLink: &chatv1.MediaLinkChanged{MessageId: key}}}}
		}
		ctx, stop := context.WithTimeout(t.Context(), time.Minute)
		defer stop()
		start := time.Now()
		taken, err := events.NewTasks(&silentKafka{takes: 1}, tel).Send(ctx, userlog.UserID(uuid.New()), []userlog.Task{link("1"), link("2"), link("3")})
		if took := time.Since(start); took != time.Minute || err == nil {
			t.Errorf("it took %v: %v", took, err)
		}
		if _, first := taken["1"]; len(taken) != 1 || !first {
			t.Errorf("taken are %v, want only the one that Kafka has", taken)
		}
	})
}

type nobody struct{}

func (nobody) Push(context.Context, actor.Route, userlog.DeviceID, []*chatv1.LogEntry) (actor.PushOutcome, error) {
	return actor.PushNoRoute, nil
}
func (nobody) Close(context.Context, actor.Route, userlog.DeviceID, bool) error { return nil }
func (nobody) Routes(context.Context, userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	return nil, nil
}
func (nobody) Devices(context.Context, userlog.UserID) ([]userlog.Listed, error) {
	return nil, errors.New("user is down")
}
func (nobody) Publish(*userlog.State, *userlog.Batch, uint64) uint64 { return 0 }

// A server stops while Kafka is silent. It must end, and the push, of which nobody
// knows whether Kafka has it, must stay in the log, so that the next master sends it.
func TestAServerStopsWhileKafkaIsSilent(t *testing.T) {
	t.Parallel()
	tel := noTelemetry(t)
	synctest.Test(t, func(t *testing.T) {
		store, u := storetest.NewMemory(time.Now), userlog.UserID(uuid.New())
		master := func(epoch int64, k *silentKafka) *actor.Registry {
			m := metrics.New(prometheus.NewRegistry())
			return actor.NewRegistry(actor.Config{Inbox: 256, Idle: 5 * time.Minute, FlushDelay: 200 * time.Millisecond, Limits: userlog.Limits{
				MaxTasks: 1000, PushWait: 5 * time.Second, Split: userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}}},
				actor.Deps{Log: store, Plain: store, Hints: store, Devices: nobody{}, Routes: nobody{}, Tasks: events.NewTasks(k, tel), Users: nobody{},
					Slaves: nobody{}, Metrics: m, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))},
				actor.Mastership{Current: func() (int64, bool) { return epoch, true }, Warm: func(userlog.UserID) *userlog.State { return nil },
					Confirm: func(context.Context, int64) error { return nil }, Owns: func(userlog.UserID, int64) bool { return true }},
				actor.NewBudget(64<<20, m))
		}
		do := func(r *actor.Registry, op actor.Op) {
			t.Helper()
			if _, err := r.Do(t.Context(), u, op); err != nil {
				t.Fatal(err)
			}
		}
		const push = "notify.push"

		silent := &silentKafka{}
		first := master(1, silent)
		do(first, actor.RegisterDevice{Device: userlog.DeviceID(uuid.New()), Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})
		from := uuid.NewString()
		do(first, actor.Append{Entry: &chatv1.LogEntry{EntryId: uuid.NewString(), Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
			MessageId: uuid.NewString(), SenderId: from, SenderDeviceId: from, Chat: userlog.Direct(from), SavedAtMs: time.Now().UnixMilli(),
			Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: strings.Repeat("x", 9)}}}}}}})
		time.Sleep(10 * time.Second)
		if n := silent.asked(push); n != 1 {
			t.Fatalf("Kafka was asked %d times for the push, want 1", n)
		}
		start := time.Now()
		first.Close() // without the fix it waits for ever
		if took := time.Since(start); took > 10*time.Second {
			t.Errorf("the stop took %v", took)
		}

		for epoch, want := range []int{1, 0} { // the second one finds that Kafka has it
			works := &silentKafka{takes: 100}
			next := master(int64(epoch+2), works)
			next.Tell(u, actor.Wake{})
			time.Sleep(time.Minute)
			if n := works.asked(push); n != want {
				t.Errorf("master %d sent the push %d times, want %d", epoch+2, n, want)
			}
			next.Close()
		}
	})
}
