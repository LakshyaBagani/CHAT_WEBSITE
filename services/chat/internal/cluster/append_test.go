package cluster

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// stuckLogs is a database in which some users take ten seconds.
type stuckLogs struct {
	*storetest.Memory
	stuck []string
}

func (l stuckLogs) Claim(ctx context.Context, u userlog.UserID, epoch int64, o actor.ClaimOptions) (userlog.Claimed, error) {
	if slices.Contains(l.stuck, u.String()) {
		time.Sleep(10 * time.Second)
	}
	return l.Memory.Claim(ctx, u, epoch, o)
}

// alone is everything around the logs of users without devices.
type alone struct{}

func (alone) Push(context.Context, actor.Route, userlog.DeviceID, []*chatv1.LogEntry) (actor.PushOutcome, error) {
	return actor.PushNoRoute, nil
}
func (alone) Close(context.Context, actor.Route, userlog.DeviceID, bool) error  { return nil }
func (alone) Devices(context.Context, userlog.UserID) ([]userlog.Listed, error) { return nil, nil }
func (alone) Routes(context.Context, userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	return nil, nil
}
func (alone) Publish(*userlog.State, *userlog.Batch, uint64) uint64 { return 0 }

// One log that takes long must not hide that the others have the entry. If none has
// it in time, the breaker of the caller must hear of it.
func TestAnAnswerInTime(t *testing.T) {
	t.Parallel()
	const (
		done  = chatv1.AppendResult_APPEND_RESULT_DONE
		retry = chatv1.AppendResult_APPEND_RESULT_RETRY
	)
	for name, tt := range map[string]struct {
		stuck []int
		want  []chatv1.AppendResult
		code  codes.Code
		took  time.Duration
	}{
		"nobody is stuck":    {want: []chatv1.AppendResult{done, done, done}},
		"one is stuck":       {stuck: []int{1}, want: []chatv1.AppendResult{done, retry, done}, took: forwardFor - answerFor},
		"everybody is stuck": {stuck: []int{0, 1, 2}, code: codes.DeadlineExceeded, took: forwardFor - answerFor},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := stuckLogs{Memory: storetest.NewMemory(time.Now)}
				var items []*chatv1.AppendItem
				id := uuid.NewString()
				for i := range 3 {
					user := uuid.NewString()
					if slices.Contains(tt.stuck, i) {
						store.stuck = append(store.stuck, user)
					}
					items = append(items, &chatv1.AppendItem{UserId: user, Entry: &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
						MessageId: id, Chat: userlog.Group(uuid.Nil.String()), SenderId: id, SenderDeviceId: id, SavedAtMs: time.Now().UnixMilli(),
					}}}})
				}
				m := metrics.New(prometheus.NewRegistry())
				registry := actor.NewRegistry(actor.Config{Inbox: 16, Idle: time.Minute, FlushDelay: 200 * time.Millisecond, Limits: userlog.Limits{MaxTasks: 100}},
					actor.Deps{Log: store, Plain: store, Hints: store, Devices: alone{}, Routes: alone{}, Users: alone{}, Slaves: alone{}, Metrics: m, Logger: slog.New(slog.DiscardHandler)},
					actor.Mastership{
						Current: func() (int64, bool) { return 1, true }, Warm: func(userlog.UserID) *userlog.State { return nil },
						Confirm: func(context.Context, int64) error { return nil }, Owns: func(userlog.UserID, int64) bool { return true },
					}, actor.NewBudget(1<<20, m))
				defer registry.Close()
				r := NewRouter("here", []Shard{part{id: "s0", actors: registry}}, table{&shardroute.Table{}}, nil, func(context.Context) map[string]string { return nil })
				defer r.Close()

				ctx, cancel := context.WithTimeout(t.Context(), forwardFor)
				defer cancel()
				start := time.Now()
				got, err := r.AppendFor(ctx, items)
				if status.Code(err) != tt.code || !slices.Equal(got, tt.want) || time.Since(start) != tt.took {
					t.Errorf("got %v, %v after %v; want %v, %v after %v", got, err, time.Since(start), tt.want, tt.code, tt.took)
				}
			})
		})
	}
}
