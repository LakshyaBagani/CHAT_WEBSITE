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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// stuckLogs is a database in which some users take ten seconds, and the others as long
// as usual says.
type stuckLogs struct {
	*storetest.Memory
	stuck []string
	usual time.Duration
}

func (l stuckLogs) Claim(ctx context.Context, u userlog.UserID, epoch int64, o actor.ClaimOptions) (userlog.Claimed, error) {
	if slices.Contains(l.stuck, u.String()) {
		time.Sleep(10 * time.Second)
	}
	time.Sleep(l.usual)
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
func (alone) Send(_ context.Context, _ userlog.UserID, tasks []userlog.Task) (map[string]actor.Place, error) {
	taken := map[string]actor.Place{}
	for _, t := range tasks {
		taken[t.Key] = actor.Place{}
	}
	return taken, nil
}
func (alone) Give(context.Context, userlog.UserID, userlog.Task) ([]string, error) { return nil, nil }
func (alone) Passed(actor.Place) (passed, known bool)                              { return false, false }
func (alone) Publish(*userlog.State, *userlog.Batch, uint64) uint64                { return 0 }

// logsIn are the actors of a master.
func logsIn(store stuckLogs, m *metrics.Metrics) *actor.Registry {
	return actor.NewRegistry(actor.Config{Inbox: 16, Idle: time.Minute, FlushDelay: 200 * time.Millisecond, Limits: userlog.Limits{MaxTasks: 100}},
		actor.Deps{Log: store, Plain: store, Hints: store, Devices: alone{}, Routes: alone{}, Users: alone{}, Tasks: alone{}, Slaves: alone{}, Metrics: m, Logger: slog.New(slog.DiscardHandler)},
		actor.Mastership{
			Current: func() (int64, bool) { return 1, true }, Warm: func(userlog.UserID) *userlog.State { return nil },
			Confirm: func(context.Context, int64) error { return nil }, Owns: func(userlog.UserID, int64) bool { return true },
		}, actor.NewBudget(1<<20, m))
}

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
				registry := logsIn(store, m)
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

// way is the network between the Chat servers, which are all behind it.
type way struct {
	to   map[string]*Router
	lose int // so many answers get lost
}

func (w *way) Try(ctx context.Context, addr string, within time.Duration, call func(context.Context, grpc.ClientConnInterface) error) error {
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	return call(ctx, appendTo{w, w.to[addr]})
}

type appendTo struct {
	way *way
	r   *Router
}

func (a appendTo) Invoke(ctx context.Context, _ string, request, reply any, _ ...grpc.CallOption) error {
	results, err := a.r.AppendFor(ctx, request.(*chatv1.AppendRequest).Items)
	if a.way.lose > 0 {
		a.way.lose--
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	reply.(*chatv1.AppendResponse).Results = results
	return err
}

func (appendTo) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, status.Error(codes.Unimplemented, "no streams")
}

// Call and Notification give one try 500 ms, and ask any Chat server. If that one is not
// the master it passes the entry on, and the master must still have time to save it. An
// entry whose answer got lost is not saved again by the next try.
func TestAnAppendThatIsPassedOn(t *testing.T) {
	t.Parallel()
	for name, lose := range map[string]int{"every answer arrives": 0, "the first answer is lost": 1} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const id = shardroute.ShardID("s0")
				ring, err := shardroute.NewRing(1, shardroute.DefaultVNodes, []shardroute.ShardID{id})
				if err != nil {
					t.Fatal(err)
				}
				masters := table{shardroute.NewTable(ring, map[shardroute.ShardID]shardroute.Master{id: {Shard: id, Addr: "there", Epoch: 1}})}
				store := stuckLogs{Memory: storetest.NewMemory(time.Now), usual: 100 * time.Millisecond}
				registry := logsIn(store, metrics.New(prometheus.NewRegistry()))
				defer registry.Close()
				network := &way{to: map[string]*Router{}, lose: lose}
				noTrace := func(context.Context) map[string]string { return nil }
				first := NewRouter("here", []Shard{part{id: id}}, masters, network, noTrace)
				defer first.Close()
				master := NewRouter("there", []Shard{part{id: id, actors: registry}}, masters, network, noTrace)
				defer master.Close()
				network.to["there"] = master

				user := userlog.UserID(uuid.New())
				items := []*chatv1.AppendItem{{UserId: user.String(), Entry: &chatv1.LogEntry{EntryId: uuid.NewString(), Body: &chatv1.LogEntry_MissedCall{
					MissedCall: &chatv1.MissedCall{CallId: uuid.NewString(), Chat: userlog.Direct(uuid.NewString()), CallerId: uuid.NewString()},
				}}}}
				for try := range lose + 2 { // also once more after it has worked
					ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
					got, err := first.AppendFor(ctx, items)
					if lost := try < lose; lost == (err == nil) || !lost && !slices.Equal(got, []chatv1.AppendResult{chatv1.AppendResult_APPEND_RESULT_DONE}) {
						t.Errorf("try %d: %v, %v", try+1, got, err)
					}
					if ctx.Err() != nil {
						t.Errorf("try %d: the answer came too late", try+1)
					}
					cancel()
				}
				if n := len(store.InLog(user)); n != 1 {
					t.Errorf("%d entries in the log, want 1", n)
				}
			})
		})
	}
}
