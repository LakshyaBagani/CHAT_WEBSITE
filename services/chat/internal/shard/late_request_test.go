package shard

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cluster"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// outside is what both masters share: Redis, Kafka, User and the user's phone.
type outside struct {
	mu    sync.Mutex
	route map[userlog.DeviceID]actor.Route
	got   []string
}

func (o *outside) Push(_ context.Context, _ actor.Route, _ userlog.DeviceID, entries []*chatv1.LogEntry) (actor.PushOutcome, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, e := range entries {
		o.got = append(o.got, e.EntryId)
	}
	return actor.PushQueued, nil
}

func (o *outside) Close(context.Context, actor.Route, userlog.DeviceID, bool) error { return nil }

func (o *outside) Routes(context.Context, userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return maps.Clone(o.route), nil
}

func (o *outside) connect(d userlog.DeviceID, to actor.Route) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.route[d] = to
}

func (o *outside) Send(_ context.Context, _ userlog.UserID, tasks []userlog.Task) (taken map[string]actor.Place, err error) {
	taken = map[string]actor.Place{}
	for _, t := range tasks {
		taken[t.Key] = actor.Place{}
	}
	return taken, nil
}

func (o *outside) Give(context.Context, userlog.UserID, userlog.Task) ([]string, error) {
	return nil, nil
}

func (o *outside) Passed(actor.Place) (passed, known bool) { return true, true }

func (o *outside) Devices(context.Context, userlog.UserID) ([]userlog.Listed, error) {
	return nil, errors.New("user is down")
}

func (o *outside) Publish(*userlog.State, *userlog.Batch, uint64) uint64 { return 0 }

func (o *outside) received(id string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Contains(o.got, id)
}

// server is one that is the master of one shard. Its Actors does the same as that
// of a Shard, whose term needs a ZooKeeper.
type server struct {
	id     shardroute.ShardID
	term   *fakeTerm
	actors *actor.Registry
	router *cluster.Router
}

func (s *server) ID() shardroute.ShardID { return s.id }

func (s *server) Actors(u userlog.UserID) (*actor.Registry, bool) {
	return s.actors, shardOf(s.term.grant.Ring, u) == s.id
}

func (s *server) Table() *shardroute.Table { return &shardroute.Table{} }

func newServer(id shardroute.ShardID, epoch int64, ring *shardroute.Ring, l userlog.Limits, store *storetest.Memory, o *outside) *server {
	s := &server{id: id, term: &fakeTerm{shardroute.Grant{Epoch: epoch, Ring: ring}, true}}
	m := metrics.New(prometheus.NewRegistry())
	s.actors = actor.NewRegistry(
		actor.Config{Inbox: 256, Idle: 5 * time.Minute, FlushDelay: 200 * time.Millisecond, Limits: l},
		actor.Deps{Log: store, Plain: store, Hints: store, Devices: o, Routes: o, Tasks: o, Users: o, Slaves: o, Metrics: m, Logger: quiet},
		mastership(id, s.term, func(userlog.UserID) *userlog.State { return nil }), actor.NewBudget(64<<20, m))
	s.router = cluster.NewRouter(string(id), []cluster.Shard{s}, s, nil, func(context.Context) map[string]string { return nil })
	return s
}

func (s *server) do(ctx context.Context, u userlog.UserID, prepare cluster.Prepare) error {
	_, _, err := s.router.Do(ctx, u, prepare, func(context.Context, grpc.ClientConnInterface) error { return errors.New("passed on") })
	return err
}

func tickFor(id string) actor.Append {
	return actor.Append{Entry: &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{
		Receipts: []*chatv1.Receipt{{FromUserId: uuid.NewString()}}}}}}
}

func messageFrom(from, id string) actor.Send {
	return actor.Send{Send: userlog.Send{Chat: userlog.Direct(from), SendRequest: &chatv1.SendRequest{
		Sender: &chatv1.Sender{UserId: from, DeviceId: from}, MessageId: id,
		Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "x"}}}}}}
}

// A message has passed the router of the old master, and its checks take some time.
// Meanwhile the ring gives the user to another shard, whose master begins, and the
// old one drops the user and goes on with a higher number. Then the message starts
// an actor for the user again. It must not claim him with that number: the right
// master could not save anything any more.
func TestLateRequestAfterAChangeOfTheRing(t *testing.T) {
	t.Parallel()
	for name, online := range map[string]bool{"the phone comes later": false, "the phone is there": true} {
		t.Run(name, func(t *testing.T) {
			eachSetting(t, func(t *testing.T, l userlog.Limits, covered bool) { lateRequest(t, l, covered, online) })
		})
	}
}

// eachSetting runs a test in a bubble with its own time. covered is false if
// nobody checks the shard: then the test shows that the fault is there.
func eachSetting(t *testing.T, test func(t *testing.T, l userlog.Limits, covered bool)) {
	all := userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true}
	journal := userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}
	for _, tt := range []struct {
		name    string
		split   userlog.Split
		fixes   userlog.Fixes
		covered bool
	}{
		{"off", userlog.Split{}, userlog.Fixes{}, false},
		{"finished tasks and progress", userlog.Split{Read: true, Tasks: true, Progress: true}, userlog.Fixes{}, false},
		{"ticks", userlog.Split{Read: true, Receipts: true}, userlog.Fixes{}, true},
		{"all plain writes", all, userlog.Fixes{}, true},
		{"skips are confirmed", userlog.Split{}, userlog.Fixes{ConfirmSkips: true}, true},
		{"all of it", all, userlog.Fixes{ConfirmSkips: true}, true},
		{"journal", journal, userlog.Fixes{BlockedTicks: true}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := limits
				l.Split, l.Fixes = tt.split, tt.fixes
				test(t, l, tt.covered)
			})
		})
	}
}

func lateRequest(t *testing.T, l userlog.Limits, covered, online bool) {
	ctx := t.Context()
	one, two := newRing(t, 1, "s0"), newRing(t, 2, "s0", "s1")
	u, phone := userOf(two, "s1"), userlog.DeviceID(uuid.New())
	store, o := storetest.NewMemory(time.Now), &outside{route: map[userlog.DeviceID]actor.Route{}}
	refused := func(what string, err error, want bool) {
		t.Helper()
		if (status.Code(err) == codes.Unavailable) != want || !want && err != nil {
			t.Errorf("%s: %v, refused is right: %v", what, err, want)
		}
	}

	old := newServer("s0", 10, one, l, store, o)
	defer func() { old.actors.Close() }()
	refused("the phone", old.do(ctx, u, cluster.Just(actor.RegisterDevice{Device: phone, Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE})), false)
	from, id := uuid.NewString(), uuid.NewString()
	checked, answer := make(chan struct{}), make(chan error, 1)
	go func() {
		answer <- old.do(ctx, u, func(context.Context) (actor.Op, error) { <-checked; return messageFrom(from, id), nil })
	}()
	synctest.Wait()

	next := newServer("s1", 11, two, l, store, o)
	defer func() { next.actors.Close() }()
	comes := func() error {
		to := actor.Route{Server: "s", Conn: "c"}
		o.connect(phone, to)
		return next.do(ctx, u, cluster.Just(actor.Attach{Device: phone, Route: to}))
	}
	if online {
		refused("the phone comes", comes(), false)
	}
	refused("a message for the new master", next.do(ctx, u, cluster.Just(messageFrom(uuid.NewString(), uuid.NewString()))), false)
	synctest.Wait()
	old.term.grant = shardroute.Grant{Epoch: 12, Ring: two}
	old.actors.Drop(func(userlog.UserID) bool { return true })

	close(checked)
	refused("the late message at the old master", <-answer, covered)
	synctest.Wait()
	if goes := old.actors.Has(u); goes == covered {
		t.Errorf("the old master has an actor for the user: %v", goes)
	}

	time.Sleep(10 * time.Second)
	if !online {
		if err := comes(); covered { // it saves nothing, so the new master may not notice
			refused("the phone comes", err, false)
		}
	}
	// Without the check this does not end before s1 gets a higher number.
	for range 3 {
		tick, message := uuid.NewString(), uuid.NewString()
		refused("ticks", next.do(ctx, u, cluster.Just(tickFor(tick))), !covered)
		refused("a message", next.do(ctx, u, cluster.Just(messageFrom(uuid.NewString(), message))), !covered)
		synctest.Wait()
		if covered && (!o.received(tick) || !o.received(message)) {
			t.Error("the phone does not get what the new master has saved")
		}
		time.Sleep(time.Hour)
	}
	if covered { // the sender's app repeats it, and now it finds the right master
		refused("the late message again", next.do(ctx, u, cluster.Just(messageFrom(from, id))), false)
		synctest.Wait()
		if !o.received(id) {
			t.Error("the phone does not get the late message")
		}
	}
}

// The sweep of the old master looks for users in the slots that the shard had when
// it began. So it can wake a user who has moved meanwhile.
func TestSweepDuringAChangeOfTheRing(t *testing.T) {
	t.Parallel()
	eachSetting(t, func(t *testing.T, l userlog.Limits, covered bool) {
		ctx := t.Context()
		one, two := newRing(t, 1, "s0"), newRing(t, 2, "s0", "s1")
		u := userOf(two, "s1")
		store, o := storetest.NewMemory(time.Now), &outside{route: map[userlog.DeviceID]actor.Route{}}
		old := newServer("s0", 10, one, l, store, o)
		defer func() { old.actors.Close() }()
		next := newServer("s1", 11, two, l, store, o)
		defer func() { next.actors.Close() }()
		message := func() error {
			return next.do(ctx, u, cluster.Just(messageFrom(uuid.NewString(), uuid.NewString())))
		}
		if err := message(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		old.term.grant = shardroute.Grant{Epoch: 12, Ring: two}
		old.actors.Tell(u, actor.Wake{})
		synctest.Wait()
		old.actors.Drop(func(userlog.UserID) bool { return true }) // the sweep is over

		for range 3 {
			if err := message(); (err == nil) != covered {
				t.Errorf("the new master answers %v", err)
			}
			time.Sleep(time.Hour)
		}
	})
}
