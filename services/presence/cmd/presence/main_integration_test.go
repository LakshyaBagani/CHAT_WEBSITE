//go:build integration

package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// neighbours are User, Group and Connection. Every user is active.
type neighbours struct {
	userv1.UnimplementedUserServiceServer
	groupv1.UnimplementedGroupServiceServer
	connectionv1.UnimplementedConnectionServiceServer
	members []string // of every group
	sent    chan *connectionv1.SendRequest
}

func (n *neighbours) LoadUserAcl(context.Context, *userv1.LoadUserAclRequest) (*userv1.LoadUserAclResponse, error) {
	return &userv1.LoadUserAclResponse{Version: 1, State: userv1.UserState_USER_STATE_ACTIVE}, nil
}

func (n *neighbours) LoadGroupAcl(context.Context, *groupv1.LoadGroupAclRequest) (*groupv1.LoadGroupAclResponse, error) {
	resp := &groupv1.LoadGroupAclResponse{Version: 1}
	for _, id := range n.members {
		resp.Members = append(resp.Members, &groupv1.Member{UserId: id})
	}
	return resp, nil
}

func (n *neighbours) Send(_ context.Context, r *connectionv1.SendRequest) (*connectionv1.SendResponse, error) {
	n.sent <- r
	return &connectionv1.SendResponse{Reached: r.GetTargets()}, nil
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func freeAddr(t *testing.T) string {
	l := listen(t)
	defer l.Close()
	return l.Addr().String()
}

// want waits for the next event and checks who gets it.
func (n *neighbours) want(t *testing.T, device string) *connectionv1.ServerEvent {
	t.Helper()
	select {
	case r := <-n.sent:
		if len(r.GetTargets()) != 1 || r.GetTargets()[0].GetDeviceId() != device {
			t.Errorf("sent to %v, want %s", r.GetTargets(), device)
		}
		return r.GetEvent()
	case <-time.After(5 * time.Second):
		t.Fatal("nothing was sent")
		return nil
	}
}

// The whole program with real Redis and Kafka, and small neighbours. Redis has
// TLS and a password, as on AWS.
func TestService(t *testing.T) {
	const password, private = "pw-7f3k-not-for-logs", "tok-9x2-private-words"
	var redisAddr, redisCA, kafkaAddr string
	outer := t
	t.Run("containers", func(t *testing.T) { // they start at the same time and live as long as the outer test
		t.Run("redis", func(t *testing.T) { t.Parallel(); redisAddr, redisCA = testkit.RedisWithTLS(outer, password) })
		t.Run("kafka", func(t *testing.T) { t.Parallel(); kafkaAddr = testkit.Kafka(outer) })
	})
	if t.Failed() {
		return
	}
	ctx := t.Context()
	redisTLS := config.RedisTLS{On: true, CAFile: redisCA}
	tlsConfig, err := redisTLS.Config(redisAddr)
	if err != nil {
		t.Fatal(err)
	}
	raw := goredis.NewClient(&goredis.Options{Addr: redisAddr, Password: password, TLSConfig: tlsConfig})
	defer raw.Close()
	kafka, err := kgo.NewClient(kgo.SeedBrokers(kafkaAddr), kgo.DefaultProduceTopic("user.events"), kgo.ConsumeTopics("failed.presence"))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	req := kmsg.NewPtrCreateTopicsRequest()
	for _, name := range []string{"user.events", "failed.presence"} {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic, topic.NumPartitions, topic.ReplicationFactor = name, 3, 1
		req.Topics = append(req.Topics, topic)
	}
	if _, err := req.RequestWith(ctx, kafka); err != nil {
		t.Fatal(err)
	}

	a, aPhone, b, bPhone := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	n := &neighbours{members: []string{a, b}, sent: make(chan *connectionv1.SendRequest, 10)}
	listener := listen(t)
	server := grpc.NewServer()
	userv1.RegisterUserServiceServer(server, n)
	groupv1.RegisterGroupServiceServer(server, n)
	connectionv1.RegisterConnectionServiceServer(server, n)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.Serve(listener) })
	defer func() { server.Stop(); wg.Wait() }()

	// The program writes its logs to stdout.
	logs, err := os.Create(filepath.Join(t.TempDir(), "logs"))
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	stdout := os.Stdout
	os.Stdout = logs
	defer func() { os.Stdout = stdout }()

	target := "passthrough:///" + listener.Addr().String()
	s := settings{
		Common: config.Common{Env: config.Dev, Service: "presence", Instance: "presence-1", LogLevel: slog.LevelDebug,
			GRPCAddr: freeAddr(t), AdminAddr: freeAddr(t)},
		KafkaBrokers: []string{kafkaAddr}, RedisAddr: redisAddr, RedisPassword: logging.NewSecret(password), RedisTLS: redisTLS,
		UserAddr: target, GroupAddr: target, ConnectionAddr: target, TTL: 90 * time.Second, TypingMaxInFlight: 1000,
	}
	runCtx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- run(runCtx, s, stopTimes{calls: 5 * time.Second}) }()
	stop := sync.OnceValue(func() error { cancel(); return <-ended })
	defer func() { _ = stop() }()
	get := func(path string) (int, string) {
		resp, err := http.Get("http://" + s.AdminAddr + path)
		if err != nil {
			return 0, ""
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	testkit.Eventually(t, 10*time.Second, "readiness", func() bool { code, _ := get("/readyz"); return code == http.StatusOK })

	conn, err := grpc.NewClient("passthrough:///"+s.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	api := presencev1.NewPresenceServiceClient(conn)
	connID := uuid.NewString()
	set := func(open bool) {
		t.Helper()
		if _, err := api.SetAppState(ctx, &presencev1.SetAppStateRequest{UserId: a, DeviceId: aPhone, ConnId: connID, Open: open}); err != nil {
			t.Fatal(err)
		}
	}
	direct := func(id string) *commonv1.ChatRef {
		return &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: id}
	}
	group := &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_GROUP, Id: uuid.NewString()}
	watch := func(chat *commonv1.ChatRef) *presencev1.WatchResponse {
		t.Helper()
		resp, err := api.Watch(ctx, &presencev1.WatchRequest{UserId: b, DeviceId: bPhone, Chat: chat})
		if err != nil || !resp.GetAllowed() {
			t.Fatalf("watch: %v, %v", resp, err)
		}
		return resp
	}
	typing := func(chat *commonv1.ChatRef) {
		t.Helper()
		if _, err := api.Typing(ctx, &presencev1.TypingRequest{UserId: a, DeviceId: aPhone, Chat: chat, Kind: connectionv1.TypingKind_TYPING_KIND_TEXT}); err != nil {
			t.Fatal(err)
		}
	}

	// Online, typing, offline with last seen.
	watch(direct(a))
	set(true)
	if p := n.want(t, bPhone).GetPresence(); p.GetUserId() != a || !p.GetOnline() {
		t.Errorf("got %v", p)
	}
	keys := raw.DBSize(ctx).Val()
	typing(direct(b))
	if e := n.want(t, bPhone).GetTyping(); e.GetUserId() != a || e.GetChat().GetId() != a {
		t.Errorf("got %v", e)
	}
	if now := raw.DBSize(ctx).Val(); now != keys {
		t.Errorf("typing was stored: %d keys, %d before", now, keys)
	}
	before := time.Now().UnixMilli()
	set(false)
	if p := n.want(t, bPhone).GetPresence(); p.GetOnline() || p.GetLastSeenMs() < before {
		t.Errorf("got %v", p)
	}
	if p := watch(direct(a)).GetCurrent(); p.GetOnline() || p.GetLastSeenMs() < before {
		t.Errorf("current %v", p)
	}
	watch(group)
	typing(group)
	if e := n.want(t, bPhone).GetTyping(); e.GetChat().GetId() != group.GetId() {
		t.Errorf("got %v", e)
	}

	// Redis is emptied. The refresh brings everything back.
	watch(direct(a))
	set(true)
	n.want(t, bPhone)
	raw.FlushAll(ctx)
	raw.ScriptFlush(ctx)
	if _, err := api.Refresh(ctx, &presencev1.RefreshRequest{Devices: []*presencev1.DevicePresence{
		{UserId: a, DeviceId: aPhone, ConnId: connID, Open: true},
		{UserId: b, DeviceId: bPhone, ConnId: uuid.NewString(), Open: true, Watching: direct(a)},
	}}); err != nil {
		t.Fatal(err)
	}
	if p := n.want(t, bPhone).GetPresence(); !p.GetOnline() {
		t.Errorf("after the refresh: %v", p)
	}

	// A deleted account, behind a record that nobody can read.
	event, err := proto.Marshal(&userv1.UserEvent{UserId: a, Change: &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := kafka.ProduceSync(ctx, &kgo.Record{Key: []byte(a), Value: []byte(private)}, &kgo.Record{Key: []byte(a), Value: event}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, 20*time.Second, "the account to be forgotten", func() bool {
		return raw.Exists(ctx, "pres:open:"+a, "pres:seen:"+a, "pres:watch:d:"+a).Val() == 0
	})
	poll, stopPoll := context.WithTimeout(ctx, 20*time.Second)
	defer stopPoll()
	failed := kafka.PollFetches(poll).Records()
	var record commonv1.FailedRecord
	if len(failed) != 1 || proto.Unmarshal(failed[0].Value, &record) != nil || string(record.GetValue()) != private {
		t.Errorf("%d failed records", len(failed))
	}

	if _, err := api.Unwatch(ctx, &presencev1.UnwatchRequest{UserId: private, DeviceId: private}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("bad id: %v", err)
	}
	if _, body := get("/metrics"); !strings.Contains(body, `presence_updates_total{kind="typing"} 2`) || !strings.Contains(body, "presence_watchers_count") {
		t.Error("metrics are missing")
	}
	if err := stop(); err != nil {
		t.Errorf("stop: %v", err)
	}
	written, err := os.ReadFile(logs.Name())
	if err != nil || !strings.Contains(string(written), `"stopped"`) {
		t.Errorf("logs are incomplete: %v", err)
	}
	for _, secret := range []string{password, private} {
		if strings.Contains(string(written), secret) {
			t.Errorf("the logs show %q", secret)
		}
	}
}
