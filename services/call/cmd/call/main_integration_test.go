//go:build integration

package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	goredis "github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

const (
	livekitImage  = "livekit/livekit-server:v1.14.1" // as in deploy/compose.yaml
	livekitKey    = "chatapp"
	livekitSecret = "livekit-7f3k-not-for-logs-0123456789"
)

// neighbours are User, Group and Connection. Every user is active and has no
// phone that is connected.
type neighbours struct {
	userv1.UnimplementedUserServiceServer
	groupv1.UnimplementedGroupServiceServer
	connectionv1.UnimplementedConnectionServiceServer

	mu      sync.Mutex
	version int64
	members []string // of every group
	sent    []*connectionv1.SendRequest
}

func (n *neighbours) LoadUserAcl(context.Context, *userv1.LoadUserAclRequest) (*userv1.LoadUserAclResponse, error) {
	return &userv1.LoadUserAclResponse{Version: 1, State: userv1.UserState_USER_STATE_ACTIVE}, nil
}

func (n *neighbours) LoadGroupAcl(context.Context, *groupv1.LoadGroupAclRequest) (*groupv1.LoadGroupAclResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	resp := &groupv1.LoadGroupAclResponse{Version: n.version}
	for _, id := range n.members {
		resp.Members = append(resp.Members, &groupv1.Member{UserId: id})
	}
	return resp, nil
}

func (n *neighbours) setMembers(ids ...string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.version++
	n.members = ids
}

func (n *neighbours) Send(_ context.Context, r *connectionv1.SendRequest) (*connectionv1.SendResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sent = append(n.sent, r)
	return &connectionv1.SendResponse{}, nil
}

// has reports whether an event like this was sent to the user.
func (n *neighbours) has(user string, like func(*connectionv1.ServerEvent) bool) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.ContainsFunc(n.sent, func(r *connectionv1.SendRequest) bool {
		return like(r.GetEvent()) && slices.ContainsFunc(r.GetTargets(), func(t *connectionv1.Target) bool { return t.GetUserId() == user })
	})
}

// chat fails at first, and counts the entries by their id.
type chat struct {
	chatv1.UnimplementedChatServiceServer
	mu      sync.Mutex
	tries   int
	entries map[string]string // the user of each
}

func (c *chat) Append(_ context.Context, r *chatv1.AppendRequest) (*chatv1.AppendResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tries++
	resp := &chatv1.AppendResponse{}
	for _, item := range r.GetItems() {
		c.entries[item.GetEntry().GetEntryId()] = item.GetUserId()
		result := chatv1.AppendResult_APPEND_RESULT_DONE
		if c.tries == 1 {
			result = chatv1.AppendResult_APPEND_RESULT_RETRY // it was written, but nobody knows
		}
		resp.Results = append(resp.Results, result)
	}
	return resp, nil
}

func (c *chat) state() (tries int, users []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, u := range c.entries {
		users = append(users, u)
	}
	return c.tries, users
}

func freeAddr(t *testing.T, host string) string {
	t.Helper()
	l, err := net.Listen("tcp", host+":0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func port(addr string) string { _, p, _ := net.SplitHostPort(addr); return p }

// startLiveKit runs the real media server, which sends its messages to
// webhookPort on this machine. Media goes through one port that is the same
// inside and outside, because clients are told its number.
func startLiveKit(t *testing.T, webhookPort string) (addr string) {
	t.Helper()
	udp := port(freeAddr(t, "127.0.0.1")) // free for UDP too, or the start fails
	settings := fmt.Sprintf(`
port: 7880
rtc: { tcp_port: 7881, udp_port: %s, use_external_ip: false }
room: { auto_create: false, max_participants: 32, empty_timeout: 60, departure_timeout: 2 }
webhook: { api_key: %s, urls: ["http://host.docker.internal:%s/internal/livekit/webhook"] }
`, udp, livekitKey, webhookPort)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	c, err := testcontainers.Run(ctx, livekitImage,
		testcontainers.WithExposedPorts("7880/tcp", udp+"/udp"),
		testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
			host.PortBindings = network.PortMap{
				network.MustParsePort("7880/tcp"):   {{HostIP: netip.MustParseAddr("127.0.0.1")}},
				network.MustParsePort(udp + "/udp"): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: udp}},
			}
			host.ExtraHosts = []string{"host.docker.internal:host-gateway"}
		}),
		testcontainers.WithEnv(map[string]string{"LIVEKIT_CONFIG": settings, "LIVEKIT_KEYS": livekitKey + ": " + livekitSecret}),
		testcontainers.WithCmd("--node-ip", "127.0.0.1"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/").WithPort("7880/tcp")),
	)
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("start LiveKit: %v", err)
	}
	addr, err = c.PortEndpoint(ctx, "7880/tcp", "")
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

// The whole program with real Redis, Kafka and LiveKit, and small neighbours.
func TestService(t *testing.T) {
	const password, turnSecret, private = "pw-7f3k-not-for-logs", "turn-2c8-not-for-logs", "sdp-9x2-private-words"
	webAddr := freeAddr(t, "0.0.0.0")
	var redisAddr, kafkaAddr, livekitAddr string
	outer := t
	t.Run("containers", func(t *testing.T) { // they start at the same time and live as long as the outer test
		t.Run("redis", func(t *testing.T) { t.Parallel(); redisAddr = testkit.Redis(outer) })
		t.Run("kafka", func(t *testing.T) { t.Parallel(); kafkaAddr = testkit.Kafka(outer) })
		t.Run("livekit", func(t *testing.T) { t.Parallel(); livekitAddr = startLiveKit(outer, port(webAddr)) })
	})
	if t.Failed() {
		return
	}
	ctx := t.Context()
	open := goredis.NewClient(&goredis.Options{Addr: redisAddr})
	if err := open.ConfigSet(ctx, "requirepass", password).Err(); err != nil {
		t.Fatal(err)
	}
	_ = open.Close()
	raw := goredis.NewClient(&goredis.Options{Addr: redisAddr, Password: password})
	defer raw.Close()
	kafka, err := kgo.NewClient(kgo.SeedBrokers(kafkaAddr), kgo.DefaultProduceTopic("group.events"), kgo.ConsumeTopics("failed.call", "notify.calls"))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	req := kmsg.NewPtrCreateTopicsRequest()
	for _, name := range []string{"group.events", "failed.call", "notify.calls"} {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic, topic.NumPartitions, topic.ReplicationFactor = name, 3, 1
		req.Topics = append(req.Topics, topic)
	}
	if _, err := req.RequestWith(ctx, kafka); err != nil {
		t.Fatal(err)
	}

	n, c := &neighbours{}, &chat{entries: map[string]string{}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	others, otherListener := grpc.NewServer(), net.Listener(nil)
	if otherListener, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	userv1.RegisterUserServiceServer(server, n)
	groupv1.RegisterGroupServiceServer(server, n)
	connectionv1.RegisterConnectionServiceServer(server, n)
	chatv1.RegisterChatServiceServer(others, c)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.Serve(listener) })
	wg.Go(func() { _ = others.Serve(otherListener) })
	defer func() { server.Stop(); others.Stop(); wg.Wait() }()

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
		Common: config.Common{Env: config.Dev, Service: "call", Instance: "call-1", LogLevel: slog.LevelDebug,
			GRPCAddr: freeAddr(t, "127.0.0.1"), HTTPAddr: webAddr, AdminAddr: freeAddr(t, "127.0.0.1")},
		KafkaBrokers: []string{kafkaAddr}, RedisAddr: redisAddr, RedisPassword: logging.NewSecret(password),
		UserAddr: target, GroupAddr: target, ConnectionAddr: target, ChatAddr: "passthrough:///" + otherListener.Addr().String(),
		RingFor: 3 * time.Second, MaxCallPeople: 32, MaxRingMembers: 32,
		TurnURLs: []string{"turn:relay"}, TurnSecret: logging.NewSecret(turnSecret),
		LiveKitURL: "http://" + livekitAddr, LiveKitPublicURL: "ws://" + livekitAddr, LiveKitKey: livekitKey, LiveKitSecret: logging.NewSecret(livekitSecret),
	}
	runCtx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- run(runCtx, s, stopTimes{requests: 5 * time.Second}) }()
	stop := sync.OnceValue(func() error { cancel(); return <-ended })
	defer func() { _ = stop() }()
	get := func(addr, path string, headers ...string) (int, string) {
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port(addr)+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < len(headers); i += 2 {
			r.Header.Set(headers[i], headers[i+1])
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			return 0, ""
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	testkit.Eventually(t, 10*time.Second, "readiness", func() bool { code, _ := get(s.AdminAddr, "/readyz"); return code == http.StatusOK })
	conn, err := grpc.NewClient("passthrough:///"+s.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	api := callv1.NewCallServiceClient(conn)

	a, b, d := newDevice(), newDevice(), newDevice()
	start := func(kind commonv1.ChatKind, id string) string {
		t.Helper()
		resp, err := api.Start(ctx, &callv1.StartRequest{Caller: a, CallId: uuid.Must(uuid.NewV7()).String(), Chat: &commonv1.ChatRef{Kind: kind, Id: id}})
		if err != nil || resp.GetResult() != callv1.CallResult_CALL_RESULT_OK {
			t.Fatalf("start: %v, %v", resp.GetResult(), err)
		}
		return resp.GetCallId()
	}
	stopped := func(call string, reason connectionv1.CallStopReason) func(*connectionv1.ServerEvent) bool {
		return func(e *connectionv1.ServerEvent) bool {
			return e.GetCallStopped().GetCallId() == call && e.GetCallStopped().GetReason() == reason
		}
	}

	// A direct call that is answered, used and ended.
	direct := start(commonv1.ChatKind_CHAT_KIND_DIRECT, b.GetUserId())
	accepted, err := api.Accept(ctx, &callv1.AcceptRequest{Device: b, CallId: direct})
	if err != nil || accepted.GetPeer().GetDeviceId() != a.GetDeviceId() {
		t.Fatalf("accept: %v", err)
	}
	turnPassword := accepted.GetAccess().GetIce().GetServers()[0].GetCredential()
	if status, body := get(s.HTTPAddr, "/v1/calls/"+direct+"/access", "x-user-id", a.GetUserId(), "x-device-id", a.GetDeviceId()); status != 200 || !strings.Contains(body, "turn:relay") {
		t.Errorf("access: %d", status)
	}
	if _, err := api.Signal(ctx, &callv1.SignalRequest{From: a, CallId: direct, Payload: []byte(private)}); err == nil {
		t.Error("a signal reached a device that is not connected")
	}
	if !n.has(b.GetUserId(), func(e *connectionv1.ServerEvent) bool { return string(e.GetCallSignal().GetPayload()) == private }) {
		t.Error("the signal was not sent")
	}
	if _, err := api.Hangup(ctx, &callv1.HangupRequest{Device: a, CallId: direct}); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, 5*time.Second, "the end", func() bool {
		return n.has(b.GetUserId(), stopped(direct, connectionv1.CallStopReason_CALL_STOP_REASON_ENDED))
	})

	// Nobody answers. Chat takes the missed call but does not say so; the timer
	// tries again.
	missed := start(commonv1.ChatKind_CHAT_KIND_DIRECT, b.GetUserId())
	testkit.Eventually(t, 25*time.Second, "the end of a missed call", func() bool { return raw.HGet(ctx, "call:"+missed, "state").Val() == "ended" })
	if tries, users := c.state(); tries != 2 || !slices.Equal(users, []string{b.GetUserId()}) {
		t.Errorf("missed calls: %d tries, for %v", tries, users)
	}
	if !n.has(a.GetUserId(), stopped(missed, connectionv1.CallStopReason_CALL_STOP_REASON_NO_ANSWER)) {
		t.Error("the caller does not know that nobody answered")
	}
	if raw.ZCard(ctx, "call:timers").Val() != 0 {
		t.Error("a timer is left")
	}

	// A group call with real people in a real room.
	group := uuid.NewString()
	n.setMembers(a.GetUserId(), b.GetUserId(), d.GetUserId())
	running := start(commonv1.ChatKind_CHAT_KIND_GROUP, group)
	heard := make(chan string, 10)
	enter := func(who *callv1.Device) (*lksdk.Room, string, <-chan struct{}) {
		t.Helper()
		joined, err := api.Join(ctx, &callv1.JoinRequest{Device: who, CallId: running})
		if err != nil || joined.GetResult() != callv1.CallResult_CALL_RESULT_OK {
			t.Fatalf("join: %v, %v", joined.GetResult(), err)
		}
		out := make(chan struct{})
		access := joined.GetAccess().GetLivekit()
		room, err := lksdk.ConnectToRoomWithToken(access.GetUrl(), access.GetToken(),
			&lksdk.RoomCallback{
				OnDisconnected: sync.OnceFunc(func() { close(out) }),
				ParticipantCallback: lksdk.ParticipantCallback{
					OnTrackSubscribed: func(track *webrtc.TrackRemote, _ *lksdk.RemoteTrackPublication, from *lksdk.RemoteParticipant) {
						if packet, _, err := track.ReadRTP(); err == nil && len(packet.Payload) > 0 {
							heard <- who.GetUserId() + " hears " + from.Identity()
						}
					},
				},
			})
		if err != nil {
			t.Fatalf("enter the room: %v", err)
		}
		t.Cleanup(room.Disconnect)
		return room, access.GetToken(), out
	}
	active := func() string {
		_, body := get(s.HTTPAddr, "/v1/calls/active?group_id="+group, "x-user-id", a.GetUserId(), "x-device-id", a.GetDeviceId())
		return body
	}
	aRoom, token, _ := enter(a)
	_, _, bOut := enter(b)
	speak(t, aRoom)
	select {
	case got := <-heard:
		if got != b.GetUserId()+" hears "+a.GetUserId() {
			t.Error(got)
		}
	case <-time.After(15 * time.Second):
		t.Error("no sound came through")
	}
	testkit.Eventually(t, 10*time.Second, "both in the list", func() bool {
		body := active()
		return strings.Contains(body, running) && strings.Count(body, a.GetUserId()) == 2 && strings.Contains(body, b.GetUserId())
	})
	// The token is only for joining.
	admin := lksdk.NewRoomServiceClient("http://"+livekitAddr, livekitKey, livekitSecret)
	info, err := admin.GetParticipant(ctx, &livekit.RoomParticipantIdentity{Room: running, Identity: a.GetUserId()})
	if p := info.GetPermission(); err != nil || !p.GetCanPublish() || !p.GetCanSubscribe() || p.GetCanPublishData() || p.GetCanUpdateMetadata() || p.GetHidden() {
		t.Errorf("rights: %v, %v", p, err)
	}
	// d never joined.
	testkit.Eventually(t, 10*time.Second, "the missed call of a member", func() bool {
		_, users := c.state()
		return slices.Contains(users, d.GetUserId())
	})
	if _, users := c.state(); len(users) != 2 {
		t.Errorf("missed calls for %v", users)
	}

	// b is removed from the group, behind a record that nobody can read.
	n.setMembers(a.GetUserId(), d.GetUserId())
	raw.Del(ctx, "acl:group:"+group)
	event, err := proto.Marshal(&groupv1.GroupEvent{Meta: &commonv1.EventMeta{EventId: uuid.NewString(), Version: 2}, GroupId: group,
		Change: &groupv1.GroupEvent_MembersRemoved{MembersRemoved: &groupv1.MembersRemoved{UserIds: []string{b.GetUserId()}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := kafka.ProduceSync(ctx, &kgo.Record{Key: []byte(group), Value: []byte(private)}, &kgo.Record{Key: []byte(group), Value: event}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-bOut:
	case <-time.After(20 * time.Second):
		t.Error("a removed member is still in the room")
	}
	if resp, err := api.Join(ctx, &callv1.JoinRequest{Device: b, CallId: running}); err == nil && resp.GetResult() == callv1.CallResult_CALL_RESULT_OK {
		t.Error("a removed member can join again")
	}

	// The last one leaves, so the room closes and with it the call.
	aRoom.Disconnect()
	testkit.Eventually(t, 20*time.Second, "the end of the group call", func() bool { return raw.HGet(ctx, "call:"+running, "state").Val() == "ended" })
	if body := active(); body != `{"call":null}`+"\n" && body != `{"call":null}` {
		t.Errorf("active: %s", body)
	}
	if !n.has(d.GetUserId(), func(e *connectionv1.ServerEvent) bool {
		return e.GetCallAvailable().GetCallId() == running && !e.GetCallAvailable().GetActive()
	}) {
		t.Error("the members do not know that the call is over")
	}

	// What Kafka got.
	seen := map[string]int{}
	poll, stopPoll := context.WithTimeout(ctx, 20*time.Second)
	defer stopPoll()
	for (seen["failed"] == 0 || seen["ring "+missed] == 0 || seen["stop "+missed] < 2) && poll.Err() == nil {
		for _, r := range kafka.PollFetches(poll).Records() {
			if r.Topic == "failed.call" {
				var record commonv1.FailedRecord
				if proto.Unmarshal(r.Value, &record) != nil || string(record.GetValue()) != private {
					t.Error("the failed record is not the one that was sent")
				}
				seen["failed"]++
				continue
			}
			var m notificationv1.PushCommand
			if err := proto.Unmarshal(r.Value, &m); err != nil || string(r.Key) != m.GetUserId() {
				t.Errorf("push: %v", err)
			}
			if m.GetRing() != nil {
				seen["ring "+m.GetRing().GetCallId()]++
			} else {
				seen["stop "+m.GetStopRing().GetCallId()]++
			}
		}
	}
	if seen["failed"] != 1 || seen["ring "+missed] != 1 {
		t.Errorf("Kafka got %v", seen)
	}

	_, body := get(s.AdminAddr, "/metrics")
	for _, want := range []string{`call_started_total{kind="direct"} 2`, `call_started_total{kind="group"} 1`, "call_answer_seconds_count 2",
		`call_ended_total{kind="direct",reason="no_answer"} 1`, "call_timer_late_seconds_count", `call_active{kind="group"} 0`} {
		if !strings.Contains(body, want) {
			t.Errorf("no metric %s", want)
		}
	}
	if err := stop(); err != nil {
		t.Errorf("stop: %v", err)
	}
	written, err := os.ReadFile(logs.Name())
	if err != nil || !strings.Contains(string(written), `"stopped"`) || !strings.Contains(string(written), `"call_id":"`+missed) {
		t.Errorf("logs are incomplete: %v", err)
	}
	for _, secret := range []string{password, turnSecret, private, livekitSecret, token, turnPassword} {
		if strings.Contains(string(written), secret) {
			t.Error("the logs show a secret")
		}
	}
	if t.Failed() {
		t.Logf("logs:\n%s", written)
	}
}

// speak sends sound until the test ends.
func speak(t *testing.T, room *lksdk.Room) {
	t.Helper()
	track, err := lksdk.NewLocalTrack(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := room.LocalParticipant.PublishTrack(track, &lksdk.TrackPublicationOptions{Name: "voice", Source: livekit.TrackSource_MICROPHONE}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		every := time.NewTicker(20 * time.Millisecond)
		defer every.Stop()
		for {
			select {
			case <-stop:
				return
			case <-every.C:
				_ = track.WriteSample(media.Sample{Data: []byte{0xf8, 0xff, 0xfe}, Duration: 20 * time.Millisecond}, nil)
			}
		}
	}()
	t.Cleanup(func() { close(stop); <-done })
}

func newDevice() *callv1.Device {
	return &callv1.Device{UserId: uuid.NewString(), DeviceId: uuid.NewString()}
}
