//go:build integration

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// chatServer is a small Chat: it becomes master in ZooKeeper and remembers who
// was attached.
type chatServer struct {
	chatv1.UnimplementedChatServiceServer
	stop func() // gives the shard up

	mu       sync.Mutex
	attached []*chatv1.AttachRequest
	detached []*chatv1.DetachRequest
}

func (c *chatServer) Send(context.Context, *chatv1.SendRequest) (*chatv1.SendResponse, error) {
	return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_SAVED, SavedAtMs: 1766650000000}, nil
}

func (c *chatServer) Attach(_ context.Context, r *chatv1.AttachRequest) (*chatv1.AttachResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attached = append(c.attached, r)
	return &chatv1.AttachResponse{}, nil
}

func (c *chatServer) Detach(_ context.Context, r *chatv1.DetachRequest) (*chatv1.DetachResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.detached = append(c.detached, r)
	return &chatv1.DetachResponse{}, nil
}

// route waits for the attach of a connection and returns where it is.
func (c *chatServer) route(t *testing.T, connID string) *chatv1.Route {
	t.Helper()
	var route *chatv1.Route
	testkit.Eventually(t, 10*time.Second, "the attach", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, r := range c.attached {
			if r.GetRoute().GetConnId() == connID {
				route = r.GetRoute()
			}
		}
		return route != nil
	})
	return route
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func startChat(t *testing.T, zookeeper, name string) *chatServer {
	t.Helper()
	listener := listen(t)
	c := &chatServer{}
	server := grpc.NewServer()
	chatv1.RegisterChatServiceServer(server, c)
	session, err := shardroute.Dial([]string{zookeeper}, 5*time.Second, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	leading := make(chan struct{}, 1)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.Serve(listener) })
	wg.Go(func() {
		candidate := shardroute.NewCandidate(session, "s0", shardroute.Server{Addr: listener.Addr().String(), Instance: name}, slog.New(slog.DiscardHandler))
		_ = candidate.Run(ctx, func(ctx context.Context, _ *shardroute.Term) error {
			leading <- struct{}{}
			<-ctx.Done()
			return nil
		})
	})
	c.stop = sync.OnceFunc(func() {
		cancel()
		server.Stop()
		wg.Wait()
		session.Close()
	})
	t.Cleanup(c.stop)
	return c
}

type world struct {
	t       *testing.T
	redis   string
	zoo     string
	kafka   string
	jwks    string
	key     *ecdsa.PrivateKey
	servers int
}

type server struct {
	http, grpc, admin string
	stop              func() error
}

func freeAddr(t *testing.T) string {
	l := listen(t)
	defer l.Close()
	return l.Addr().String()
}

func (w *world) start() *server {
	w.t.Helper()
	w.servers++
	s := &server{http: freeAddr(w.t), grpc: freeAddr(w.t), admin: freeAddr(w.t)}
	cfg := settings{
		Common: config.Common{
			Env: config.Dev, Service: "connection", Instance: fmt.Sprintf("connection-%d", w.servers), LogLevel: slog.LevelWarn,
			HTTPAddr: s.http, GRPCAddr: s.grpc, AdminAddr: s.admin,
		},
		Advertise: s.grpc, KafkaBrokers: []string{w.kafka}, RedisAddr: w.redis, ZooKeeper: []string{w.zoo},
		PresenceAddr: "passthrough:///127.0.0.1:1", CallAddr: "passthrough:///127.0.0.1:1", JWKSURL: w.jwks,
		AllowedOrigins: []string{"https://chat.example.com"}, MaxConns: 100, SendQueue: 256,
		PingEvery: 25 * time.Second, PongWait: 10 * time.Second, WriteTimeout: 5 * time.Second, MessagesPerMinute: 60,
	}
	if err := cfg.check(); err != nil {
		w.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() {
		ended <- run(ctx, cfg, stopTimes{notice: 0, spread: 100 * time.Millisecond, total: 20 * time.Second})
	}()
	s.stop = sync.OnceValue(func() error {
		cancel()
		return <-ended
	})
	w.t.Cleanup(func() { _ = s.stop() })
	testkit.Eventually(w.t, 10*time.Second, "readiness", func() bool {
		resp, err := http.Get("http://" + s.admin + "/readyz")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	return s
}

type device struct {
	t        *testing.T
	user, id string
	token    string
	*websocket.Conn
	connID string
}

func (w *world) token(user, id string) string {
	tok := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iss": "chat-user", "aud": "chat-api", "sub": user, "did": id, "dk": "phone", "exp": time.Now().Add(10 * time.Minute).Unix(),
	})
	tok.Header["kid"] = "test"
	text, err := tok.SignedString(w.key)
	if err != nil {
		w.t.Fatal(err)
	}
	return text
}

// connect does what the gateway does, and says hello.
func (w *world) connect(s *server, user, id string) *device {
	w.t.Helper()
	token := w.token(user, id)
	c, _, err := websocket.Dial(w.t.Context(), "ws://"+s.http+"/v1/ws", &websocket.DialOptions{HTTPHeader: http.Header{
		"Authorization": {"Bearer " + token}, "X-User-Id": {user}, "X-Device-Id": {id}, "X-Device-Kind": {"phone"},
	}})
	if err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(func() { _ = c.CloseNow() })
	d := &device{t: w.t, user: user, id: id, token: token, Conn: c}
	d.write(`{"type":"hello","id":"h","data":{"saved_seq":3,"app_open":false}}`)
	d.connID, _ = d.want("welcome")["conn_id"].(string)
	return d
}

func (d *device) write(f string) {
	d.t.Helper()
	if err := d.Write(d.t.Context(), websocket.MessageText, []byte(f)); err != nil {
		d.t.Fatal(err)
	}
}

func (d *device) want(typ string) map[string]any {
	d.t.Helper()
	ctx, cancel := context.WithTimeout(d.t.Context(), 10*time.Second)
	defer cancel()
	_, p, err := d.Read(ctx)
	if err != nil {
		d.t.Fatalf("want %s: %v", typ, err)
	}
	var f struct {
		Type string
		Data map[string]any
	}
	if err := json.Unmarshal(p, &f); err != nil || f.Type != typ {
		d.t.Fatalf("got %s, want %s", p, typ)
	}
	return f.Data
}

func (d *device) wantClosed(code websocket.StatusCode, reason string) {
	d.t.Helper()
	ctx, cancel := context.WithTimeout(d.t.Context(), 20*time.Second)
	defer cancel()
	_, p, err := d.Read(ctx)
	ce := websocket.CloseError{Code: code, Reason: reason}
	if err == nil {
		d.t.Fatalf("got %s, want close %d", p, code)
	}
	if websocket.CloseStatus(err) != code {
		d.t.Fatalf("got %v, want %v", err, ce)
	}
}

func createTopics(t *testing.T, client *kgo.Client, names ...string) {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	for _, name := range names {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic, topic.NumPartitions, topic.ReplicationFactor = name, 3, 1
		req.Topics = append(req.Topics, topic)
	}
	if _, err := req.RequestWith(t.Context(), client); err != nil {
		t.Fatal(err)
	}
}

// The whole program with real Redis, ZooKeeper and Kafka, and a small Chat.
func TestService(t *testing.T) {
	w := &world{t: t}
	t.Run("containers", func(t *testing.T) { // they start at the same time and live as long as the outer test
		for name, start := range map[string]func(){
			"redis": func() { w.redis = testkit.Redis(w.t) },
			"zoo":   func() { w.zoo = testkit.ZooKeeper(w.t) },
			"kafka": func() { w.kafka = testkit.Kafka(w.t) },
		} {
			t.Run(name, func(t *testing.T) { t.Parallel(); start() })
		}
	})
	if t.Failed() {
		return
	}
	var err error
	if w.key, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader); err != nil {
		t.Fatal(err)
	}
	point, _ := w.key.PublicKey.Bytes()
	jwks := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		enc := base64.RawURLEncoding.EncodeToString
		fmt.Fprintf(rw, `{"keys":[{"kty":"EC","crv":"P-256","kid":"test","x":%q,"y":%q}]}`, enc(point[1:33]), enc(point[33:]))
	}))
	defer jwks.Close()
	w.jwks = jwks.URL

	kafka, err := kgo.NewClient(kgo.SeedBrokers(w.kafka), kgo.DefaultProduceTopic("user.events"), kgo.ConsumeTopics("failed.connection"))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	createTopics(t, kafka, "user.events", "failed.connection")
	session, err := shardroute.Dial([]string{w.zoo}, 5*time.Second, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := shardroute.CreateRing(t.Context(), session, []shardroute.ShardID{"s0"}); err != nil {
		t.Fatal(err)
	}
	firstChat := startChat(t, w.zoo, "chat-1")
	one, two := w.start(), w.start()

	// Connect, be attached, send, receive.
	user, id := uuid.NewString(), uuid.NewString()
	d := w.connect(one, user, id)
	route := firstChat.route(t, d.connID)
	if route.GetServer() != one.grpc {
		t.Fatalf("route %v, want %s", route, one.grpc)
	}
	d.write(`{"type":"msg.send","id":"` + uuid.Must(uuid.NewV7()).String() + `","data":{"chat":{"kind":"direct","id":"` + uuid.NewString() +
		`"},"prev_id":null,"content":{"text":{"text":"hi"}}}}`)
	if ack := d.want("msg.ack"); ack["saved_at_ms"] != 1766650000000.0 {
		t.Errorf("ack %v", ack)
	}
	d.write(`{"type":"auth.refresh","id":"r","data":{"access_token":"` + w.token(user, id) + `"}}`)
	d.want("ok")
	d.write(`{"type":"auth.refresh","id":"r","data":{"access_token":"` + w.token(uuid.NewString(), id) + `"}}`)
	if e := d.want("error"); e["code"] != "forbidden" {
		t.Errorf("token of another user: %v", e)
	}

	conn, err := grpc.NewClient("passthrough:///"+two.grpc, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// Send on the server that does not hold the connection.
	sent, err := connectionv1.NewConnectionServiceClient(conn).Send(t.Context(), &connectionv1.SendRequest{
		Targets: []*connectionv1.Target{{UserId: user}},
		Event:   &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallRinging{CallRinging: &connectionv1.CallRinging{CallId: "c"}}},
	})
	if err != nil || len(sent.GetReached()) != 1 || sent.GetReached()[0].GetDeviceId() != id {
		t.Fatalf("reached %v, %v", sent, err)
	}
	d.want("call.ringing")

	// Reconnect to the other server.
	again := w.connect(two, user, id)
	d.wantClosed(4409, "connected again")
	firstChat.route(t, again.connID)

	// The master moves.
	secondChat := startChat(t, w.zoo, "chat-2")
	firstChat.stop()
	if r := secondChat.route(t, again.connID); r.GetServer() != two.grpc {
		t.Errorf("route %v after the move", r)
	}

	// A removed device. The server that reads the event need not hold it. A
	// record that nobody can read does not stop the others.
	event, err := proto.Marshal(&userv1.UserEvent{UserId: user, Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{
		DeviceId: id, Reason: userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_REMOVED_BY_PHONE,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := kafka.ProduceSync(t.Context(),
		&kgo.Record{Key: []byte(user), Value: []byte("rubbish")}, &kgo.Record{Key: []byte(user), Value: event}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	again.wantClosed(4403, "removed")
	poll, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	failed := kafka.PollFetches(poll).Records()
	var record commonv1.FailedRecord
	if len(failed) != 1 || proto.Unmarshal(failed[0].Value, &record) != nil || string(record.GetValue()) != "rubbish" || record.GetTopic() != "user.events" {
		t.Errorf("failed records: %v", &record)
	}

	// Shutdown.
	last := w.connect(one, uuid.NewString(), uuid.NewString())
	secondChat.route(t, last.connID)
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		last.wantClosed(1001, "server is stopping")
	}()
	if err := one.stop(); err != nil {
		t.Errorf("stop: %v", err)
	}
	<-closed
	raw := goredis.NewClient(&goredis.Options{Addr: w.redis})
	defer raw.Close()
	if n := raw.Exists(t.Context(), "conn:user:"+last.user, "conn:user:"+user).Val(); n != 0 {
		t.Errorf("%d routes are left", n)
	}
	secondChat.mu.Lock()
	defer secondChat.mu.Unlock()
	if !slices.ContainsFunc(secondChat.detached, func(r *chatv1.DetachRequest) bool { return r.GetConnId() == last.connID }) {
		t.Error("not detached")
	}
}
