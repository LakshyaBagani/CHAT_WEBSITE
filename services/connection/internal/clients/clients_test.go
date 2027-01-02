package clients_test

import (
	"context"
	"net"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/lane"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// neighbour is a gRPC server that answers every call in the same way.
type neighbour struct {
	addr string

	mu     sync.Mutex
	calls  int
	answer func(ctx context.Context, call int) error
	read   func(ctx context.Context) error // for MarkRead; set before the first call
}

func (n *neighbour) got(ctx context.Context) error {
	n.mu.Lock()
	n.calls++
	call, answer := n.calls, n.answer
	n.mu.Unlock()
	if answer == nil {
		return nil
	}
	return answer(ctx, call)
}

func (n *neighbour) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.calls
}

type peerAPI struct {
	connectionv1.UnimplementedConnectionServiceServer
	n *neighbour
}

func (p peerAPI) CloseDevice(ctx context.Context, _ *connectionv1.CloseDeviceRequest) (*connectionv1.CloseDeviceResponse, error) {
	return &connectionv1.CloseDeviceResponse{}, p.n.got(ctx)
}

func start(t *testing.T, answer func(ctx context.Context, call int) error) *neighbour {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return serve(t, listener, answer)
}

func serve(t *testing.T, listener net.Listener, answer func(ctx context.Context, call int) error) *neighbour {
	n := &neighbour{addr: listener.Addr().String(), answer: answer}
	server := grpc.NewServer()
	lanes := lane.NewServer(server)
	chatv1.RegisterChatServiceServer(lanes, chatAPI{n: n})
	presencev1.RegisterPresenceServiceServer(server, presenceAPI{n: n})
	connectionv1.RegisterConnectionServiceServer(server, peerAPI{n: n})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() { lanes.Stop(); server.Stop(); lanes.Wait(); <-done })
	return n
}

type chatAPI struct {
	chatv1.UnimplementedChatServiceServer
	n *neighbour
}

func (c chatAPI) Send(ctx context.Context, _ *chatv1.SendRequest) (*chatv1.SendResponse, error) {
	return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_SAVED}, c.n.got(ctx)
}
func (c chatAPI) Attach(ctx context.Context, _ *chatv1.AttachRequest) (*chatv1.AttachResponse, error) {
	return &chatv1.AttachResponse{}, c.n.got(ctx)
}
func (c chatAPI) MarkRead(ctx context.Context, _ *chatv1.MarkReadRequest) (*chatv1.MarkReadResponse, error) {
	return &chatv1.MarkReadResponse{}, c.n.read(ctx)
}

type presenceAPI struct {
	presencev1.UnimplementedPresenceServiceServer
	n *neighbour
}

func (p presenceAPI) SetAppState(ctx context.Context, _ *presencev1.SetAppStateRequest) (*presencev1.SetAppStateResponse, error) {
	return &presencev1.SetAppStateResponse{}, p.n.got(ctx)
}
func (p presenceAPI) Typing(ctx context.Context, _ *presencev1.TypingRequest) (*presencev1.TypingResponse, error) {
	return &presencev1.TypingResponse{}, p.n.got(ctx)
}

func always(code codes.Code) func(context.Context, int) error {
	return func(context.Context, int) error { return status.Error(code, "x") }
}

type masters struct {
	mu      sync.Mutex
	of      map[connection.UserID]shardroute.Master
	changed chan struct{}
}

func newMasters() *masters {
	return &masters{of: map[connection.UserID]shardroute.Master{}, changed: make(chan struct{})}
}

func (m *masters) MasterOf(u connection.UserID) (shardroute.Master, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	master, ok := m.of[u]
	return master, ok
}

func (m *masters) Changed() <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.changed
}

func (m *masters) set(u connection.UserID, shard shardroute.ShardID, addr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.of[u] = shardroute.Master{Shard: shard, Addr: addr, Epoch: 1}
	close(m.changed)
	m.changed = make(chan struct{})
}

type breakers struct {
	mu   sync.Mutex
	open map[string]bool
}

func (b *breakers) set(name string, open bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.open[name] = open
}

func (b *breakers) isOpen(name string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.open[name]
}

func newChat(t *testing.T, m *masters) (*clients.Chat, *breakers) {
	b := &breakers{open: map[string]bool{}}
	c := clients.NewChat(m, b.set)
	if os.Getenv("TEST_LANES") != "" { // all these tests must pass in both ways
		withLanes(c)
	}
	t.Cleanup(c.Close)
	return c, b
}

func withLanes(c *clients.Chat) {
	c.UseLanes(func(conn *grpc.ClientConn) *lane.Client {
		return lane.NewClient(conn, clients.Manners(time.Millisecond), nil)
	})
}

// An ack in a lane is one way. That it was sent says nothing about the server, so it
// must not keep the breaker from opening for the calls that fail.
func TestAcksInALaneDoNotHideADeadMaster(t *testing.T) {
	t.Parallel()
	user := newUser()
	master := start(t, always(codes.Unavailable))
	m := newMasters()
	m.set(user, "s0", master.addr)
	chat, b := newChat(t, m)
	withLanes(chat)
	for range 5 {
		if err := chat.Attach(t.Context(), attach(user)); status.Code(err) != codes.Unavailable {
			t.Fatalf("attach: %v", err)
		}
		if err := chat.AckLog(t.Context(), &chatv1.AckLogRequest{UserId: user.String()}); err != nil {
			t.Fatalf("ack: %v", err)
		}
	}
	if !b.isOpen("chat-s0") {
		t.Error("the breaker must be open")
	}
}

func newUser() connection.UserID { return connection.UserID(uuid.New()) }

func message(from, to connection.UserID, kind commonv1.ChatKind) *chatv1.SendRequest {
	return &chatv1.SendRequest{Sender: &chatv1.Sender{UserId: from.String()}, Chat: &commonv1.ChatRef{Kind: kind, Id: to.String()}}
}

func attach(u connection.UserID) *chatv1.AttachRequest {
	return &chatv1.AttachRequest{UserId: u.String()}
}

func TestMessagesGoToTheRightShard(t *testing.T) {
	t.Parallel()
	sender, receiver := newUser(), newUser()
	ofSender, ofReceiver := start(t, nil), start(t, nil)
	m := newMasters()
	m.set(sender, "s0", ofSender.addr)
	m.set(receiver, "s1", ofReceiver.addr)
	chat, _ := newChat(t, m)
	if _, err := chat.Send(t.Context(), message(sender, receiver, commonv1.ChatKind_CHAT_KIND_DIRECT)); err != nil {
		t.Fatal(err)
	}
	if ofSender.count() != 0 || ofReceiver.count() != 1 {
		t.Error("a direct message must go to the receiver's shard")
	}
	if _, err := chat.Send(t.Context(), message(sender, receiver, commonv1.ChatKind_CHAT_KIND_GROUP)); err != nil {
		t.Fatal(err)
	}
	if ofSender.count() != 1 || ofReceiver.count() != 1 {
		t.Error("a group message must go to the sender's shard")
	}
}

func TestSendFollowsTheNewMaster(t *testing.T) {
	t.Parallel()
	user := newUser()
	m := newMasters()
	next := start(t, nil)
	old := start(t, func(context.Context, int) error {
		m.set(user, "s0", next.addr) // the shard moves while the call is running
		return status.Error(codes.Unavailable, "not the master")
	})
	m.set(user, "s0", old.addr)
	chat, _ := newChat(t, m)
	if _, err := chat.Send(t.Context(), message(user, user, commonv1.ChatKind_CHAT_KIND_GROUP)); err != nil {
		t.Fatal(err)
	}
	if old.count() != 1 || next.count() != 1 {
		t.Errorf("calls: old %d, new %d", old.count(), next.count())
	}
}

func TestOnlyUsefulRetries(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		code codes.Code
		want int
	}{
		"unavailable":       {codes.Unavailable, 3},
		"busy":              {codes.ResourceExhausted, 3},
		"not found":         {codes.NotFound, 1},
		"permission denied": {codes.PermissionDenied, 1},
		"internal":          {codes.Internal, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n, user, m := start(t, always(tt.code)), newUser(), newMasters()
			m.set(user, "s0", n.addr)
			chat, _ := newChat(t, m)
			_, err := chat.Send(t.Context(), message(user, user, commonv1.ChatKind_CHAT_KIND_GROUP))
			if status.Code(err) != tt.code || n.count() != tt.want {
				t.Errorf("%d tries, error %v; want %d tries", n.count(), err, tt.want)
			}
		})
	}
}

func TestAttachIsTriedOnceAndEnds(t *testing.T) {
	t.Parallel()
	n := start(t, func(ctx context.Context, _ int) error { <-ctx.Done(); return ctx.Err() })
	user, m := newUser(), newMasters()
	m.set(user, "s0", n.addr)
	chat, _ := newChat(t, m)
	begin := time.Now()
	err := chat.Attach(t.Context(), attach(user))
	if status.Code(err) != codes.DeadlineExceeded || n.count() != 1 || time.Since(begin) > 2*time.Second {
		t.Errorf("%d tries, %v, error %v", n.count(), time.Since(begin), err)
	}
	if err := chat.Attach(t.Context(), attach(newUser())); status.Code(err) != codes.Unavailable {
		t.Errorf("without a master: %v", err)
	}
}

func TestBreakerIsPerShardAndEndsWithTheMaster(t *testing.T) {
	t.Parallel()
	bad, good := start(t, always(codes.Unavailable)), start(t, nil)
	onBad, onGood, m := newUser(), newUser(), newMasters()
	m.set(onBad, "s0", bad.addr)
	m.set(onGood, "s1", good.addr)
	chat, b := newChat(t, m)
	for range 10 {
		if err := chat.Attach(t.Context(), attach(onBad)); status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
	}
	if bad.count() != 5 || !b.isOpen("chat-s0") {
		t.Errorf("%d calls, open %v; want 5 and then none", bad.count(), b.isOpen("chat-s0"))
	}
	if err := chat.Attach(t.Context(), attach(onGood)); err != nil {
		t.Errorf("the other shard: %v", err)
	}
	m.set(onBad, "s0", good.addr)
	if err := chat.Attach(t.Context(), attach(onBad)); err != nil || b.isOpen("chat-s0") {
		t.Errorf("the new master: %v", err)
	}
}

// onFakeClock runs f beside one shard whose master answers as it is told.
func onFakeClock(t *testing.T, answer func(ctx context.Context, call int) error, f func(t *testing.T, chat *clients.Chat, master *neighbour, b *breakers, user connection.UserID)) {
	synctest.Test(t, func(t *testing.T) {
		wire := bufconn.Listen(1 << 20)
		master, user, m, b := serve(t, wire, answer), newUser(), newMasters(), &breakers{open: map[string]bool{}}
		m.set(user, "s0", master.addr)
		chat := clients.NewChat(m, b.set, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return wire.DialContext(ctx) }))
		if os.Getenv("TEST_LANES") != "" {
			withLanes(chat)
		}
		t.Cleanup(chat.Close)
		f(t, chat, master, b, user)
	})
}

func TestSlowReadsDoNotStopMessages(t *testing.T) {
	onFakeClock(t, nil, func(t *testing.T, chat *clients.Chat, master *neighbour, b *breakers, user connection.UserID) {
		master.read = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		var reads sync.WaitGroup
		for range 10 {
			reads.Go(func() {
				if err := chat.MarkRead(t.Context(), &chatv1.MarkReadRequest{UserId: user.String()}); err == nil {
					t.Error("the read was answered")
				}
			})
		}
		stopped := false
		for begin := time.Now(); time.Since(begin) < 2*time.Second; time.Sleep(50 * time.Millisecond) {
			if _, err := chat.Send(t.Context(), message(newUser(), user, commonv1.ChatKind_CHAT_KIND_DIRECT)); err != nil {
				t.Fatalf("a message after %v: %v", time.Since(begin), err)
			}
			stopped = stopped || b.isOpen("chat-s0")
		}
		reads.Wait()
		if !stopped || b.isOpen("chat-s0-send") {
			t.Errorf("the breaker of the reads was open: %v, want true; that of the messages is: %v, want false", stopped, b.isOpen("chat-s0-send"))
		}
	})
}

// For two seconds the master takes calls and never answers them.
func TestMessagesGoOnRightAfterASlowMoment(t *testing.T) {
	const slow = 2 * time.Second
	var begin time.Time
	answer := func(ctx context.Context, _ int) error {
		if time.Since(begin) < slow {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	onFakeClock(t, answer, func(t *testing.T, chat *clients.Chat, _ *neighbour, b *breakers, user connection.UserID) {
		begin = time.Now()
		var apps sync.WaitGroup
		var wasOpen sync.Once
		opened := false
		for range 20 {
			apps.Go(func() {
				for {
					_, err := chat.Send(t.Context(), message(newUser(), user, commonv1.ChatKind_CHAT_KIND_DIRECT))
					if b.isOpen("chat-s0-send") || b.isOpen("chat-s0") {
						wasOpen.Do(func() { opened = true })
					}
					if err == nil {
						break
					}
					time.Sleep(100 * time.Millisecond)
				}
				// A try that began in the slow moment takes up to 1 s, then the breaker
				// stops the others for 0.5 s.
				if late := time.Since(begin) - slow; late > 1700*time.Millisecond {
					t.Errorf("a message was saved only %v after the slow moment", late)
				}
			})
		}
		apps.Wait()
		if !opened {
			t.Error("the breaker never opened, so this shows nothing")
		}
	})
}

func TestADeadMasterIsNotFlooded(t *testing.T) {
	onFakeClock(t, always(codes.Unavailable), func(t *testing.T, chat *clients.Chat, master *neighbour, _ *breakers, user connection.UserID) {
		ctx, cancel := context.WithCancel(t.Context())
		var apps sync.WaitGroup
		for i := range 100 {
			apps.Go(func() {
				for ctx.Err() == nil {
					if i%2 == 0 {
						_, _ = chat.Send(ctx, message(newUser(), user, commonv1.ChatKind_CHAT_KIND_DIRECT)) // it fails, see always
					} else {
						_ = chat.Attach(ctx, attach(user))
						time.Sleep(200 * time.Millisecond)
					}
				}
			})
		}
		time.Sleep(time.Second) // the first burst is over
		before := master.count()
		time.Sleep(10 * time.Second)
		// Each of the two breakers lets one call through every 0.5 s.
		if n := master.count() - before; n < 10 || n > 42 {
			t.Errorf("%d calls in 10 s, want about 40", n)
		}
		cancel()
		apps.Wait()
	})
}

func TestEndedConnectionsDoNotOpenTheBreaker(t *testing.T) {
	t.Parallel()
	arrived := make(chan struct{})
	n := start(t, func(ctx context.Context, call int) error {
		if call > 10 {
			return nil
		}
		arrived <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	user, m := newUser(), newMasters()
	m.set(user, "s0", n.addr)
	chat, _ := newChat(t, m)
	for range 10 {
		ctx, cancel := context.WithCancel(t.Context())
		go func() { <-arrived; cancel() }()
		if err := chat.Attach(ctx, attach(user)); status.Code(err) != codes.Canceled {
			t.Fatal(err)
		}
	}
	if err := chat.Attach(t.Context(), attach(user)); err != nil {
		t.Errorf("error %v", err)
	}
}

func TestPresenceRetriesButNotTyping(t *testing.T) {
	t.Parallel()
	n := start(t, func(_ context.Context, call int) error {
		if call == 3 {
			return nil
		}
		return status.Error(codes.Unavailable, "x")
	})
	p, err := clients.NewPresence("passthrough:///"+n.addr, func(string, bool) {})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	if err := p.SetAppState(t.Context(), &presencev1.SetAppStateRequest{}); err != nil || n.count() != 3 {
		t.Errorf("%d tries, %v", n.count(), err)
	}
	if err := p.Typing(t.Context(), &presencev1.TypingRequest{}); err == nil || n.count() != 4 {
		t.Errorf("typing was tried %d times", n.count()-3)
	}
}

func TestPeersHaveTheirOwnBreakers(t *testing.T) {
	t.Parallel()
	bad, good := start(t, always(codes.Unavailable)), start(t, nil)
	b := &breakers{open: map[string]bool{}}
	peers := clients.NewPeers(b.set)
	t.Cleanup(peers.Close)
	for range 3 {
		if err := peers.CloseDevice(t.Context(), bad.addr, &connectionv1.CloseDeviceRequest{}); err == nil {
			t.Fatal("no error")
		}
	}
	if bad.count() != 5 || !b.isOpen("connection") {
		t.Errorf("%d calls, open %v", bad.count(), b.isOpen("connection"))
	}
	if err := peers.CloseDevice(t.Context(), good.addr, &connectionv1.CloseDeviceRequest{}); err != nil {
		t.Error(err)
	}
}
