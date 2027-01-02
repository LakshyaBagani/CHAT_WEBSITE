package connection_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connectiontest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// socket is a WebSocket in memory. The test plays the app.
type socket struct {
	t      *testing.T
	in     chan []byte
	out    chan []byte
	closed chan struct{}
	gone   chan struct{} // closed when the app closes

	mute    atomic.Bool // the app answers no pings
	writing atomic.Bool

	once   sync.Once
	code   int
	reason string
}

func newSocket(t *testing.T) *socket {
	return &socket{t: t, in: make(chan []byte), out: make(chan []byte), closed: make(chan struct{}), gone: make(chan struct{})}
}

func (s *socket) Read(ctx context.Context) ([]byte, error) {
	select {
	case p := <-s.in:
		return p, nil
	case <-s.gone:
		return nil, connection.ErrPeerClosed
	case <-s.closed:
		return nil, errors.New("closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *socket) Write(_ context.Context, p []byte, within time.Duration) error {
	if s.writing.Swap(true) {
		s.t.Error("two writes at the same time")
	}
	defer s.writing.Store(false)
	select {
	case s.out <- p:
		return nil
	case <-s.closed:
		return errors.New("closed")
	case <-time.After(within):
		return connection.ErrWriteTimeout
	}
}

func (s *socket) Ping(_ context.Context, within time.Duration) error {
	if !s.mute.Load() {
		return nil
	}
	select {
	case <-s.closed:
		return errors.New("closed")
	case <-time.After(within):
		return connection.ErrPongTimeout
	}
}

func (s *socket) Close(code int, reason string) {
	s.once.Do(func() {
		s.code, s.reason = code, reason
		close(s.closed)
	})
}

// app is the test's side of a connection.
type app struct {
	*socket
	who   connection.Identity
	ended chan struct{} // Serve has returned
}

func (a *app) send(frames ...string) {
	a.t.Helper()
	for _, f := range frames {
		select {
		case a.in <- []byte(f):
		case <-a.closed:
			a.t.Fatalf("closed with %d %s before the app could send", a.code, a.reason)
		}
	}
}

type outFrame struct {
	Type string
	ID   string
	Data map[string]any
}

// next returns the next frame from the server.
func (a *app) next() outFrame {
	a.t.Helper()
	select {
	case p := <-a.out:
		var f outFrame
		if err := json.Unmarshal(p, &f); err != nil {
			a.t.Fatalf("frame %s: %v", p, err)
		}
		return f
	case <-a.closed:
		a.t.Fatalf("closed with %d %s, want a frame", a.code, a.reason)
	case <-time.After(time.Minute):
		a.t.Fatal("no frame within a minute")
	}
	panic("unreachable")
}

func (a *app) want(typ, id string) outFrame {
	a.t.Helper()
	f := a.next()
	if f.Type != typ || f.ID != id {
		a.t.Fatalf("got %+v, want %s %q", f, typ, id)
	}
	return f
}

func (a *app) wantError(id, code string) outFrame {
	a.t.Helper()
	f := a.want("error", id)
	if f.Data["code"] != code {
		a.t.Fatalf("error %v, want %s", f.Data, code)
	}
	return f
}

// wantClosed waits until the connection has ended completely.
func (a *app) wantClosed(code int, reason string) {
	a.t.Helper()
	<-a.ended
	if a.code != code || a.reason != reason {
		a.t.Errorf("closed with %d %q, want %d %q", a.code, a.reason, code, reason)
	}
}

func (a *app) hangUp() {
	close(a.gone)
	<-a.ended
}

// fakes of the neighbours. All are safe for use at the same time.

type limiter struct {
	mu   sync.Mutex
	wait time.Duration
	err  error
}

func (l *limiter) Take(context.Context, connection.UserID) (time.Duration, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.wait, l.err
}

type tokens map[string]connection.Identity

func (k tokens) Verify(_ context.Context, token logging.Token) (connection.Identity, error) {
	who, ok := k[token.Reveal()]
	if !ok {
		return connection.Identity{}, connection.ErrBadToken
	}
	return who, nil
}

type masters struct {
	mu      sync.Mutex
	of      map[connection.UserID]shardroute.Master
	usual   shardroute.Master
	changed chan struct{}
}

func (m *masters) MasterOf(u connection.UserID) (shardroute.Master, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if master, ok := m.of[u]; ok {
		return master, true
	}
	return m.usual, m.usual.Addr != ""
}

func (m *masters) Changed() <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.changed
}

func (m *masters) set(u connection.UserID, master shardroute.Master) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.of[u] = master
	close(m.changed)
	m.changed = make(chan struct{})
}

// recorder keeps the requests that a fake got.
type recorder struct {
	mu   sync.Mutex
	reqs []any
}

func (r *recorder) note(req any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reqs = append(r.reqs, req)
}

// requests returns all requests of one kind.
func requests[T any](r *recorder) []T {
	r.mu.Lock()
	defer r.mu.Unlock()
	var found []T
	for _, req := range r.reqs {
		if t, ok := req.(T); ok {
			found = append(found, t)
		}
	}
	return found
}

type chat struct {
	recorder
	send   func(ctx context.Context, r *chatv1.SendRequest) (*chatv1.SendResponse, error)
	attach func() error
	ack    func(ctx context.Context) error
}

func (c *chat) Send(ctx context.Context, r *chatv1.SendRequest) (*chatv1.SendResponse, error) {
	c.note(r)
	if c.send != nil {
		return c.send(ctx, r)
	}
	return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_SAVED, SavedAtMs: 1}, nil
}
func (c *chat) MarkRead(_ context.Context, r *chatv1.MarkReadRequest) error {
	c.note(r)
	return nil
}
func (c *chat) DeleteChat(_ context.Context, r *chatv1.DeleteChatRequest) error {
	c.note(r)
	return nil
}
func (c *chat) AckLog(ctx context.Context, r *chatv1.AckLogRequest) error {
	c.note(r)
	if c.ack != nil {
		return c.ack(ctx)
	}
	return nil
}
func (c *chat) Attach(_ context.Context, r *chatv1.AttachRequest) error {
	c.note(r)
	if c.attach != nil {
		return c.attach()
	}
	return nil
}
func (c *chat) Detach(_ context.Context, r *chatv1.DetachRequest) error {
	c.note(r)
	return nil
}

type presence struct {
	recorder
	watch *presencev1.WatchResponse
	err   error
}

func (p *presence) SetAppState(_ context.Context, r *presencev1.SetAppStateRequest) error {
	p.note(r)
	return p.err
}
func (p *presence) Refresh(_ context.Context, r *presencev1.RefreshRequest) error {
	p.note(r)
	return p.err
}
func (p *presence) Watch(_ context.Context, r *presencev1.WatchRequest) (*presencev1.WatchResponse, error) {
	p.note(r)
	return p.watch, p.err
}
func (p *presence) Unwatch(_ context.Context, r *presencev1.UnwatchRequest) error {
	p.note(r)
	return p.err
}
func (p *presence) Typing(_ context.Context, r *presencev1.TypingRequest) error {
	p.note(r)
	return p.err
}

type calls struct {
	recorder
	result callv1.CallResult
	block  chan struct{} // if set, calls wait for it
}

func (c *calls) wait(ctx context.Context) error {
	if c.block == nil {
		return nil
	}
	select {
	case <-c.block:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func (c *calls) Start(ctx context.Context, r *callv1.StartRequest) (*callv1.StartResponse, error) {
	c.note(r)
	return &callv1.StartResponse{Result: c.result, CallId: r.GetCallId()}, c.wait(ctx)
}
func (c *calls) ReportRinging(ctx context.Context, r *callv1.ReportRingingRequest) error {
	c.note(r)
	return c.wait(ctx)
}
func (c *calls) Accept(ctx context.Context, r *callv1.AcceptRequest) (*callv1.AcceptResponse, error) {
	c.note(r)
	return &callv1.AcceptResponse{Result: c.result}, c.wait(ctx)
}
func (c *calls) Decline(ctx context.Context, r *callv1.DeclineRequest) error {
	c.note(r)
	return c.wait(ctx)
}
func (c *calls) Hangup(ctx context.Context, r *callv1.HangupRequest) error {
	c.note(r)
	return c.wait(ctx)
}
func (c *calls) Signal(ctx context.Context, r *callv1.SignalRequest) (*callv1.SignalResponse, error) {
	c.note(r)
	return &callv1.SignalResponse{Result: c.result}, c.wait(ctx)
}
func (c *calls) Join(ctx context.Context, r *callv1.JoinRequest) (*callv1.JoinResponse, error) {
	c.note(r)
	return &callv1.JoinResponse{Result: c.result}, c.wait(ctx)
}

// network connects the servers of one test directly.
type network struct {
	mu      sync.Mutex
	servers map[string]*connection.Server
	down    map[string]bool
}

func (n *network) server(addr string) (*connection.Server, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if s := n.servers[addr]; s != nil && !n.down[addr] {
		return s, nil
	}
	return nil, status.Error(codes.Unavailable, "no such server")
}

func (n *network) Push(_ context.Context, addr string, r *connectionv1.PushRequest) (connectionv1.PushResult, error) {
	s, err := n.server(addr)
	if err != nil {
		return 0, err
	}
	return s.Push(connection.DeviceID(uuid.MustParse(r.GetDeviceId())), connection.ConnID(uuid.MustParse(r.GetConnId())), r.GetEvent())
}

func (n *network) CloseDevice(_ context.Context, addr string, r *connectionv1.CloseDeviceRequest) error {
	s, err := n.server(addr)
	if err != nil {
		return err
	}
	reason := map[connectionv1.CloseReason]connection.CloseReason{
		connectionv1.CloseReason_CLOSE_REASON_REPLACED: connection.Replaced, connectionv1.CloseReason_CLOSE_REASON_LOGGED_OUT: connection.LoggedOut,
		connectionv1.CloseReason_CLOSE_REASON_REMOVED: connection.Removed, connectionv1.CloseReason_CLOSE_REASON_ACCOUNT_DELETED: connection.AccountDeleted,
	}[r.GetReason()]
	var conn *connection.ConnID
	if r.GetConnId() != "" {
		id := connection.ConnID(uuid.MustParse(r.GetConnId()))
		conn = &id
	}
	s.CloseDevice(connection.DeviceID(uuid.MustParse(r.GetDeviceId())), conn, reason)
	return nil
}

// world is one or more servers and their neighbours.
type world struct {
	t        *testing.T
	routes   *connectiontest.Routes
	limiter  *limiter
	tokens   tokens
	masters  *masters
	chat     *chat
	presence *presence
	calls    *calls
	network  *network
	logs     *logBuffer
	config   connection.Config
	limit    int
}

type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

const (
	serverA = "a:9090"
	serverB = "b:9090"
)

func newWorld(t *testing.T) *world {
	return &world{
		t: t, routes: connectiontest.NewRoutes(time.Now), limiter: &limiter{}, tokens: tokens{},
		masters: &masters{
			of: map[connection.UserID]shardroute.Master{}, changed: make(chan struct{}),
			usual: shardroute.Master{Shard: "s0", Addr: "chat-1:9090", Epoch: 1},
		},
		chat: &chat{}, presence: &presence{}, calls: &calls{result: callv1.CallResult_CALL_RESULT_OK},
		network: &network{servers: map[string]*connection.Server{}, down: map[string]bool{}}, logs: &logBuffer{},
		config: connection.Config{
			SendQueue: 256, PingEvery: 25 * time.Second, PongWait: 10 * time.Second, WriteTimeout: 5 * time.Second, MessagesPerMinute: 60,
		},
		limit: 1000,
	}
}

func (w *world) server(addr string) *connection.Server {
	config := w.config
	config.Advertise = addr
	s := connection.NewServer(config, connection.Deps{
		Routes: w.routes, Limiter: w.limiter, Tokens: w.tokens, Masters: w.masters,
		Chat: w.chat, Presence: w.presence, Call: w.calls, Peers: w.network,
	}, connection.NewRegistry(w.limit), connection.NewMetrics(prometheus.NewRegistry()), noop.NewTracerProvider().Tracer(""),
		logging.New(w.logs, logging.Options{Service: "connection", Instance: addr, Level: slog.LevelDebug}))
	w.network.mu.Lock()
	defer w.network.mu.Unlock()
	w.network.servers[addr] = s
	return s
}

// refresher runs the refresher of s until the test ends.
func (w *world) refresher(s *connection.Server) {
	ctx, cancel := context.WithCancel(w.t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.RunRefresher(ctx)
	}()
	w.t.Cleanup(func() { cancel(); <-done })
}

func newIdentity() connection.Identity {
	return connection.Identity{
		User: connection.UserID(uuid.New()), Device: connection.DeviceID(uuid.New()),
		Kind: connection.Phone, Expires: time.Now().Add(10 * time.Minute),
	}
}

// open connects without sending hello.
func (w *world) open(s *connection.Server, who connection.Identity) *app {
	w.t.Helper()
	leave, ok := s.Admit()
	if !ok {
		w.t.Fatal("not admitted")
	}
	a := &app{socket: newSocket(w.t), who: who, ended: make(chan struct{})}
	go func() {
		defer close(a.ended)
		defer leave()
		s.Serve(context.Background(), a.socket, who)
	}()
	w.t.Cleanup(func() {
		a.Close(0, "end of the test")
		<-a.ended
	})
	return a
}

const hello = `{"type":"hello","id":"h","data":{"saved_seq":5,"app_open":false}}`

// connect opens a connection that is ready and attached.
func (w *world) connect(s *connection.Server, who connection.Identity) *app {
	w.t.Helper()
	a := w.open(s, who)
	a.send(hello)
	a.want("welcome", "h")
	synctest.Wait()
	return a
}

// route returns the route of the device, or fails.
func (w *world) route(who connection.Identity) connection.Route {
	w.t.Helper()
	rs := w.userRoutes(who.User)
	i := slices.IndexFunc(rs, func(r connection.Route) bool { return r.Device == who.Device })
	if i < 0 {
		w.t.Fatal("the device has no route")
	}
	return rs[i]
}

func (w *world) userRoutes(u connection.UserID) []connection.Route {
	w.t.Helper()
	found, err := w.routes.Of(w.t.Context(), []connection.UserID{u})
	if err != nil {
		w.t.Fatal(err)
	}
	return found[u]
}

func messageFrame(id uuid.UUID, text string) string {
	return `{"type":"msg.send","id":"` + id.String() + `","data":{"chat":{"kind":"direct","id":"` + uuid.NewString() +
		`"},"prev_id":null,"content":{"text":{"text":"` + text + `"}}}}`
}

func newMessageID() uuid.UUID { return uuid.Must(uuid.NewV7()) }

func typingEvent() *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Typing{Typing: &connectionv1.TypingUpdate{}}}
}

func logEvent(seq int64) *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_LogBatch{LogBatch: &connectionv1.LogBatch{
		Entries: []*chatv1.LogEntry{{Seq: seq, EntryId: strings.Repeat("e", 36)}},
	}}}
}
