package connection

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/frame"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	helloWait   = 5 * time.Second
	cleanUpWait = 3 * time.Second // to tell others that a connection ended
)

// Config has the settings of the connections.
type Config struct {
	Advertise         string // host:port where other servers reach this one
	SendQueue         int
	PingEvery         time.Duration
	PongWait          time.Duration
	WriteTimeout      time.Duration
	MessagesPerMinute int
}

// Deps are the systems that the server talks to.
type Deps struct {
	Routes   Routes
	Limiter  Limiter
	Tokens   Tokens
	Masters  Masters
	Chat     Chat
	Presence Presence
	Call     Call
	Peers    Peers
}

// Server holds the connections and passes frames and events on.
type Server struct {
	Deps
	cfg      Config
	registry *Registry
	metrics  *Metrics
	tracer   trace.Tracer
	log      *slog.Logger
}

// NewServer makes a server. It starts nothing.
func NewServer(cfg Config, d Deps, r *Registry, m *Metrics, tracer trace.Tracer, log *slog.Logger) *Server {
	return &Server{Deps: d, cfg: cfg, registry: r, metrics: m, tracer: tracer, log: log}
}

// Admit reserves a place for one more connection, before its WebSocket is
// accepted. If ok, call leave when Serve has returned or was not called.
func (s *Server) Admit() (leave func(), ok bool) {
	if !s.registry.admit() {
		return nil, false
	}
	return s.registry.leave, true
}

// Serve runs one connection until it ends. It always closes the socket, and it
// returns only when everything it started has stopped.
func (s *Server) Serve(ctx context.Context, sock Socket, who Identity) {
	ctx = logging.With(ctx,
		slog.String(logging.KeyUserID, who.User.String()), slog.String(logging.KeyDeviceID, who.Device.String()))
	ctx, end := context.WithCancelCause(ctx)
	defer end(nil)

	// The first goroutine that ends, or a call of end, ends all of them.
	g, ctx := errgroup.WithContext(ctx)
	c := newConn(who, s.cfg.SendQueue, ctx.Done(), end, s.metrics)
	ctx = logging.With(ctx, slog.String("conn_id", c.id.String()))
	closed := make(chan struct{})
	context.AfterFunc(ctx, func() {
		defer close(closed)
		ce := closeErrorOf(context.Cause(ctx))
		sock.Close(ce.Code, ce.Reason)
	})

	g.Go(guarded(ctx, s.log, func() error { return s.run(ctx, g, c, sock) }))
	_ = g.Wait() // the cause of ctx is the same error
	cause := context.Cause(ctx)

	s.cleanUp(ctx, c)
	<-closed
	label := closeLabel(cause)
	s.metrics.closed.WithLabelValues(label).Inc()
	s.log.InfoContext(ctx, "connection closed", "code", label)
}

// errEnded ends the group when nobody gave a reason.
var errEnded = errors.New("ended")

// run waits for hello, registers the connection and starts the loops of c. Then
// it is the reader.
func (s *Server) run(ctx context.Context, g *errgroup.Group, c *Conn, sock Socket) error {
	if !s.registry.add(c) {
		return errStopping
	}
	hello, id, err := s.readHello(ctx, c, sock)
	if err != nil {
		return err
	}

	// First in the queue, so that no event can overtake it. The writer starts
	// when the route is written.
	c.send(frame.NewWelcome(id, c.id.String(), time.Now()))
	c.setAppOpen(hello.AppOpen)
	old := s.register(ctx, c)
	if old != nil {
		// Also when c itself was replaced in the meantime: the next connection
		// finds only the route of c, so nobody else would close the old one.
		g.Go(guarded(ctx, s.log, func() error {
			s.closeReplaced(context.WithoutCancel(ctx), *old)
			return nil
		}))
	}
	if c.ended() {
		return errEnded
	}
	s.log.InfoContext(ctx, "connection opened", "kind", c.who.Kind)

	loop := func(f func() error) {
		g.Go(guarded(ctx, s.log, func() error {
			if err := f(); err != nil {
				return err
			}
			return errEnded
		}))
	}
	loop(func() error { return c.writeLoop(ctx, sock, s.cfg) })
	loop(func() error { return s.chatLane(ctx, c, hello.SavedSeq) })
	loop(func() error { return s.lightLane(ctx, c) })
	return s.readLoop(ctx, c, sock)
}

func (s *Server) readHello(ctx context.Context, c *Conn, sock Socket) (frame.HelloData, string, error) {
	timer := time.AfterFunc(helloWait, func() { c.close(errNoHello) })
	defer timer.Stop()
	p, err := sock.Read(context.WithoutCancel(ctx)) // ended by Socket.Close
	if err != nil {
		return frame.HelloData{}, "", err
	}
	in, err := frame.Decode(p)
	if err != nil {
		return frame.HelloData{}, "", errBadFrame
	}
	if in.Type != frame.Hello {
		return frame.HelloData{}, "", errNoHello
	}
	s.metrics.frames.WithLabelValues("in", string(in.Type)).Inc()
	hello, err := in.Hello()
	if err != nil {
		return frame.HelloData{}, "", errBadFrame
	}
	return hello, in.ID, nil
}

// register makes c the connection of its device, here and in Redis. It returns
// the route that it replaced on another server.
func (s *Server) register(ctx context.Context, c *Conn) (old *Route) {
	defer close(c.routed)
	if replaced := s.registry.claim(c); replaced != nil {
		replaced.close(errReplaced)
		// Two connections of one device can open at the same moment. Redis
		// must get their routes in the order of the claims. The wait is short:
		// writing a route has a time limit.
		<-replaced.routed
	}
	s.metrics.opened.Inc()
	s.metrics.open.WithLabelValues(string(c.who.Kind)).Inc()

	// Not stopped with the connection: a write that was broken off could still
	// happen after cleanUp has deleted the route.
	old, err := s.Routes.Put(context.WithoutCancel(ctx), c.route(s.cfg.Advertise))
	if err != nil {
		// Attach carries the route, and the refresh writes it again.
		s.log.WarnContext(ctx, "cannot write the route", "err", err)
		return nil
	}
	if old != nil && old.Server == s.cfg.Advertise {
		return nil // closed above, or it belonged to an earlier start of this server
	}
	return old
}

func (s *Server) closeReplaced(ctx context.Context, old Route) {
	err := s.Peers.CloseDevice(ctx, old.Server, &connectionv1.CloseDeviceRequest{
		DeviceId: old.Device.String(), ConnId: old.Conn.String(),
		Reason: connectionv1.CloseReason_CLOSE_REASON_REPLACED,
	})
	if err != nil {
		// If that server still runs, its refresh finds the new route.
		s.log.WarnContext(ctx, "cannot close the replaced connection", "server", old.Server, "code", status.Code(err))
	}
}

// cleanUp tells the others that c has ended. A newer connection of the device
// is not touched, because every step names the connection.
func (s *Server) cleanUp(ctx context.Context, c *Conn) {
	s.registry.remove(c)
	if !c.isRouted() {
		return // it never said hello
	}
	s.metrics.open.WithLabelValues(string(c.who.Kind)).Dec()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanUpWait)
	defer cancel()
	if err := s.Routes.Remove(ctx, c.route(s.cfg.Advertise)); err != nil {
		s.log.WarnContext(ctx, "cannot delete the route; it ends by itself", "err", err)
	}
	if err := s.Chat.Detach(ctx, &chatv1.DetachRequest{
		UserId: c.who.User.String(), DeviceId: c.who.Device.String(), ConnId: c.id.String(),
	}); err != nil {
		s.log.DebugContext(ctx, "cannot detach", "code", status.Code(err))
	}
	if _, announced, _ := c.presence(); announced {
		if err := s.Presence.SetAppState(ctx, s.appState(c, false)); err != nil {
			s.log.DebugContext(ctx, "cannot report the closed app", "code", status.Code(err))
		}
	}
}

// readLoop reads frames and puts them into their lanes. It never waits for
// anything but the socket, so pongs are always read.
func (s *Server) readLoop(ctx context.Context, c *Conn, sock Socket) error {
	reads := context.WithoutCancel(ctx) // ended by Socket.Close
	for {
		p, err := sock.Read(reads)
		if c.ended() {
			return errEnded
		}
		if err != nil {
			return err
		}
		in, err := frame.Decode(p)
		if err != nil {
			return errBadFrame
		}
		s.accept(c, &inFrame{In: in, at: time.Now()})
	}
}

func (s *Server) accept(c *Conn, in *inFrame) {
	var lane chan *inFrame
	var name string
	switch in.Type {
	case frame.Ping:
		s.metrics.frames.WithLabelValues("in", string(in.Type)).Inc()
		c.send(frame.NewPong(in.ID))
		return
	case frame.Hello: // only the first frame may be hello
		s.metrics.frames.WithLabelValues("in", string(in.Type)).Inc()
		c.send(frame.NewError(in.ID, frame.BadRequest, 0))
		return
	case frame.MsgSend, frame.LogAck, frame.ChatRead, frame.ChatDelete:
		lane, name = c.chat, "chat"
	case frame.AuthRefresh, frame.AppState, frame.PresenceWatch, frame.PresenceUnwatch, frame.Typing,
		frame.CallStart, frame.CallRinging, frame.CallAccept, frame.CallDecline, frame.CallHangup,
		frame.CallSignal, frame.CallJoin:
		lane, name = c.light, "light"
	default:
		// The contract says to ignore them. The name comes from the app, so it
		// cannot be a label.
		s.metrics.frames.WithLabelValues("in", "unknown").Inc()
		return
	}
	s.metrics.frames.WithLabelValues("in", string(in.Type)).Inc()
	select {
	case lane <- in:
	default:
		s.metrics.queueFull.WithLabelValues(name).Inc()
		if answered(in.Type) {
			c.send(frame.NewError(in.ID, frame.Busy, 0))
		}
	}
}

// answered reports whether the contract has an answer for the frame.
func answered(t frame.Type) bool {
	return t != frame.LogAck && t != frame.Typing && t != frame.CallRinging
}

// handle runs f for one frame, in a trace of its own, and sends its answer.
func (s *Server) handle(ctx context.Context, c *Conn, in *inFrame, f func(context.Context, *Conn, frame.In) (frame.Out, error)) {
	ctx, span := s.tracer.Start(ctx, "frame "+string(in.Type), trace.WithNewRoot())
	defer span.End()
	out, err := f(ctx, c, in.In)
	if err != nil {
		out = errorFrame(in.ID, err)
		if ctx.Err() == nil {
			// Only the code: the text of an error could repeat what the app sent.
			s.log.DebugContext(ctx, "frame failed", "type", in.Type, "code", status.Code(err))
		}
	}
	if answered(in.Type) {
		c.send(out)
	}
	s.metrics.frameSeconds.WithLabelValues(string(in.Type)).Observe(time.Since(in.at).Seconds())
}

func errorFrame(id string, err error) frame.Out {
	switch {
	case errors.Is(err, frame.ErrUnreadable), errors.Is(err, frame.ErrInvalid):
		return frame.NewError(id, frame.BadRequest, 0)
	case errors.Is(err, ErrBadToken):
		return frame.NewError(id, frame.Forbidden, 0)
	}
	code := frame.Unavailable
	switch status.Code(err) {
	case codes.ResourceExhausted:
		code = frame.Busy
	case codes.InvalidArgument:
		code = frame.BadRequest
	case codes.PermissionDenied, codes.FailedPrecondition:
		code = frame.Forbidden
	case codes.NotFound:
		code = frame.NotFound
	}
	return frame.NewError(id, code, 0)
}

// Drain refuses new connections and closes the open ones, spread over the given
// time. It returns when all have ended, or with ctx's error.
func (s *Server) Drain(ctx context.Context, spread time.Duration) error {
	conns := s.registry.drain()
	rand.Shuffle(len(conns), func(i, j int) { conns[i], conns[j] = conns[j], conns[i] })
	start := time.Now()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for i, c := range conns {
		timer.Reset(time.Until(start.Add(spread * time.Duration(i) / time.Duration(len(conns)))))
		select {
		case <-timer.C:
			c.close(errStopping)
		case <-ctx.Done():
			for _, c := range conns[i:] {
				c.close(errStopping)
			}
			return context.Cause(ctx)
		}
	}
	select {
	case <-s.registry.empty:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// guarded keeps a bug in one connection from ending all the others.
func guarded(ctx context.Context, log *slog.Logger, f func() error) func() error {
	return func() (err error) {
		defer func() {
			if v := recover(); v != nil {
				// Not the value: it could hold what the app sent.
				log.ErrorContext(ctx, "panic in a connection", "stack", string(debug.Stack()))
				err = errInternal
			}
		}()
		return f()
	}
}

func closeErrorOf(cause error) *CloseError {
	if ce, ok := errors.AsType[*CloseError](cause); ok {
		return ce
	}
	return errStopping // the socket is broken or closed already, so nobody reads it
}

// closeLabel never contains the app's own close code, which can be any number.
func closeLabel(cause error) string {
	if ce, ok := errors.AsType[*CloseError](cause); ok {
		return strconv.Itoa(ce.Code)
	}
	if errors.Is(cause, ErrPeerClosed) {
		return "client"
	}
	return "lost"
}
