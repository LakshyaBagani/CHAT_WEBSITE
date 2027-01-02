package clients

import (
	"context"

	"google.golang.org/grpc"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
)

// service is a client of any server behind one name.
type service struct {
	conn  *grpc.ClientConn
	guard *guard
}

func newService(name, target string, setBreaker func(string, bool), opts []grpc.DialOption) (service, error) {
	conn, err := dial(target, opts)
	if err != nil {
		return service{}, err
	}
	return service{conn: conn, guard: newGuard(name, breakFor, func(open bool) { setBreaker(name, open) })}, nil
}

// Close closes the connections.
func (s service) Close() {
	_ = s.conn.Close() // it only reports that it was closed before
}

func (s service) do(ctx context.Context, l limits, call func(context.Context) error) error {
	return retry(ctx, l, pause, func(ctx context.Context) error { return s.guard.try(ctx, l.try, call) })
}

// ask is do for a call whose answer is needed.
func ask[Req, Resp any](ctx context.Context, s service, method func(context.Context, Req, ...grpc.CallOption) (Resp, error), r Req) (resp Resp, err error) {
	err = s.do(ctx, usual, func(ctx context.Context) (err error) {
		resp, err = method(ctx, r)
		return err
	})
	return resp, err
}

// tell is do for a call whose answer is empty.
func tell[Req, Resp any](ctx context.Context, s service, l limits, method func(context.Context, Req, ...grpc.CallOption) (Resp, error), r Req) error {
	return s.do(ctx, l, func(ctx context.Context) error {
		_, err := method(ctx, r)
		return err
	})
}

// Presence calls the Presence service.
type Presence struct {
	service
	api presencev1.PresenceServiceClient
}

// NewPresence makes the client. target is like dns:///presence:9090.
func NewPresence(target string, setBreaker func(string, bool), opts ...grpc.DialOption) (*Presence, error) {
	s, err := newService("presence", target, setBreaker, opts)
	if err != nil {
		return nil, err
	}
	return &Presence{s, presencev1.NewPresenceServiceClient(s.conn)}, nil
}

func (p *Presence) SetAppState(ctx context.Context, r *presencev1.SetAppStateRequest) error {
	return tell(ctx, p.service, usual, p.api.SetAppState, r)
}

// Refresh is tried once: the next one comes in 30 seconds.
func (p *Presence) Refresh(ctx context.Context, r *presencev1.RefreshRequest) error {
	return tell(ctx, p.service, once, p.api.Refresh, r)
}

func (p *Presence) Watch(ctx context.Context, r *presencev1.WatchRequest) (*presencev1.WatchResponse, error) {
	return ask(ctx, p.service, p.api.Watch, r)
}

func (p *Presence) Unwatch(ctx context.Context, r *presencev1.UnwatchRequest) error {
	return tell(ctx, p.service, usual, p.api.Unwatch, r)
}

// Typing is tried once: the app repeats it every 5 seconds.
func (p *Presence) Typing(ctx context.Context, r *presencev1.TypingRequest) error {
	return tell(ctx, p.service, once, p.api.Typing, r)
}

// Call calls the Call service.
type Call struct {
	service
	api callv1.CallServiceClient
}

// NewCall makes the client. target is like dns:///call:9090.
func NewCall(target string, setBreaker func(string, bool), opts ...grpc.DialOption) (*Call, error) {
	s, err := newService("call", target, setBreaker, opts)
	if err != nil {
		return nil, err
	}
	return &Call{s, callv1.NewCallServiceClient(s.conn)}, nil
}

func (c *Call) Start(ctx context.Context, r *callv1.StartRequest) (*callv1.StartResponse, error) {
	return ask(ctx, c.service, c.api.Start, r)
}

func (c *Call) ReportRinging(ctx context.Context, r *callv1.ReportRingingRequest) error {
	return tell(ctx, c.service, usual, c.api.ReportRinging, r)
}

func (c *Call) Accept(ctx context.Context, r *callv1.AcceptRequest) (*callv1.AcceptResponse, error) {
	return ask(ctx, c.service, c.api.Accept, r)
}

func (c *Call) Decline(ctx context.Context, r *callv1.DeclineRequest) error {
	return tell(ctx, c.service, usual, c.api.Decline, r)
}

func (c *Call) Hangup(ctx context.Context, r *callv1.HangupRequest) error {
	return tell(ctx, c.service, usual, c.api.Hangup, r)
}

func (c *Call) Signal(ctx context.Context, r *callv1.SignalRequest) (*callv1.SignalResponse, error) {
	return ask(ctx, c.service, c.api.Signal, r)
}

func (c *Call) Join(ctx context.Context, r *callv1.JoinRequest) (*callv1.JoinResponse, error) {
	return ask(ctx, c.service, c.api.Join, r)
}

// Peers calls the other Connection servers, each by its own address.
type Peers struct{ pool *pool }

// NewPeers makes the client.
func NewPeers(setBreaker func(string, bool), opts ...grpc.DialOption) *Peers {
	return &Peers{newPool(opts, func(open bool) { setBreaker("connection", open) })}
}

// Close closes all connections to other servers.
func (p *Peers) Close() { p.pool.close() }

func (p *Peers) do(ctx context.Context, server string, l limits, call func(context.Context, connectionv1.ConnectionServiceClient) error) error {
	to, err := p.pool.get(server)
	if err != nil {
		return err
	}
	return service{to.conn, to.guard}.do(ctx, l, func(ctx context.Context) error {
		return call(ctx, connectionv1.NewConnectionServiceClient(to.conn))
	})
}

func (p *Peers) Push(ctx context.Context, server string, r *connectionv1.PushRequest) (result connectionv1.PushResult, err error) {
	err = p.do(ctx, server, once, func(ctx context.Context, api connectionv1.ConnectionServiceClient) error {
		resp, err := api.Push(ctx, r)
		result = resp.GetResult()
		return err
	})
	return result, err
}

func (p *Peers) CloseDevice(ctx context.Context, server string, r *connectionv1.CloseDeviceRequest) error {
	return p.do(ctx, server, usual, func(ctx context.Context, api connectionv1.ConnectionServiceClient) error {
		_, err := api.CloseDevice(ctx, r)
		return err
	})
}
