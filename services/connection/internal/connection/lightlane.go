package connection

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/frame"
)

// lightLane handles presence, typing, calls and new access tokens.
func (s *Server) lightLane(ctx context.Context, c *Conn) error {
	if open, _, _ := c.presence(); open { // said in hello
		if err := s.Presence.SetAppState(ctx, s.appState(c, true)); err != nil && ctx.Err() == nil {
			// The refresh repeats it.
			s.log.DebugContext(ctx, "cannot report the open app", "code", status.Code(err))
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case in := <-c.light:
			s.handle(ctx, c, in, s.lightHandler(in.Type))
		}
	}
}

func (s *Server) lightHandler(t frame.Type) func(context.Context, *Conn, frame.In) (frame.Out, error) {
	switch t {
	case frame.AuthRefresh:
		return s.refreshToken
	case frame.AppState:
		return s.changeAppState
	case frame.PresenceWatch:
		return s.watch
	case frame.PresenceUnwatch:
		return s.unwatch
	case frame.Typing:
		return s.typing
	case frame.CallStart:
		return s.startCall
	case frame.CallRinging:
		return s.reportRinging
	case frame.CallAccept:
		return s.acceptCall
	case frame.CallDecline:
		return s.declineCall
	case frame.CallHangup:
		return s.hangUp
	case frame.CallSignal:
		return s.signal
	case frame.CallJoin:
		return s.joinCall
	}
	return notHandled
}

// refreshToken makes the connection last as long as a newer token. The gateway
// has not seen this token, so it is checked here.
func (s *Server) refreshToken(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	token, err := in.AccessToken()
	if err != nil {
		return frame.Out{}, err
	}
	who, err := s.Tokens.Verify(ctx, token)
	if err != nil {
		if !errors.Is(err, ErrBadToken) && ctx.Err() == nil {
			// Connections end when their tokens cannot be renewed.
			s.log.WarnContext(ctx, "cannot load the keys for tokens", "err", err)
		}
		return frame.Out{}, err
	}
	if who.User != c.who.User || who.Device != c.who.Device {
		return frame.Out{}, ErrBadToken
	}
	c.expiry.Store(who.Expires.UnixMilli())
	return frame.NewOK(in.ID), nil
}

func (s *Server) appState(c *Conn, open bool) *presencev1.SetAppStateRequest {
	return &presencev1.SetAppStateRequest{
		UserId: c.who.User.String(), DeviceId: c.who.Device.String(), ConnId: c.id.String(), Open: open,
	}
}

func (s *Server) changeAppState(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	open, err := in.Open()
	if err != nil {
		return frame.Out{}, err
	}
	c.setAppOpen(open)
	if err := s.Presence.SetAppState(ctx, s.appState(c, open)); err != nil {
		return frame.Out{}, err
	}
	if !open {
		c.closeAnnounced()
	}
	return frame.NewOK(in.ID), nil
}

func (s *Server) watch(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	chat, err := in.Chat()
	if err != nil {
		return frame.Out{}, err
	}
	resp, err := s.Presence.Watch(ctx, &presencev1.WatchRequest{
		UserId: c.who.User.String(), DeviceId: c.who.Device.String(), Chat: chat,
	})
	if err != nil {
		return frame.Out{}, err
	}
	if !resp.GetAllowed() {
		chat = nil
	}
	c.setWatching(chat)
	return frame.NewPresenceWatching(in.ID, resp.GetAllowed(), resp.GetCurrent()), nil
}

func (s *Server) unwatch(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	c.setWatching(nil)
	return frame.NewOK(in.ID), s.Presence.Unwatch(ctx, &presencev1.UnwatchRequest{
		UserId: c.who.User.String(), DeviceId: c.who.Device.String(),
	})
}

func (s *Server) typing(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	chat, kind, err := in.Typing()
	if err != nil {
		return frame.Out{}, err
	}
	return frame.Out{}, s.Presence.Typing(ctx, &presencev1.TypingRequest{
		UserId: c.who.User.String(), DeviceId: c.who.Device.String(), Chat: chat, Kind: kind,
	})
}

func caller(c *Conn) *callv1.Device {
	return &callv1.Device{UserId: c.who.User.String(), DeviceId: c.who.Device.String()}
}

func (s *Server) startCall(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	req, err := in.StartCall()
	if err != nil {
		return frame.Out{}, err
	}
	req.Caller = caller(c)
	resp, err := s.Call.Start(ctx, req)
	if err != nil {
		return frame.Out{}, err
	}
	return frame.NewCallStarted(in.ID, resp), nil
}

func (s *Server) reportRinging(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	id, err := in.CallID()
	if err != nil {
		return frame.Out{}, err
	}
	return frame.Out{}, s.Call.ReportRinging(ctx, &callv1.ReportRingingRequest{Device: caller(c), CallId: id})
}

func (s *Server) acceptCall(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	id, err := in.CallID()
	if err != nil {
		return frame.Out{}, err
	}
	resp, err := s.Call.Accept(ctx, &callv1.AcceptRequest{Device: caller(c), CallId: id})
	if err != nil {
		return frame.Out{}, err
	}
	return frame.NewCallJoined(in.ID, resp.GetResult(), resp.GetAccess(), resp.GetPeer()), nil
}

func (s *Server) joinCall(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	id, err := in.CallID()
	if err != nil {
		return frame.Out{}, err
	}
	resp, err := s.Call.Join(ctx, &callv1.JoinRequest{Device: caller(c), CallId: id})
	if err != nil {
		return frame.Out{}, err
	}
	return frame.NewCallJoined(in.ID, resp.GetResult(), resp.GetAccess(), nil), nil
}

func (s *Server) declineCall(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	id, busy, err := in.DeclineCall()
	if err != nil {
		return frame.Out{}, err
	}
	return frame.NewOK(in.ID), s.Call.Decline(ctx, &callv1.DeclineRequest{Device: caller(c), CallId: id, Busy: busy})
}

func (s *Server) hangUp(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	id, err := in.CallID()
	if err != nil {
		return frame.Out{}, err
	}
	return frame.NewOK(in.ID), s.Call.Hangup(ctx, &callv1.HangupRequest{Device: caller(c), CallId: id})
}

func (s *Server) signal(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	id, payload, err := in.Signal()
	if err != nil {
		return frame.Out{}, err
	}
	resp, err := s.Call.Signal(ctx, &callv1.SignalRequest{From: caller(c), CallId: id, Payload: payload})
	if err != nil {
		return frame.Out{}, err
	}
	switch resp.GetResult() {
	case callv1.CallResult_CALL_RESULT_OK:
		return frame.NewOK(in.ID), nil
	case callv1.CallResult_CALL_RESULT_ENDED:
		return frame.Out{}, status.Error(codes.NotFound, "the call has ended")
	}
	return frame.Out{}, status.Error(codes.PermissionDenied, "not in this call")
}
