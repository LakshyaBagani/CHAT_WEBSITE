package connection

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/frame"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const (
	// MessageBurst is how many messages may come at once.
	MessageBurst = 20

	ackEvery          = 200 * time.Millisecond
	attachFirstWait   = 200 * time.Millisecond
	attachMaxWait     = 5 * time.Second
	attachSpread      = 2 * time.Second
	unknownDeviceWait = 30 * time.Second
	ackLimit          = 2 * time.Second
)

// chatState belongs to the goroutine of the chat lane.
type chatState struct {
	saved int64 // highest log seq that the app has saved

	attach       *time.Timer // next try to attach
	attachWait   time.Duration
	attachFailed bool
	unknownSince time.Time         // Chat has answered NOT_FOUND since then
	master       shardroute.Master // the one that attach is meant for

	ack        *time.Timer // set while ackWaiting
	ackWaiting bool
	ackSent    time.Time

	spare *rate.Limiter // used while Redis does not answer
}

// chatLane handles msg.*, log.* and chat.* in order. It also keeps the device
// attached to Chat, because its position in the log comes from here.
func (s *Server) chatLane(ctx context.Context, c *Conn, savedSeq int64) error {
	st := &chatState{
		saved:  savedSeq,
		attach: time.NewTimer(0),
		ack:    time.NewTimer(time.Hour),
		spare:  rate.NewLimiter(rate.Every(time.Minute/time.Duration(s.cfg.MessagesPerMinute)), MessageBurst),
	}
	st.ack.Stop()
	defer st.attach.Stop()
	defer st.ack.Stop()
	st.master, _ = s.Masters.MasterOf(c.who.User)

	for {
		// Taken before the look at the master, so that no change is missed.
		changed := s.Masters.Changed()
		if m, ok := s.Masters.MasterOf(c.who.User); ok && m != st.master {
			st.master = m
			st.attachSoon()
		}
		select {
		case <-ctx.Done():
			s.lastAck(ctx, c, st)
			return nil
		case <-changed:
		case <-c.reattach:
			st.attachSoon()
		case <-st.attach.C:
			if err := s.tryAttach(ctx, c, st); err != nil {
				return err
			}
		case <-st.ack.C:
			s.sendAck(ctx, c, st)
		case in := <-c.chat:
			s.handle(ctx, c, in, s.chatHandler(in.Type, st))
		}
	}
}

// attachSoon plans a try at a random moment, because many devices do the same.
func (st *chatState) attachSoon() {
	st.attachWait = 0
	st.attach.Reset(rand.N(attachSpread))
}

// tryAttach tells Chat where the device is. An error ends the connection.
func (s *Server) tryAttach(ctx context.Context, c *Conn, st *chatState) error {
	err := s.Chat.Attach(ctx, &chatv1.AttachRequest{
		UserId: c.who.User.String(), DeviceId: c.who.Device.String(), SavedSeq: st.saved,
		Route: &chatv1.Route{Server: s.cfg.Advertise, ConnId: c.id.String()},
	})
	if ctx.Err() != nil {
		return nil
	}
	if err == nil {
		if st.attachFailed {
			s.log.InfoContext(ctx, "attached to Chat after failures")
		}
		st.attachFailed, st.attachWait, st.unknownSince = false, 0, time.Time{}
		return nil
	}

	s.metrics.attachFailed.Inc()
	code := status.Code(err)
	if !st.attachFailed {
		st.attachFailed = true
		s.log.WarnContext(ctx, "cannot attach to Chat, trying again", "code", code)
	}
	switch code {
	case codes.PermissionDenied:
		return errLoggedOut
	case codes.NotFound:
		// User saves a device before Chat knows it, so this can pass.
		if st.unknownSince.IsZero() {
			st.unknownSince = time.Now()
		}
		if time.Since(st.unknownSince) >= unknownDeviceWait {
			return errLoggedOut
		}
	}
	st.attachWait = min(max(2*st.attachWait, attachFirstWait), attachMaxWait)
	st.attach.Reset(st.attachWait/2 + rand.N(st.attachWait/2+1))
	return nil
}

func (s *Server) chatHandler(t frame.Type, st *chatState) func(context.Context, *Conn, frame.In) (frame.Out, error) {
	switch t {
	case frame.MsgSend:
		return func(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
			return s.sendMessage(ctx, c, in, st.spare)
		}
	case frame.LogAck:
		return func(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
			return frame.Out{}, s.noteAck(ctx, c, in, st)
		}
	case frame.ChatRead:
		return s.markRead
	case frame.ChatDelete:
		return s.deleteChat
	}
	return notHandled
}

// notHandled is for a frame that was put into a lane that does not know it.
func notHandled(context.Context, *Conn, frame.In) (frame.Out, error) {
	return frame.Out{}, status.Error(codes.Unimplemented, "frame without a handler")
}

func (s *Server) sendMessage(ctx context.Context, c *Conn, in frame.In, spare *rate.Limiter) (frame.Out, error) {
	req, err := in.Send()
	if errors.Is(err, frame.ErrInvalid) {
		// Final for the app: it takes the message out of its queue.
		return frame.NewSendResult(in.ID, &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_INVALID}), nil
	}
	if err != nil {
		return frame.Out{}, err
	}
	if wait := s.overLimit(ctx, c, spare); wait > 0 {
		s.metrics.rateLimited.Inc()
		return frame.NewError(in.ID, frame.RateLimited, wait), nil
	}
	req.Sender = &chatv1.Sender{UserId: c.who.User.String(), DeviceId: c.who.Device.String()}
	resp, err := s.Chat.Send(ctx, req)
	if err != nil {
		return frame.Out{}, err
	}
	return frame.NewSendResult(in.ID, resp), nil
}

// overLimit counts one message and returns how long to wait, or 0. Without
// Redis each connection has its own limit: this stops spam and is no access
// check, so it fails open.
func (s *Server) overLimit(ctx context.Context, c *Conn, spare *rate.Limiter) time.Duration {
	wait, err := s.Limiter.Take(ctx, c.who.User)
	if err == nil {
		return wait
	}
	now := time.Now()
	r := spare.ReserveN(now, 1)
	wait = r.DelayFrom(now)
	if wait > 0 {
		r.CancelAt(now)
	}
	return wait
}

// noteAck passes the highest number on, at most every 200 ms.
func (s *Server) noteAck(ctx context.Context, c *Conn, in frame.In, st *chatState) error {
	seq, err := in.LogAck()
	if err != nil {
		return err
	}
	// A number that is not new is passed on too: the app repeats it when Chat
	// has sent the entries again, because the first ack was lost.
	st.saved = max(st.saved, seq)
	if st.ackWaiting {
		return nil
	}
	if wait := ackEvery - time.Since(st.ackSent); wait > 0 {
		st.ackWaiting = true
		st.ack.Reset(wait)
		return nil
	}
	s.sendAck(ctx, c, st)
	return nil
}

// sendAck is tried once. If it fails, Chat sends the entries again and the app
// confirms them again. The end of the connection does not stop it: an app often says
// goodbye right after its last ack, and nobody would repeat that one.
func (s *Server) sendAck(ctx context.Context, c *Conn, st *chatState) {
	st.ackWaiting, st.ackSent = false, time.Now()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ackLimit)
	defer cancel()
	err := s.Chat.AckLog(ctx, &chatv1.AckLogRequest{
		UserId: c.who.User.String(), DeviceId: c.who.Device.String(), Seq: st.saved, ConnId: c.id.String(),
	})
	if err != nil {
		s.log.DebugContext(ctx, "cannot pass on an ack", "code", status.Code(err))
	}
}

// lastAck passes on what the app had saved when its connection ended. Otherwise the
// senders would see no second tick until the app comes back.
func (s *Server) lastAck(ctx context.Context, c *Conn, st *chatState) {
	for more := true; more; {
		select {
		case in := <-c.chat:
			if seq, err := in.LogAck(); in.Type == frame.LogAck && err == nil && seq > st.saved {
				st.saved, st.ackWaiting = seq, true
			}
		default:
			more = false
		}
	}
	if st.ackWaiting {
		s.sendAck(ctx, c, st)
	}
}

func (s *Server) markRead(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	req, err := in.MarkRead()
	if err != nil {
		return frame.Out{}, err
	}
	req.UserId, req.DeviceId = c.who.User.String(), c.who.Device.String()
	return frame.NewOK(in.ID), s.Chat.MarkRead(ctx, req)
}

func (s *Server) deleteChat(ctx context.Context, c *Conn, in frame.In) (frame.Out, error) {
	req, err := in.DeleteChat()
	if err != nil {
		return frame.Out{}, err
	}
	req.UserId, req.DeviceId = c.who.User.String(), c.who.Device.String()
	return frame.NewOK(in.ID), s.Chat.DeleteChat(ctx, req)
}
