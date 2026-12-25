package grpcapi_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/calltest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const private = "private-7f3k-not-for-logs"

type service struct {
	err  error
	who  call.Device
	chat call.Chat
	busy bool
	peer call.Device
}

func (s *service) Start(_ context.Context, who call.Device, id call.ID, chat call.Chat, _ bool) (call.Started, error) {
	s.who, s.chat = who, chat
	return call.Started{Result: call.OK, Call: id, RingUntil: time.UnixMilli(7), Access: &call.Access{
		ICE: &call.ICE{URLs: []string{"turn:x"}, Username: "name", Credential: logging.NewSecret(private), Expires: time.UnixMilli(5)}}}, s.err
}

func (s *service) ReportRinging(context.Context, call.Device, call.ID) error { return s.err }

func (s *service) Accept(context.Context, call.Device, call.ID) (call.Joined, error) {
	return call.Joined{Result: call.OK, Peer: &s.peer, Access: &call.Access{LiveKit: &call.LiveKit{URL: "ws://x", Token: logging.NewSecret(private)}}}, s.err
}

func (s *service) Decline(_ context.Context, _ call.Device, _ call.ID, busy bool) error {
	s.busy = busy
	return s.err
}

func (s *service) Hangup(context.Context, call.Device, call.ID) error { panic(private) }

func (s *service) Signal(context.Context, call.Device, call.ID, []byte) (call.Result, error) {
	return call.Ended, s.err
}

func (s *service) Join(context.Context, call.Device, call.ID) (call.Joined, error) {
	return call.Joined{Result: call.Full}, s.err
}

func TestAPI(t *testing.T) {
	t.Parallel()
	s, logs := &service{peer: calltest.NewDevice(calltest.NewUser())}, &bytes.Buffer{}
	log := logging.New(logs, logging.Options{})
	listener := bufconn.Listen(1 << 16)
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(grpcapi.Recover(log)))
	grpcapi.Register(server, s, log)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///x", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	api, ctx := callv1.NewCallServiceClient(conn), t.Context()
	who := calltest.NewDevice(calltest.NewUser())
	d, id := &callv1.Device{UserId: who.User.String(), DeviceId: who.ID.String()}, calltest.NewCall().String()
	other := calltest.NewUser()
	start := &callv1.StartRequest{Caller: d, CallId: id, Chat: &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: other.String()}}

	started, err := api.Start(ctx, start)
	if err != nil || started.GetResult() != callv1.CallResult_CALL_RESULT_OK || started.GetCallId() != id || started.GetRingUntilMs() != 7 ||
		started.GetAccess().GetIce().GetServers()[0].GetCredential() != private || started.GetAccess().GetIce().GetExpiresAtMs() != 5 {
		t.Errorf("start: %v, %v", started, err)
	}
	if s.who != who || s.chat != (call.Chat{Kind: call.Direct, Person: other}) {
		t.Errorf("started %+v", s)
	}
	joined, err := api.Accept(ctx, &callv1.AcceptRequest{Device: d, CallId: id})
	if err != nil || joined.GetPeer().GetDeviceId() != s.peer.ID.String() || joined.GetAccess().GetLivekit().GetToken() != private {
		t.Errorf("accept: %v, %v", joined, err)
	}
	if _, err := api.Decline(ctx, &callv1.DeclineRequest{Device: d, CallId: id, Busy: true}); err != nil || !s.busy {
		t.Errorf("decline: %v", err)
	}
	if r, err := api.Join(ctx, &callv1.JoinRequest{Device: d, CallId: id}); err != nil || r.GetResult() != callv1.CallResult_CALL_RESULT_FULL || r.GetAccess() != nil {
		t.Errorf("join: %v, %v", r, err)
	}
	if r, err := api.Signal(ctx, &callv1.SignalRequest{From: d, CallId: id}); err != nil || r.GetResult() != callv1.CallResult_CALL_RESULT_ENDED {
		t.Errorf("signal: %v, %v", r, err)
	}
	if _, err := api.Hangup(ctx, &callv1.HangupRequest{Device: d, CallId: id}); status.Code(err) != codes.Internal {
		t.Errorf("panic: %v", err)
	}

	for cause, want := range map[error]codes.Code{
		call.ErrNotFound:          codes.NotFound,
		call.ErrNotAllowed:        codes.PermissionDenied,
		call.ErrNotReached:        codes.ResourceExhausted, // Unavailable would stop all calls for a while
		context.DeadlineExceeded:  codes.DeadlineExceeded,
		errors.New("redis: away"): codes.Unavailable,
	} {
		s.err = cause
		if _, err := api.ReportRinging(ctx, &callv1.ReportRingingRequest{Device: d, CallId: id}); status.Code(err) != want || strings.Contains(err.Error(), "redis") {
			t.Errorf("%v: %v", cause, err)
		}
	}
	s.err = nil
	for name, r := range map[string]*callv1.StartRequest{
		"empty":       {},
		"device":      {Caller: &callv1.Device{UserId: d.UserId, DeviceId: private}, CallId: id, Chat: start.Chat},
		"call id":     {Caller: d, CallId: private, Chat: start.Chat},
		"not UUIDv7":  {Caller: d, CallId: uuid.NewString(), Chat: start.Chat},
		"kind":        {Caller: d, CallId: id, Chat: &commonv1.ChatRef{Id: other.String()}},
		"chat's id":   {Caller: d, CallId: id, Chat: &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_GROUP, Id: private}},
		"no chat ref": {Caller: d, CallId: id},
	} {
		if _, err := api.Start(ctx, r); status.Code(err) != codes.InvalidArgument || strings.Contains(err.Error(), private) {
			t.Errorf("%s: %v", name, err)
		}
	}
	server.Stop()
	<-done
	if logs.Len() == 0 || strings.Contains(logs.String(), private) {
		t.Errorf("logs: %s", logs)
	}
}
