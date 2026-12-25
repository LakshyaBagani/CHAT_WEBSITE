// Package grpcapi serves CallService to Connection.
package grpcapi

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// Service has the rules: a *call.Service.
type Service interface {
	Start(ctx context.Context, caller call.Device, id call.ID, chat call.Chat, video bool) (call.Started, error)
	ReportRinging(ctx context.Context, who call.Device, id call.ID) error
	Accept(ctx context.Context, who call.Device, id call.ID) (call.Joined, error)
	Decline(ctx context.Context, who call.Device, id call.ID, busy bool) error
	Hangup(ctx context.Context, who call.Device, id call.ID) error
	Signal(ctx context.Context, from call.Device, id call.ID, payload []byte) (call.Result, error)
	Join(ctx context.Context, who call.Device, id call.ID) (call.Joined, error)
}

// Register adds the service to a gRPC server.
func Register(r grpc.ServiceRegistrar, s Service, log *slog.Logger) {
	callv1.RegisterCallServiceServer(r, &api{service: s, log: log})
}

type api struct {
	callv1.UnimplementedCallServiceServer
	service Service
	log     *slog.Logger
}

func (a *api) Start(ctx context.Context, r *callv1.StartRequest) (*callv1.StartResponse, error) {
	ctx, who, id, err := read(ctx, r.GetCaller(), r.GetCallId())
	if err != nil {
		return nil, err
	}
	if uuid.UUID(id).Version() != 7 {
		return nil, status.Error(codes.InvalidArgument, "call_id is not a UUIDv7")
	}
	chat, err := chatOf(r.GetChat())
	if err != nil {
		return nil, err
	}
	started, err := a.service.Start(ctx, who, id, chat, r.GetVideo())
	if err != nil {
		return nil, a.statusOf(ctx, err)
	}
	resp := &callv1.StartResponse{Result: results[started.Result], CallId: started.Call.String(), Access: accessOf(started.Access)}
	if !started.RingUntil.IsZero() {
		resp.RingUntilMs = started.RingUntil.UnixMilli()
	}
	return resp, nil
}

func (a *api) ReportRinging(ctx context.Context, r *callv1.ReportRingingRequest) (*callv1.ReportRingingResponse, error) {
	ctx, who, id, err := read(ctx, r.GetDevice(), r.GetCallId())
	if err != nil {
		return nil, err
	}
	if err := a.service.ReportRinging(ctx, who, id); err != nil {
		return nil, a.statusOf(ctx, err)
	}
	return &callv1.ReportRingingResponse{}, nil
}

func (a *api) Accept(ctx context.Context, r *callv1.AcceptRequest) (*callv1.AcceptResponse, error) {
	ctx, who, id, err := read(ctx, r.GetDevice(), r.GetCallId())
	if err != nil {
		return nil, err
	}
	joined, err := a.service.Accept(ctx, who, id)
	if err != nil {
		return nil, a.statusOf(ctx, err)
	}
	resp := &callv1.AcceptResponse{Result: results[joined.Result], Access: accessOf(joined.Access)}
	if joined.Peer != nil {
		resp.Peer = &callv1.Device{UserId: joined.Peer.User.String(), DeviceId: joined.Peer.ID.String()}
	}
	return resp, nil
}

func (a *api) Decline(ctx context.Context, r *callv1.DeclineRequest) (*callv1.DeclineResponse, error) {
	ctx, who, id, err := read(ctx, r.GetDevice(), r.GetCallId())
	if err != nil {
		return nil, err
	}
	if err := a.service.Decline(ctx, who, id, r.GetBusy()); err != nil {
		return nil, a.statusOf(ctx, err)
	}
	return &callv1.DeclineResponse{}, nil
}

func (a *api) Hangup(ctx context.Context, r *callv1.HangupRequest) (*callv1.HangupResponse, error) {
	ctx, who, id, err := read(ctx, r.GetDevice(), r.GetCallId())
	if err != nil {
		return nil, err
	}
	if err := a.service.Hangup(ctx, who, id); err != nil {
		return nil, a.statusOf(ctx, err)
	}
	return &callv1.HangupResponse{}, nil
}

func (a *api) Signal(ctx context.Context, r *callv1.SignalRequest) (*callv1.SignalResponse, error) {
	ctx, from, id, err := read(ctx, r.GetFrom(), r.GetCallId())
	if err != nil {
		return nil, err
	}
	result, err := a.service.Signal(ctx, from, id, r.GetPayload())
	if err != nil {
		return nil, a.statusOf(ctx, err)
	}
	return &callv1.SignalResponse{Result: results[result]}, nil
}

func (a *api) Join(ctx context.Context, r *callv1.JoinRequest) (*callv1.JoinResponse, error) {
	ctx, who, id, err := read(ctx, r.GetDevice(), r.GetCallId())
	if err != nil {
		return nil, err
	}
	joined, err := a.service.Join(ctx, who, id)
	if err != nil {
		return nil, a.statusOf(ctx, err)
	}
	return &callv1.JoinResponse{Result: results[joined.Result], Access: accessOf(joined.Access)}, nil
}

var results = map[call.Result]callv1.CallResult{
	call.OK:                callv1.CallResult_CALL_RESULT_OK,
	call.AnsweredElsewhere: callv1.CallResult_CALL_RESULT_ANSWERED_ELSEWHERE,
	call.Ended:             callv1.CallResult_CALL_RESULT_ENDED,
	call.Full:              callv1.CallResult_CALL_RESULT_FULL,
	call.NotAllowed:        callv1.CallResult_CALL_RESULT_NOT_ALLOWED,
	call.AlreadyRunning:    callv1.CallResult_CALL_RESULT_ALREADY_RUNNING,
}

func accessOf(a *call.Access) *callv1.Access {
	switch {
	case a == nil:
		return nil
	case a.ICE != nil:
		return &callv1.Access{Access: &callv1.Access_Ice{Ice: &callv1.IceAccess{
			Servers: []*callv1.IceServer{{
				Urls: a.ICE.URLs, Username: a.ICE.Username, Credential: a.ICE.Credential.Reveal(),
			}},
			ExpiresAtMs: a.ICE.Expires.UnixMilli(),
		}}}
	}
	return &callv1.Access{Access: &callv1.Access_Livekit{Livekit: &callv1.LiveKitAccess{
		Url: a.LiveKit.URL, Token: a.LiveKit.Token.Reveal(),
	}}}
}

// read parses what every request has, and puts it into the logs.
func read(ctx context.Context, d *callv1.Device, callID string) (context.Context, call.Device, call.ID, error) {
	user, err := parse[call.UserID](d.GetUserId(), "user_id")
	if err != nil {
		return ctx, call.Device{}, call.ID{}, err
	}
	device, err := parse[call.DeviceID](d.GetDeviceId(), "device_id")
	if err != nil {
		return ctx, call.Device{}, call.ID{}, err
	}
	id, err := parse[call.ID](callID, "call_id")
	if err != nil {
		return ctx, call.Device{}, call.ID{}, err
	}
	ctx = logging.With(ctx, slog.Any(logging.KeyUserID, user), slog.Any(logging.KeyDeviceID, device))
	return ctx, call.Device{User: user, ID: device}, id, nil
}

func chatOf(r *commonv1.ChatRef) (call.Chat, error) {
	switch r.GetKind() {
	case commonv1.ChatKind_CHAT_KIND_DIRECT:
		id, err := parse[call.UserID](r.GetId(), "chat.id")
		return call.Chat{Kind: call.Direct, Person: id}, err
	case commonv1.ChatKind_CHAT_KIND_GROUP:
		id, err := parse[call.GroupID](r.GetId(), "chat.id")
		return call.Chat{Kind: call.Group, Group: id}, err
	}
	return call.Chat{}, status.Error(codes.InvalidArgument, "chat.kind is not valid")
}

// parse never repeats the text, which could be anything.
func parse[ID ~[16]byte](text, field string) (ID, error) {
	id, err := uuid.Parse(text)
	if err != nil {
		return ID{}, status.Errorf(codes.InvalidArgument, "%s is not a UUID", field)
	}
	return ID(id), nil
}

// statusOf hides the text of errors from the caller. What is not known here is
// temporary, and is logged.
func (a *api) statusOf(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, call.ErrNotFound):
		return status.Error(codes.NotFound, "no such call")
	case errors.Is(err, call.ErrNotAllowed):
		return status.Error(codes.PermissionDenied, "not in this call")
	case errors.Is(err, call.ErrNotReached):
		// Not Unavailable: this service works, and must not be cut off.
		return status.Error(codes.ResourceExhausted, "the other device is not connected, try again")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	}
	a.log.WarnContext(ctx, "cannot handle a request", "err", err)
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "no time left")
	}
	return status.Error(codes.Unavailable, "try again")
}

// Recover keeps a bug in one request from ending the server.
func Recover(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (_ any, err error) {
		defer func() {
			if v := recover(); v != nil {
				// Not the value: it could hold anything.
				log.ErrorContext(ctx, "panic in a request", "method", info.FullMethod, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return next(ctx, req)
	}
}
