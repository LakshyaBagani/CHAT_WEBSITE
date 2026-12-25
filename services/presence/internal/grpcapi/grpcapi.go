// Package grpcapi serves PresenceService to Connection.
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

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
)

const maxDevices = 500

// Service has the rules: a *presence.Service.
type Service interface {
	SetAppState(ctx context.Context, d presence.Device, c presence.ConnID, open bool) error
	Refresh(ctx context.Context, ds []presence.DeviceState) error
	Watch(ctx context.Context, d presence.Device, c presence.Chat) (allowed bool, current *presence.State, err error)
	Unwatch(ctx context.Context, d presence.Device) error
	Typing(ctx context.Context, d presence.Device, c presence.Chat, k connectionv1.TypingKind)
}

// Register adds the service to a gRPC server.
func Register(r grpc.ServiceRegistrar, s Service) {
	presencev1.RegisterPresenceServiceServer(r, &api{service: s})
}

type api struct {
	presencev1.UnimplementedPresenceServiceServer
	service Service
}

func (a *api) SetAppState(ctx context.Context, r *presencev1.SetAppStateRequest) (*presencev1.SetAppStateResponse, error) {
	d, err := deviceOf(r)
	if err != nil {
		return nil, err
	}
	conn, err := parse[presence.ConnID](r.GetConnId(), "conn_id")
	if err != nil {
		return nil, err
	}
	if err := a.service.SetAppState(ctx, d, conn, r.GetOpen()); err != nil {
		return nil, statusOf(err)
	}
	return &presencev1.SetAppStateResponse{}, nil
}

func (a *api) Refresh(ctx context.Context, r *presencev1.RefreshRequest) (*presencev1.RefreshResponse, error) {
	if len(r.GetDevices()) > maxDevices {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d devices", maxDevices)
	}
	ds := make([]presence.DeviceState, len(r.GetDevices()))
	for i, p := range r.GetDevices() {
		d, err := deviceOf(p)
		if err != nil {
			return nil, err
		}
		conn, err := parse[presence.ConnID](p.GetConnId(), "conn_id")
		if err != nil {
			return nil, err
		}
		ds[i] = presence.DeviceState{Device: d, Conn: conn, Open: p.GetOpen()}
		if p.GetWatching() == nil {
			continue
		}
		if ds[i].Watching, err = chatOf(p.GetWatching()); err != nil {
			return nil, err
		}
	}
	if err := a.service.Refresh(ctx, ds); err != nil {
		return nil, statusOf(err)
	}
	return &presencev1.RefreshResponse{}, nil
}

func (a *api) Watch(ctx context.Context, r *presencev1.WatchRequest) (*presencev1.WatchResponse, error) {
	d, err := deviceOf(r)
	if err != nil {
		return nil, err
	}
	chat, err := chatOf(r.GetChat())
	if err != nil {
		return nil, err
	}
	allowed, current, err := a.service.Watch(ctx, d, chat)
	if err != nil {
		return nil, statusOf(err)
	}
	resp := &presencev1.WatchResponse{Allowed: allowed}
	if current != nil {
		resp.Current = current.Proto(chat.Person())
	}
	return resp, nil
}

func (a *api) Unwatch(ctx context.Context, r *presencev1.UnwatchRequest) (*presencev1.UnwatchResponse, error) {
	d, err := deviceOf(r)
	if err != nil {
		return nil, err
	}
	if err := a.service.Unwatch(ctx, d); err != nil {
		return nil, statusOf(err)
	}
	return &presencev1.UnwatchResponse{}, nil
}

func (a *api) Typing(ctx context.Context, r *presencev1.TypingRequest) (*presencev1.TypingResponse, error) {
	d, err := deviceOf(r)
	if err != nil {
		return nil, err
	}
	chat, err := chatOf(r.GetChat())
	if err != nil {
		return nil, err
	}
	switch r.GetKind() {
	case connectionv1.TypingKind_TYPING_KIND_STOPPED, connectionv1.TypingKind_TYPING_KIND_TEXT, connectionv1.TypingKind_TYPING_KIND_VOICE:
	default:
		return nil, status.Error(codes.InvalidArgument, "kind is not valid")
	}
	a.service.Typing(ctx, d, chat, r.GetKind())
	return &presencev1.TypingResponse{}, nil
}

// deviceOf reads the two ids that every request has.
func deviceOf(r interface {
	GetUserId() string
	GetDeviceId() string
}) (presence.Device, error) {
	user, err := parse[presence.UserID](r.GetUserId(), "user_id")
	if err != nil {
		return presence.Device{}, err
	}
	device, err := parse[presence.DeviceID](r.GetDeviceId(), "device_id")
	if err != nil {
		return presence.Device{}, err
	}
	return presence.Device{User: user, ID: device}, nil
}

func chatOf(r *commonv1.ChatRef) (presence.Chat, error) {
	switch r.GetKind() {
	case commonv1.ChatKind_CHAT_KIND_DIRECT:
		id, err := parse[presence.UserID](r.GetId(), "chat.id")
		return presence.DirectWith(id), err
	case commonv1.ChatKind_CHAT_KIND_GROUP:
		id, err := parse[presence.GroupID](r.GetId(), "chat.id")
		return presence.InGroup(id), err
	}
	return presence.Chat{}, status.Error(codes.InvalidArgument, "chat.kind is not valid")
}

// parse never repeats the text, which could be anything.
func parse[ID ~[16]byte](text, field string) (ID, error) {
	id, err := uuid.Parse(text)
	if err != nil {
		return ID{}, status.Errorf(codes.InvalidArgument, "%s is not a UUID", field)
	}
	return ID(id), nil
}

// statusOf hides the text of errors from the caller. All of them are temporary.
func statusOf(err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "no time left")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	}
	return status.Error(codes.Unavailable, "try again")
}

// Recover keeps a bug in one call from ending the server.
func Recover(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (_ any, err error) {
		defer func() {
			if v := recover(); v != nil {
				// Not the value: it could hold anything.
				log.ErrorContext(ctx, "panic in a call", "method", info.FullMethod, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return next(ctx, req)
	}
}
