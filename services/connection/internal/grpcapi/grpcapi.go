// Package grpcapi serves ConnectionService to the other services.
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

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/frame"
)

const maxTargets = 1024

// Server delivers events: a *connection.Server.
type Server interface {
	Push(device connection.DeviceID, conn connection.ConnID, e *connectionv1.ServerEvent) (connectionv1.PushResult, error)
	Send(ctx context.Context, targets []connection.Target, e *connectionv1.ServerEvent) ([]connection.Route, error)
	CloseDevice(device connection.DeviceID, conn *connection.ConnID, reason connection.CloseReason)
}

// Register adds the service to a gRPC server.
func Register(r grpc.ServiceRegistrar, s Server) {
	connectionv1.RegisterConnectionServiceServer(r, &api{server: s})
}

type api struct {
	connectionv1.UnimplementedConnectionServiceServer
	server Server
}

func (a *api) Push(_ context.Context, r *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
	device, err := parse[connection.DeviceID](r.GetDeviceId(), "device_id")
	if err != nil {
		return nil, err
	}
	conn, err := parse[connection.ConnID](r.GetConnId(), "conn_id")
	if err != nil {
		return nil, err
	}
	result, err := a.server.Push(device, conn, r.GetEvent())
	if err != nil {
		return nil, statusOf(err)
	}
	return &connectionv1.PushResponse{Result: result}, nil
}

func (a *api) Send(ctx context.Context, r *connectionv1.SendRequest) (*connectionv1.SendResponse, error) {
	if len(r.GetTargets()) > maxTargets {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d targets", maxTargets)
	}
	targets := make([]connection.Target, 0, len(r.GetTargets()))
	for _, t := range r.GetTargets() {
		user, err := parse[connection.UserID](t.GetUserId(), "user_id")
		if err != nil {
			return nil, err
		}
		target := connection.Target{User: user}
		if target.Device, err = parseOptional[connection.DeviceID](t.GetDeviceId(), "device_id"); err != nil {
			return nil, err
		}
		if target.Except, err = parseOptional[connection.DeviceID](t.GetExceptDeviceId(), "except_device_id"); err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	reached, err := a.server.Send(ctx, targets, r.GetEvent())
	if err != nil {
		return nil, statusOf(err)
	}
	resp := &connectionv1.SendResponse{}
	for _, d := range reached {
		resp.Reached = append(resp.Reached, &connectionv1.Target{UserId: d.User.String(), DeviceId: d.Device.String()})
	}
	return resp, nil
}

var reasons = map[connectionv1.CloseReason]connection.CloseReason{
	connectionv1.CloseReason_CLOSE_REASON_REPLACED:        connection.Replaced,
	connectionv1.CloseReason_CLOSE_REASON_LOGGED_OUT:      connection.LoggedOut,
	connectionv1.CloseReason_CLOSE_REASON_REMOVED:         connection.Removed,
	connectionv1.CloseReason_CLOSE_REASON_ACCOUNT_DELETED: connection.AccountDeleted,
}

func (a *api) CloseDevice(_ context.Context, r *connectionv1.CloseDeviceRequest) (*connectionv1.CloseDeviceResponse, error) {
	device, err := parse[connection.DeviceID](r.GetDeviceId(), "device_id")
	if err != nil {
		return nil, err
	}
	conn, err := parseOptional[connection.ConnID](r.GetConnId(), "conn_id")
	if err != nil {
		return nil, err
	}
	reason, ok := reasons[r.GetReason()]
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "reason is not valid")
	}
	a.server.CloseDevice(device, conn, reason)
	return &connectionv1.CloseDeviceResponse{}, nil
}

func parse[ID ~[16]byte](text, field string) (ID, error) {
	id, err := uuid.Parse(text)
	if err != nil {
		return ID{}, status.Errorf(codes.InvalidArgument, "%s is not a UUID", field)
	}
	return ID(id), nil
}

func parseOptional[ID ~[16]byte](text, field string) (*ID, error) {
	if text == "" {
		return nil, nil
	}
	id, err := parse[ID](text, field)
	if err != nil {
		return nil, err
	}
	return &id, nil
}

// statusOf hides the text of unexpected errors from the caller.
func statusOf(err error) error {
	switch {
	case errors.Is(err, frame.ErrInvalid):
		return status.Error(codes.InvalidArgument, "the event is not valid")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "no time left")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	}
	return status.Error(codes.Unavailable, "cannot look up the devices")
}

// Recover keeps a bug in one call from ending every connection of the server.
func Recover(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (_ any, err error) {
		defer func() {
			if v := recover(); v != nil {
				// Not the value: it could hold message text.
				log.ErrorContext(ctx, "panic in a call", "method", info.FullMethod, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return next(ctx, req)
	}
}
