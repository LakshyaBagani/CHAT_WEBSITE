package grpcapi_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/frame"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/grpcapi"
)

type server struct {
	err     error
	panics  bool
	targets []connection.Target
	closed  []connection.CloseReason
	conn    *connection.ConnID
}

func (s *server) Push(connection.DeviceID, connection.ConnID, *connectionv1.ServerEvent) (connectionv1.PushResult, error) {
	if s.panics {
		panic("private words")
	}
	return connectionv1.PushResult_PUSH_RESULT_QUEUED, s.err
}

func (s *server) Send(_ context.Context, targets []connection.Target, _ *connectionv1.ServerEvent) ([]connection.Route, error) {
	s.targets = targets
	return []connection.Route{{User: targets[0].User, Device: connection.DeviceID(uuid.New())}}, s.err
}

func (s *server) CloseDevice(_ connection.DeviceID, conn *connection.ConnID, reason connection.CloseReason) {
	s.closed, s.conn = append(s.closed, reason), conn
}

func dial(t *testing.T, s *server, log *slog.Logger) connectionv1.ConnectionServiceClient {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	g := grpc.NewServer(grpc.ChainUnaryInterceptor(grpcapi.Recover(log)))
	grpcapi.Register(g, s)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = g.Serve(listener)
	}()
	conn, err := grpc.NewClient("passthrough:///x", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(); g.Stop(); <-done })
	return connectionv1.NewConnectionServiceClient(conn)
}

func TestRequestsAreChecked(t *testing.T) {
	t.Parallel()
	s := &server{}
	c := dial(t, s, slog.New(slog.DiscardHandler))
	id := uuid.NewString()
	many := make([]*connectionv1.Target, 1025)
	for i := range many {
		many[i] = &connectionv1.Target{UserId: id}
	}
	push := func(r *connectionv1.PushRequest) error { _, err := c.Push(t.Context(), r); return err }
	send := func(ts ...*connectionv1.Target) error {
		_, err := c.Send(t.Context(), &connectionv1.SendRequest{Targets: ts})
		return err
	}
	closeDevice := func(r *connectionv1.CloseDeviceRequest) error { _, err := c.CloseDevice(t.Context(), r); return err }
	logout := connectionv1.CloseReason_CLOSE_REASON_LOGGED_OUT
	for name, tt := range map[string]struct {
		err  error
		want codes.Code
	}{
		"push":                    {push(&connectionv1.PushRequest{DeviceId: id, ConnId: id}), codes.OK},
		"push without connection": {push(&connectionv1.PushRequest{DeviceId: id}), codes.InvalidArgument},
		"push without device":     {push(&connectionv1.PushRequest{ConnId: id}), codes.InvalidArgument},
		"send":                    {send(many[:1024]...), codes.OK},
		"send to too many":        {send(many...), codes.InvalidArgument},
		"send without user":       {send(&connectionv1.Target{DeviceId: id}), codes.InvalidArgument},
		"send, bad exception":     {send(&connectionv1.Target{UserId: id, ExceptDeviceId: "x"}), codes.InvalidArgument},
		"close":                   {closeDevice(&connectionv1.CloseDeviceRequest{DeviceId: id, Reason: logout}), codes.OK},
		"close without reason":    {closeDevice(&connectionv1.CloseDeviceRequest{DeviceId: id}), codes.InvalidArgument},
		"close, bad connection":   {closeDevice(&connectionv1.CloseDeviceRequest{DeviceId: id, ConnId: "x", Reason: logout}), codes.InvalidArgument},
	} {
		if status.Code(tt.err) != tt.want {
			t.Errorf("%s: %v, want %v", name, tt.err, tt.want)
		}
	}
	if len(s.closed) != 1 || s.closed[0] != connection.LoggedOut || s.conn != nil {
		t.Errorf("closed %v, connection %v", s.closed, s.conn)
	}
}

func TestErrorsAndPanics(t *testing.T) {
	t.Parallel()
	var log strings.Builder
	s := &server{}
	c := dial(t, s, slog.New(slog.NewTextHandler(&log, nil)))
	req := &connectionv1.PushRequest{DeviceId: uuid.NewString(), ConnId: uuid.NewString()}
	s.err = fmt.Errorf("push: %w: secret", frame.ErrInvalid)
	if _, err := c.Push(t.Context(), req); status.Code(err) != codes.InvalidArgument || strings.Contains(err.Error(), "secret") {
		t.Errorf("error %v", err)
	}
	s.err = errors.New("redis is down")
	if _, err := c.Send(t.Context(), &connectionv1.SendRequest{Targets: []*connectionv1.Target{{UserId: uuid.NewString()}}}); status.Code(err) != codes.Unavailable {
		t.Errorf("error %v", err)
	}
	s.panics = true
	if _, err := c.Push(t.Context(), req); status.Code(err) != codes.Internal {
		t.Errorf("error %v", err)
	}
	if !strings.Contains(log.String(), "panic in a call") || strings.Contains(log.String(), "private words") {
		t.Errorf("log %s", &log)
	}
}
