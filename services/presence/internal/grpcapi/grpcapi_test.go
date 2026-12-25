package grpcapi_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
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

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
)

const private = "tok-9x2-private-words"

type service struct {
	err     error
	panics  bool
	current *presence.State
	devices []presence.DeviceState
	typed   int
}

func (s *service) SetAppState(context.Context, presence.Device, presence.ConnID, bool) error {
	if s.panics {
		panic(private)
	}
	return s.err
}

func (s *service) Refresh(_ context.Context, ds []presence.DeviceState) error {
	s.devices = ds
	return s.err
}

func (s *service) Watch(context.Context, presence.Device, presence.Chat) (bool, *presence.State, error) {
	return true, s.current, s.err
}
func (s *service) Unwatch(context.Context, presence.Device) error { return s.err }
func (s *service) Typing(context.Context, presence.Device, presence.Chat, connectionv1.TypingKind) {
	s.typed++
}

func dial(t *testing.T, s *service, log *slog.Logger) presencev1.PresenceServiceClient {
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
	t.Cleanup(func() {
		_ = conn.Close()
		g.Stop()
		<-done
	})
	return presencev1.NewPresenceServiceClient(conn)
}

func TestRequests(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	s := &service{}
	c := dial(t, s, slog.New(slog.NewJSONHandler(&logs, nil)))
	ctx, id := t.Context(), uuid.NewString()
	direct := &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: id}
	device := &presencev1.DevicePresence{UserId: id, DeviceId: id, ConnId: id, Open: true, Watching: direct}

	for name, call := range map[string]func() error{
		"user": func() error {
			_, err := c.SetAppState(ctx, &presencev1.SetAppStateRequest{UserId: private, DeviceId: id, ConnId: id})
			return err
		},
		"connection": func() error {
			_, err := c.SetAppState(ctx, &presencev1.SetAppStateRequest{UserId: id, DeviceId: id, ConnId: private})
			return err
		},
		"no chat": func() error {
			_, err := c.Watch(ctx, &presencev1.WatchRequest{UserId: id, DeviceId: id})
			return err
		},
		"kind of chat": func() error {
			_, err := c.Watch(ctx, &presencev1.WatchRequest{UserId: id, DeviceId: id, Chat: &commonv1.ChatRef{Kind: 9, Id: id}})
			return err
		},
		"device": func() error {
			_, err := c.Unwatch(ctx, &presencev1.UnwatchRequest{UserId: id, DeviceId: private})
			return err
		},
		"kind of typing": func() error {
			_, err := c.Typing(ctx, &presencev1.TypingRequest{UserId: id, DeviceId: id, Chat: direct})
			return err
		},
		"501 devices": func() error {
			req := &presencev1.RefreshRequest{}
			for range 501 {
				req.Devices = append(req.Devices, device)
			}
			_, err := c.Refresh(ctx, req)
			return err
		},
		"chat of a refresh": func() error {
			_, err := c.Refresh(ctx, &presencev1.RefreshRequest{Devices: []*presencev1.DevicePresence{
				{UserId: id, DeviceId: id, ConnId: id, Watching: &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_GROUP, Id: private}}}})
			return err
		},
	} {
		if err := call(); status.Code(err) != codes.InvalidArgument || strings.Contains(err.Error(), private) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if s.typed != 0 || s.devices != nil {
		t.Error("a bad request was handled")
	}

	if _, err := c.Refresh(ctx, &presencev1.RefreshRequest{Devices: []*presencev1.DevicePresence{device, {UserId: id, DeviceId: id, ConnId: id}}}); err != nil {
		t.Error(err)
	}
	if len(s.devices) != 2 || !s.devices[0].Open || s.devices[0].Watching != presence.DirectWith(presence.UserID(uuid.MustParse(id))) || s.devices[1].Watching.Kind != presence.NoChat {
		t.Errorf("devices %+v", s.devices)
	}
	if _, err := c.Typing(ctx, &presencev1.TypingRequest{UserId: id, DeviceId: id, Chat: direct, Kind: connectionv1.TypingKind_TYPING_KIND_VOICE}); err != nil || s.typed != 1 {
		t.Errorf("typing: %v", err)
	}
	watch := &presencev1.WatchRequest{UserId: id, DeviceId: id, Chat: direct}
	if resp, err := c.Watch(ctx, watch); err != nil || !resp.GetAllowed() || resp.Current != nil {
		t.Errorf("watch: %v, %v", resp, err)
	}
	s.current = &presence.State{LastSeen: time.UnixMilli(5)}
	if resp, err := c.Watch(ctx, watch); err != nil || resp.GetCurrent().GetLastSeenMs() != 5 || resp.GetCurrent().GetUserId() != id {
		t.Errorf("watch: %v, %v", resp, err)
	}

	for want, err := range map[codes.Code]error{
		codes.Unavailable: errors.New(private), codes.DeadlineExceeded: context.DeadlineExceeded, codes.Canceled: context.Canceled,
	} {
		s.err = err
		if _, err := c.Watch(ctx, watch); status.Code(err) != want || strings.Contains(err.Error(), private) {
			t.Errorf("got %v, want %v", err, want)
		}
	}
	s.panics = true
	_, err := c.SetAppState(ctx, &presencev1.SetAppStateRequest{UserId: id, DeviceId: id, ConnId: id})
	if status.Code(err) != codes.Internal {
		t.Errorf("panic: %v", err)
	}
	if !strings.Contains(logs.String(), "panic in a call") || strings.Contains(logs.String(), private) {
		t.Errorf("logs: %s", &logs)
	}
}
