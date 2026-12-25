package chat

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// fakeClient answers with one error after the other, then with success.
type fakeClient struct {
	chatv1.ChatServiceClient
	errors []error
	hang   bool
	calls  []*chatv1.RegisterDeviceRequest
}

func (f *fakeClient) RegisterDevice(ctx context.Context, req *chatv1.RegisterDeviceRequest, _ ...grpc.CallOption) (*chatv1.RegisterDeviceResponse, error) {
	f.calls = append(f.calls, req)
	if f.hang {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if n := len(f.calls); n <= len(f.errors) {
		return nil, f.errors[n-1]
	}
	return &chatv1.RegisterDeviceResponse{}, nil
}

func TestRegisterDevice(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "no master")
	tests := map[string]struct {
		client fakeClient
		calls  int
		ok     bool
		within time.Duration
	}{
		"at once":         {fakeClient{}, 1, true, 0},
		"after two tries": {fakeClient{errors: []error{unavailable, unavailable}}, 3, true, 150 * time.Millisecond},
		"never":           {fakeClient{errors: []error{unavailable, unavailable, unavailable}}, 3, false, 150 * time.Millisecond},
		"refused":         {fakeClient{errors: []error{status.Error(codes.InvalidArgument, "bad")}}, 1, false, 0},
		"no answer":       {fakeClient{hang: true}, 3, false, 2 * time.Second},
	}
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "user"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				previous := user.DeviceID{UUID: uuid.New()}
				err := NewDevices(&tt.client, tel).RegisterDevice(t.Context(), user.ID{UUID: uuid.New()},
					user.DeviceID{UUID: uuid.New()}, user.Phone, &previous)
				if (err == nil) != tt.ok || len(tt.client.calls) != tt.calls {
					t.Errorf("error %v after %d calls, want ok = %v after %d", err, len(tt.client.calls), tt.ok, tt.calls)
				}
				if took := time.Since(begin); took > tt.within {
					t.Errorf("took %v, want up to %v", took, tt.within)
				}
				req := tt.client.calls[0]
				if req.InheritFromDeviceId != previous.String() || req.Kind != commonv1.DeviceKind_DEVICE_KIND_PHONE {
					t.Errorf("wrong request: %v", req)
				}
			})
		})
	}
}
