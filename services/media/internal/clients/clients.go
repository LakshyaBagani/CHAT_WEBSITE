// Package clients calls the other services: User for devices, and Connection to
// reach them.
package clients

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/guard"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const maxCalls = 256 // at the same time, for each client

var (
	usual = guard.Limits{Try: 500 * time.Millisecond, Total: 2 * time.Second, Tries: 3}
	// once is for events that do no harm when they are lost.
	once = guard.Limits{Try: 500 * time.Millisecond, Total: 500 * time.Millisecond, Tries: 1}
)

// Dial prepares a connection to a service; it does no IO. Retries are made in
// this package only, never a second time inside gRPC.
func Dial(service, target string, t *telemetry.Telemetry) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(target, append(t.DialOptions(service),
		grpc.WithTransportCredentials(insecure.NewCredentials()), // private network
		grpc.WithDisableRetry(),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
		// A server that restarts must be found again quickly.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 2 * time.Second},
			MinConnectTimeout: time.Second,
		}))...)
	if err != nil {
		return nil, fmt.Errorf("%s client: %w", service, err)
	}
	return conn, nil
}

func isTemporary(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	}
	return false
}

// Users asks the User service.
type Users struct {
	client userv1.UserServiceClient
	guard  *guard.Guard
}

// NewUsers uses a connection made with Dial.
func NewUsers(conn grpc.ClientConnInterface, t *telemetry.Telemetry) *Users {
	return &Users{userv1.NewUserServiceClient(conn), guard.New("user", maxCalls, isTemporary, t.SetBreaker)}
}

// Active lists the devices of a user that are logged in.
func (u *Users) Active(ctx context.Context, id media.UserID) ([]media.Device, error) {
	var resp *userv1.ListDevicesResponse
	err := u.guard.Do(ctx, usual, func(ctx context.Context) (err error) {
		resp, err = u.client.ListDevices(ctx, &userv1.ListDevicesRequest{UserId: id.String()})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	var active []media.Device
	for _, d := range resp.Devices {
		if d.State != userv1.DeviceState_DEVICE_STATE_ACTIVE {
			continue
		}
		device := media.Device{LinkedAt: time.UnixMilli(d.LinkedAtMs)}
		switch d.Kind {
		case commonv1.DeviceKind_DEVICE_KIND_PHONE:
			device.Kind = media.Phone
		case commonv1.DeviceKind_DEVICE_KIND_WEB:
			device.Kind = media.Web
		default:
			continue // a kind that is newer than this code
		}
		if device.ID, err = media.ParseID[media.DeviceID](d.DeviceId); err != nil {
			return nil, fmt.Errorf("list devices: device_id: %w", err)
		}
		active = append(active, device)
	}
	return active, nil
}

// Connections sends events to connected devices.
type Connections struct {
	client connectionv1.ConnectionServiceClient
	guard  *guard.Guard
}

// NewConnections uses a connection made with Dial.
func NewConnections(conn grpc.ClientConnInterface, t *telemetry.Telemetry) *Connections {
	return &Connections{connectionv1.NewConnectionServiceClient(conn), guard.New("connection", maxCalls, isTemporary, t.SetBreaker)}
}

// Notify sends an event once. It does not say whether the device was connected.
func (c *Connections) Notify(ctx context.Context, u media.UserID, d media.DeviceID, e *connectionv1.ServerEvent) error {
	_, err := c.send(ctx, once, u, d, e)
	return err
}

// Reach sends an event and says whether the device was connected. A device can
// get the event twice.
func (c *Connections) Reach(ctx context.Context, u media.UserID, d media.DeviceID, e *connectionv1.ServerEvent) (reached bool, err error) {
	return c.send(ctx, usual, u, d, e)
}

func (c *Connections) send(ctx context.Context, l guard.Limits, u media.UserID, d media.DeviceID, e *connectionv1.ServerEvent) (reached bool, err error) {
	req := &connectionv1.SendRequest{Targets: []*connectionv1.Target{{UserId: u.String(), DeviceId: d.String()}}, Event: e}
	err = c.guard.Do(ctx, l, func(ctx context.Context) error {
		resp, err := c.client.Send(ctx, req)
		reached = len(resp.GetReached()) > 0
		return err
	})
	if err != nil {
		return false, fmt.Errorf("send event: %w", err)
	}
	return reached, nil
}
