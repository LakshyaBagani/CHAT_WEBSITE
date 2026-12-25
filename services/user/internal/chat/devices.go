// Package chat tells the Chat service about new devices.
package chat

import (
	"context"
	"fmt"
	"log/slog"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/rpc"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// Devices registers devices with Chat.
type Devices struct {
	client chatv1.ChatServiceClient
	caller *rpc.Caller
}

// NewDevices uses a connection made with telemetry.DialOptions("chat").
func NewDevices(client chatv1.ChatServiceClient, t *telemetry.Telemetry) *Devices {
	return &Devices{client: client, caller: rpc.NewCaller("chat", t)}
}

// RegisterDevice makes Chat keep messages for a device. It can be repeated.
// inheritFrom is the previous phone, or nil.
func (d *Devices) RegisterDevice(ctx context.Context, u user.ID, id user.DeviceID, kind user.DeviceKind, inheritFrom *user.DeviceID) error {
	req := &chatv1.RegisterDeviceRequest{UserId: u.String(), DeviceId: id.String(), Kind: kind.Proto()}
	if inheritFrom != nil {
		req.InheritFromDeviceId = inheritFrom.String()
	}
	err := d.caller.Do(ctx, func(ctx context.Context) error {
		_, err := d.client.RegisterDevice(ctx, req)
		return err
	})
	if err != nil {
		return fmt.Errorf("register device: %w", err)
	}
	return nil
}

// Fake accepts every device. It stands in until the Chat service exists.
type Fake struct{ Log *slog.Logger }

// RegisterDevice only writes a log line.
func (f Fake) RegisterDevice(ctx context.Context, u user.ID, id user.DeviceID, _ user.DeviceKind, _ *user.DeviceID) error {
	f.Log.WarnContext(ctx, "no Chat service: the device is not registered", "user_id", u, "device_id", id)
	return nil
}
