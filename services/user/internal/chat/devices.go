// Package chat tells the Chat service about new devices.
package chat

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	tryLimit  = 500 * time.Millisecond
	callLimit = 2 * time.Second
	maxTries  = 3
	firstWait = 50 * time.Millisecond
	maxCalls  = 256 // at the same time
)

// Devices registers devices with Chat.
type Devices struct {
	client  chatv1.ChatServiceClient
	breaker *breaker.Breaker
	slots   chan struct{}
}

// NewDevices uses a connection made with telemetry.DialOptions("chat").
func NewDevices(client chatv1.ChatServiceClient, t *telemetry.Telemetry) *Devices {
	return &Devices{
		client:  client,
		breaker: breaker.New("chat", isTemporary, t.SetBreaker),
		slots:   make(chan struct{}, maxCalls),
	}
}

// RegisterDevice makes Chat keep messages for a device. It can be repeated.
// inheritFrom is the previous phone, or nil.
func (d *Devices) RegisterDevice(ctx context.Context, u user.ID, id user.DeviceID, kind user.DeviceKind, inheritFrom *user.DeviceID) error {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	select {
	case d.slots <- struct{}{}:
		defer func() { <-d.slots }()
	case <-ctx.Done():
		return fmt.Errorf("register device: too many calls: %w", ctx.Err())
	}

	req := &chatv1.RegisterDeviceRequest{UserId: u.String(), DeviceId: id.String(), Kind: kind.Proto()}
	if inheritFrom != nil {
		req.InheritFromDeviceId = inheritFrom.String()
	}
	wait := firstWait
	for try := 1; ; try++ {
		err := d.breaker.Do(func() error {
			ctx, cancel := context.WithTimeout(ctx, tryLimit)
			defer cancel()
			_, err := d.client.RegisterDevice(ctx, req)
			return err
		})
		if err == nil {
			return nil
		}
		if try == maxTries || !isTemporary(err) {
			return fmt.Errorf("register device: %w", err)
		}
		select {
		case <-time.After(wait/2 + rand.N(wait/2)):
			wait *= 2
		case <-ctx.Done():
			return fmt.Errorf("register device: %w", errors.Join(err, ctx.Err()))
		}
	}
}

// isTemporary is false for an open breaker, which has no gRPC status.
func isTemporary(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	}
	return false
}

// Fake accepts every device. It stands in until the Chat service exists.
type Fake struct{ Log *slog.Logger }

// RegisterDevice only writes a log line.
func (f Fake) RegisterDevice(ctx context.Context, u user.ID, id user.DeviceID, _ user.DeviceKind, _ *user.DeviceID) error {
	f.Log.WarnContext(ctx, "no Chat service: the device is not registered", "user_id", u, "device_id", id)
	return nil
}
