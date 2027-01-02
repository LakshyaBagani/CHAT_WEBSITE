// Package deliver sends log entries to devices through the Connection servers.
package deliver

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/lane"
)

// tryFor is short, because the call only puts entries into a queue. It is tried
// once: after a failure the actor looks for the device again.
const tryFor = 500 * time.Millisecond

// Manners say how the calls to a Connection server travel in a lane.
func Manners(wait time.Duration) map[string]lane.Manners {
	return map[string]lane.Manners{connectionv1.ConnectionService_Push_FullMethodName: {Wait: wait, Answer: wait}}
}

// Deliverer calls the server that holds a connection.
type Deliverer struct{ servers *clients.Pool }

// New makes a Deliverer that uses the pool of Connection servers.
func New(servers *clients.Pool) *Deliverer { return &Deliverer{servers} }

// Push implements actor.Deliverer.
func (d *Deliverer) Push(ctx context.Context, to actor.Route, device userlog.DeviceID, entries []*chatv1.LogEntry) (actor.PushOutcome, error) {
	var resp *connectionv1.PushResponse
	err := d.servers.Try(ctx, to.Server, tryFor, func(ctx context.Context, conn grpc.ClientConnInterface) (err error) {
		resp, err = connectionv1.NewConnectionServiceClient(conn).Push(ctx, &connectionv1.PushRequest{
			DeviceId: device.String(), ConnId: to.Conn,
			Event: &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_LogBatch{LogBatch: &connectionv1.LogBatch{Entries: entries}}},
		})
		return err
	})
	if err != nil {
		return actor.PushFailed, fmt.Errorf("push: %w", err)
	}
	switch resp.Result {
	case connectionv1.PushResult_PUSH_RESULT_QUEUED:
		return actor.PushQueued, nil
	case connectionv1.PushResult_PUSH_RESULT_NOT_CONNECTED, connectionv1.PushResult_PUSH_RESULT_SLOW:
		return actor.PushNoRoute, nil
	}
	return actor.PushFailed, fmt.Errorf("push: unknown result %v", resp.Result)
}

// Close implements actor.Deliverer.
func (d *Deliverer) Close(ctx context.Context, to actor.Route, device userlog.DeviceID, loggedOut bool) error {
	reason := connectionv1.CloseReason_CLOSE_REASON_REMOVED
	if loggedOut {
		reason = connectionv1.CloseReason_CLOSE_REASON_LOGGED_OUT
	}
	err := d.servers.Try(ctx, to.Server, tryFor, func(ctx context.Context, conn grpc.ClientConnInterface) error {
		_, err := connectionv1.NewConnectionServiceClient(conn).CloseDevice(ctx, &connectionv1.CloseDeviceRequest{
			DeviceId: device.String(), ConnId: to.Conn, Reason: reason,
		})
		return err
	})
	if err != nil {
		return fmt.Errorf("close connection: %w", err)
	}
	return nil
}
