package connection

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/frame"
)

const (
	// maxPushes limits the calls that one Send makes at the same time.
	maxPushes = 64
	// answerReserve is kept from the caller's deadline, so that Send can still
	// say which devices were reached when one server does not answer.
	answerReserve = 50 * time.Millisecond
)

// Target names the devices that an event is for.
type Target struct {
	User   UserID
	Device *DeviceID // nil: all devices of the user
	Except *DeviceID // left out when Device is nil
}

// Push puts an event into the queue of one connection of this server.
func (s *Server) Push(device DeviceID, conn ConnID, e *connectionv1.ServerEvent) (connectionv1.PushResult, error) {
	frames, err := frame.Event(e)
	if err != nil {
		return 0, fmt.Errorf("push: %w", err)
	}
	return s.push(device, conn, frames), nil
}

func (s *Server) push(device DeviceID, conn ConnID, frames []frame.Out) connectionv1.PushResult {
	c := s.registry.conn(conn)
	if c == nil || c.who.Device != device {
		return connectionv1.PushResult_PUSH_RESULT_NOT_CONNECTED
	}
	return c.send(frames...)
}

// Send finds the devices in Redis and pushes the event on the servers that hold
// them. It returns the devices that were reached.
func (s *Server) Send(ctx context.Context, targets []Target, e *connectionv1.ServerEvent) ([]Route, error) {
	frames, err := frame.Event(e) // also finds a bad event before anyone gets it
	if err != nil {
		return nil, fmt.Errorf("send: %w", err)
	}
	routes, err := s.find(ctx, targets)
	if err != nil {
		return nil, fmt.Errorf("send: %w", err)
	}

	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-answerReserve))
		defer cancel()
	}
	var mu sync.Mutex
	var reached []Route
	var g errgroup.Group
	g.SetLimit(maxPushes)
	for _, r := range routes {
		push := func() error {
			var result connectionv1.PushResult
			if r.Server == s.cfg.Advertise {
				result = s.push(r.Device, r.Conn, frames)
			} else {
				// An error means "not reached". Peers measures it.
				result, _ = s.Peers.Push(ctx, r.Server, &connectionv1.PushRequest{
					DeviceId: r.Device.String(), ConnId: r.Conn.String(), Event: e,
				})
			}
			if result == connectionv1.PushResult_PUSH_RESULT_QUEUED {
				mu.Lock()
				defer mu.Unlock()
				reached = append(reached, r)
			}
			return nil
		}
		if r.Server == s.cfg.Advertise {
			_ = push() // never waits
		} else {
			g.Go(push)
		}
	}
	_ = g.Wait() // push returns no error
	return reached, nil
}

// find returns the route of each device that a target names, once.
func (s *Server) find(ctx context.Context, targets []Target) ([]Route, error) {
	seen := map[UserID]bool{}
	var users []UserID
	for _, t := range targets {
		if !seen[t.User] {
			seen[t.User] = true
			users = append(users, t.User)
		}
	}
	byUser, err := s.Routes.Of(ctx, users)
	if err != nil {
		return nil, err
	}
	var found []Route
	taken := map[DeviceID]bool{}
	for _, t := range targets {
		for _, r := range byUser[t.User] {
			switch {
			case taken[r.Device],
				t.Device != nil && r.Device != *t.Device,
				t.Device == nil && t.Except != nil && r.Device == *t.Except:
				continue
			}
			taken[r.Device] = true
			found = append(found, r)
		}
	}
	return found, nil
}

// CloseReason says why another service ends a connection.
type CloseReason int

const (
	Replaced CloseReason = iota
	LoggedOut
	Removed
	AccountDeleted
)

func (r CloseReason) closeError() *CloseError {
	switch r {
	case Replaced:
		return errReplaced
	case Removed:
		return errRemoved
	case AccountDeleted:
		return errAccountDeleted
	}
	return errLoggedOut
}

func (r CloseReason) proto() connectionv1.CloseReason {
	switch r {
	case Replaced:
		return connectionv1.CloseReason_CLOSE_REASON_REPLACED
	case Removed:
		return connectionv1.CloseReason_CLOSE_REASON_REMOVED
	case AccountDeleted:
		return connectionv1.CloseReason_CLOSE_REASON_ACCOUNT_DELETED
	}
	return connectionv1.CloseReason_CLOSE_REASON_LOGGED_OUT
}

// CloseDevice closes a connection of this server. A nil conn means whatever
// connection the device has. Without such a connection it does nothing.
func (s *Server) CloseDevice(device DeviceID, conn *ConnID, reason CloseReason) {
	var c *Conn
	if conn != nil {
		c = s.registry.conn(*conn)
	} else {
		c = s.registry.device(device)
	}
	if c != nil && c.who.Device == device {
		c.close(reason.closeError())
	}
}

// CloseEverywhere closes the connection of a user's device, or of all their
// devices if device is nil, on the servers that hold them.
func (s *Server) CloseEverywhere(ctx context.Context, u UserID, device *DeviceID, reason CloseReason) error {
	routes, err := s.find(ctx, []Target{{User: u, Device: device}})
	if err != nil {
		return fmt.Errorf("close connections: %w", err)
	}
	var failed []error
	for _, r := range routes {
		if r.Server == s.cfg.Advertise {
			s.CloseDevice(r.Device, nil, reason)
			continue
		}
		// Without a connection id: the device may have connected again there.
		if err := s.Peers.CloseDevice(ctx, r.Server, &connectionv1.CloseDeviceRequest{
			DeviceId: r.Device.String(), Reason: reason.proto(),
		}); err != nil {
			failed = append(failed, fmt.Errorf("close connection on %s: %w", r.Server, err))
		}
	}
	return errors.Join(failed...)
}
