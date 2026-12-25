package clients

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
)

// service is a client of any server behind one name.
type service struct {
	conn  *grpc.ClientConn
	guard *guard
}

// dial prepares a connection; it does no IO. Retries are made in this package
// only, never a second time inside gRPC.
func dial(name, target string, setBreaker func(string, bool), opts []grpc.DialOption) (service, error) {
	conn, err := grpc.NewClient(target, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()), // private network
		grpc.WithDisableRetry(),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
		// A server that restarts must be found again quickly.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 2 * time.Second},
			MinConnectTimeout: time.Second,
		}),
	}, opts...)...)
	if err != nil {
		return service{}, fmt.Errorf("dial %s: %w", target, err)
	}
	return service{conn: conn, guard: newGuard(name, func(open bool) { setBreaker(name, open) })}, nil
}

// Close closes the connections.
func (s service) Close() {
	_ = s.conn.Close() // it only reports that it was closed before
}

func (s service) do(ctx context.Context, l limits, call func(context.Context) error) error {
	return retry(ctx, l, pause, func(ctx context.Context) error { return s.guard.try(ctx, l.try, call) })
}

// Connection delivers events to devices.
type Connection struct {
	service
	api connectionv1.ConnectionServiceClient
}

// NewConnection makes the client. target is like dns:///connection:9090.
func NewConnection(target string, setBreaker func(string, bool), opts ...grpc.DialOption) (*Connection, error) {
	s, err := dial("connection", target, setBreaker, opts)
	if err != nil {
		return nil, err
	}
	return &Connection{s, connectionv1.NewConnectionServiceClient(s.conn)}, nil
}

// Send can deliver an event twice when an answer is lost. Devices know the call
// by its id.
func (c *Connection) Send(ctx context.Context, to []call.Target, e *connectionv1.ServerEvent) ([]call.Device, error) {
	return c.send(ctx, usual, to, e)
}

func (c *Connection) SendOnce(ctx context.Context, to []call.Target, e *connectionv1.ServerEvent) ([]call.Device, error) {
	return c.send(ctx, once, to, e)
}

func (c *Connection) send(ctx context.Context, l limits, to []call.Target, e *connectionv1.ServerEvent) ([]call.Device, error) {
	req := &connectionv1.SendRequest{Targets: make([]*connectionv1.Target, len(to)), Event: e}
	for i, t := range to {
		req.Targets[i] = &connectionv1.Target{UserId: t.User.String(), DeviceId: optional(t.Device), ExceptDeviceId: optional(t.Except)}
	}
	var resp *connectionv1.SendResponse
	err := c.do(ctx, l, func(ctx context.Context) (err error) {
		resp, err = c.api.Send(ctx, req)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("connection: send: %w", err)
	}
	reached := make([]call.Device, len(resp.GetReached()))
	for i, t := range resp.GetReached() {
		user, userErr := uuid.Parse(t.GetUserId())
		device, deviceErr := uuid.Parse(t.GetDeviceId())
		if userErr != nil || deviceErr != nil {
			return nil, fmt.Errorf("connection: send: the answer has a bad id")
		}
		reached[i] = call.Device{User: call.UserID(user), ID: call.DeviceID(device)}
	}
	return reached, nil
}

func optional(d call.DeviceID) string {
	if d == (call.DeviceID{}) {
		return ""
	}
	return d.String()
}

// User loads blocks and devices.
type User struct {
	service
	api userv1.UserServiceClient
}

// NewUser makes the client.
func NewUser(target string, setBreaker func(string, bool), opts ...grpc.DialOption) (*User, error) {
	s, err := dial("user", target, setBreaker, opts)
	if err != nil {
		return nil, err
	}
	return &User{s, userv1.NewUserServiceClient(s.conn)}, nil
}

// LoadUser returns a user's state. One who does not exist is not active.
func (c *User) LoadUser(ctx context.Context, q call.UserQuery) (call.UserACL, error) {
	var resp *userv1.LoadUserAclResponse
	err := c.do(ctx, usual, func(ctx context.Context) (err error) {
		resp, err = c.api.LoadUserAcl(ctx, &userv1.LoadUserAclRequest{UserId: q.User.String()})
		return err
	})
	if status.Code(err) == codes.NotFound {
		return call.UserACL{Known: true}, nil
	}
	if err != nil {
		return call.UserACL{}, fmt.Errorf("user: load blocks: %w", err)
	}
	return call.UserACL{
		Known:   true,
		Active:  resp.GetState() == userv1.UserState_USER_STATE_ACTIVE,
		Blocked: slices.Contains(resp.GetBlockedUserIds(), q.Other.String()),
	}, nil
}

// Phones returns the phones that are logged in.
func (c *User) Phones(ctx context.Context, u call.UserID) ([]call.DeviceID, error) {
	var resp *userv1.ListDevicesResponse
	err := c.do(ctx, usual, func(ctx context.Context) (err error) {
		resp, err = c.api.ListDevices(ctx, &userv1.ListDevicesRequest{UserId: u.String()})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("user: list devices: %w", err)
	}
	var phones []call.DeviceID
	for _, d := range resp.GetDevices() {
		if d.GetKind() != commonv1.DeviceKind_DEVICE_KIND_PHONE {
			continue
		}
		id, err := uuid.Parse(d.GetDeviceId())
		if err != nil {
			return nil, fmt.Errorf("user: list devices: %w", err)
		}
		phones = append(phones, call.DeviceID(id))
	}
	return phones, nil
}

// Group loads members.
type Group struct {
	service
	api groupv1.GroupServiceClient
}

// NewGroup makes the client.
func NewGroup(target string, setBreaker func(string, bool), opts ...grpc.DialOption) (*Group, error) {
	s, err := dial("group", target, setBreaker, opts)
	if err != nil {
		return nil, err
	}
	return &Group{s, groupv1.NewGroupServiceClient(s.conn)}, nil
}

// LoadGroup returns the members. A group that does not exist has none.
func (c *Group) LoadGroup(ctx context.Context, g call.GroupID) (call.GroupACL, error) {
	var resp *groupv1.LoadGroupAclResponse
	err := c.do(ctx, usual, func(ctx context.Context) (err error) {
		resp, err = c.api.LoadGroupAcl(ctx, &groupv1.LoadGroupAclRequest{GroupId: g.String()})
		return err
	})
	if status.Code(err) == codes.NotFound {
		return call.GroupACL{Known: true}, nil
	}
	if err != nil {
		return call.GroupACL{}, fmt.Errorf("group: load members: %w", err)
	}
	acl := call.GroupACL{Known: true, Version: resp.GetVersion(), Members: make(map[call.UserID]bool, len(resp.GetMembers()))}
	for _, m := range resp.GetMembers() {
		id, err := uuid.Parse(m.GetUserId())
		if err != nil {
			return call.GroupACL{}, fmt.Errorf("group: load members: %w", err)
		}
		acl.Members[call.UserID(id)] = true
	}
	return acl, nil
}

// Chat writes missed calls into the logs of users.
type Chat struct {
	service
	api chatv1.ChatServiceClient
}

// maxAppend is the most items in one Append.
const maxAppend = 256

// NewChat makes the client.
func NewChat(target string, setBreaker func(string, bool), opts ...grpc.DialOption) (*Chat, error) {
	s, err := dial("chat", target, setBreaker, opts)
	if err != nil {
		return nil, err
	}
	return &Chat{s, chatv1.NewChatServiceClient(s.conn)}, nil
}

// Append writes a missed call for each user. The entry id is made from the call
// and the user, so a repeat writes nothing new.
func (c *Chat) Append(ctx context.Context, missed call.Call, users []call.UserID) error {
	for part := range slices.Chunk(users, maxAppend) {
		req := &chatv1.AppendRequest{}
		for _, u := range part {
			req.Items = append(req.Items, &chatv1.AppendItem{UserId: u.String(), Entry: &chatv1.LogEntry{
				EntryId: uuid.NewSHA1(uuid.UUID(missed.ID), []byte(u.String())).String(),
				Body: &chatv1.LogEntry_MissedCall{MissedCall: &chatv1.MissedCall{
					CallId: missed.ID.String(), Chat: missed.ChatFor(), CallerId: missed.Caller.User.String(),
					Video: missed.Video, StartedAtMs: missed.StartedAt.UnixMilli(),
				}},
			}})
		}
		var resp *chatv1.AppendResponse
		err := c.do(ctx, usual, func(ctx context.Context) (err error) {
			resp, err = c.api.Append(ctx, req)
			return err
		})
		if err != nil {
			return fmt.Errorf("chat: append: %w", err)
		}
		done := 0
		for _, r := range resp.GetResults() {
			if r == chatv1.AppendResult_APPEND_RESULT_DONE {
				done++
			}
		}
		if done != len(part) {
			return fmt.Errorf("chat: append: %d of %d missed calls are saved", done, len(part))
		}
	}
	return nil
}
