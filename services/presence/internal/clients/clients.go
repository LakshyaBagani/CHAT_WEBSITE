package clients

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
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

// Send is tried once: a late update is worth less than the next refresh.
func (c *Connection) Send(ctx context.Context, to []presence.Device, e *connectionv1.ServerEvent) (reached int, err error) {
	req := &connectionv1.SendRequest{Targets: make([]*connectionv1.Target, len(to)), Event: e}
	for i, d := range to {
		req.Targets[i] = &connectionv1.Target{UserId: d.User.String(), DeviceId: d.ID.String()}
	}
	err = c.do(ctx, once, func(ctx context.Context) error {
		resp, err := c.api.Send(ctx, req)
		reached = len(resp.GetReached())
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("connection: send: %w", err)
	}
	return reached, nil
}

// Owners loads blocks from User and members from Group.
type Owners struct {
	user, group service
}

// NewOwners makes the clients. The options are for one service each.
func NewOwners(userTarget, groupTarget string, setBreaker func(string, bool), opts func(service string) []grpc.DialOption) (*Owners, error) {
	user, err := dial("user", userTarget, setBreaker, opts("user"))
	if err != nil {
		return nil, err
	}
	group, err := dial("group", groupTarget, setBreaker, opts("group"))
	if err != nil {
		user.Close()
		return nil, err
	}
	return &Owners{user, group}, nil
}

// Close closes the connections to both.
func (o *Owners) Close() {
	o.user.Close()
	o.group.Close()
}

// LoadUser returns a user's state and blocks. One who does not exist is not active.
func (o *Owners) LoadUser(ctx context.Context, u presence.UserID) (presence.UserACL, error) {
	var resp *userv1.LoadUserAclResponse
	err := o.user.do(ctx, usual, func(ctx context.Context) (err error) {
		resp, err = userv1.NewUserServiceClient(o.user.conn).LoadUserAcl(ctx, &userv1.LoadUserAclRequest{UserId: u.String()})
		return err
	})
	if status.Code(err) == codes.NotFound {
		return presence.UserACL{Known: true}, nil
	}
	if err != nil {
		return presence.UserACL{}, fmt.Errorf("user: load blocks: %w", err)
	}
	blocked := make(map[presence.UserID]bool, len(resp.GetBlockedUserIds()))
	for _, text := range resp.GetBlockedUserIds() {
		id, err := uuid.Parse(text)
		if err != nil {
			return presence.UserACL{}, fmt.Errorf("user: load blocks: %w", err) // leaving it out would undo a block
		}
		blocked[presence.UserID(id)] = true
	}
	return presence.UserACL{Known: true, Active: resp.GetState() == userv1.UserState_USER_STATE_ACTIVE, Blocked: blocked}, nil
}

// LoadGroup returns the members. A group that does not exist has none.
func (o *Owners) LoadGroup(ctx context.Context, g presence.GroupID) (presence.GroupACL, error) {
	var resp *groupv1.LoadGroupAclResponse
	err := o.group.do(ctx, usual, func(ctx context.Context) (err error) {
		resp, err = groupv1.NewGroupServiceClient(o.group.conn).LoadGroupAcl(ctx, &groupv1.LoadGroupAclRequest{GroupId: g.String()})
		return err
	})
	if status.Code(err) == codes.NotFound {
		return presence.GroupACL{Known: true}, nil
	}
	if err != nil {
		return presence.GroupACL{}, fmt.Errorf("group: load members: %w", err)
	}
	members := make(map[presence.UserID]bool, len(resp.GetMembers()))
	for _, m := range resp.GetMembers() {
		id, err := uuid.Parse(m.GetUserId())
		if err != nil {
			return presence.GroupACL{}, fmt.Errorf("group: load members: %w", err)
		}
		members[presence.UserID(id)] = true
	}
	return presence.GroupACL{Known: true, Members: members}, nil
}
