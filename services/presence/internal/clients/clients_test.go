package clients_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presencetest"
)

// neighbours are User, Group and Connection on one port.
type neighbours struct {
	userv1.UnimplementedUserServiceServer
	groupv1.UnimplementedGroupServiceServer
	connectionv1.UnimplementedConnectionServiceServer

	mu    sync.Mutex
	calls int
	errs  []error // of the first calls
	user  *userv1.LoadUserAclResponse
	group *groupv1.LoadGroupAclResponse
}

func (n *neighbours) next() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.calls++
	if len(n.errs) == 0 {
		return nil
	}
	err := n.errs[0]
	n.errs = n.errs[1:]
	return err
}

func (n *neighbours) fail(errs ...error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.calls, n.errs = 0, errs
}

func (n *neighbours) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.calls
}

func (n *neighbours) LoadUserAcl(context.Context, *userv1.LoadUserAclRequest) (*userv1.LoadUserAclResponse, error) {
	return n.user, n.next()
}

func (n *neighbours) LoadGroupAcl(context.Context, *groupv1.LoadGroupAclRequest) (*groupv1.LoadGroupAclResponse, error) {
	return n.group, n.next()
}

func (n *neighbours) Send(_ context.Context, r *connectionv1.SendRequest) (*connectionv1.SendResponse, error) {
	return &connectionv1.SendResponse{Reached: r.GetTargets()[:1]}, n.next()
}

func start(t *testing.T, n *neighbours) (*clients.Owners, *clients.Connection, *sync.Map) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	userv1.RegisterUserServiceServer(server, n)
	groupv1.RegisterGroupServiceServer(server, n)
	connectionv1.RegisterConnectionServiceServer(server, n)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	target, open := "passthrough:///"+listener.Addr().String(), &sync.Map{}
	setBreaker := func(name string, is bool) { open.Store(name, is) }
	owners, err := clients.NewOwners(target, target, setBreaker, func(string) []grpc.DialOption { return nil })
	if err != nil {
		t.Fatal(err)
	}
	conn, err := clients.NewConnection(target, setBreaker)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		owners.Close()
		conn.Close()
		server.Stop()
		<-done
	})
	return owners, conn, open
}

func TestOwners(t *testing.T) {
	t.Parallel()
	blocked, member := presencetest.NewUser(), presencetest.NewUser()
	n := &neighbours{
		user:  &userv1.LoadUserAclResponse{State: userv1.UserState_USER_STATE_ACTIVE, BlockedUserIds: []string{blocked.String()}},
		group: &groupv1.LoadGroupAclResponse{Members: []*groupv1.Member{{UserId: member.String()}}},
	}
	owners, _, _ := start(t, n)
	ctx, u, g := t.Context(), presencetest.NewUser(), presence.GroupID(uuid.New())

	n.fail(status.Error(codes.Unavailable, ""), status.Error(codes.Unavailable, ""))
	if acl, err := owners.LoadUser(ctx, u); err != nil || !acl.Known || !acl.Active || !acl.Blocked[blocked] || n.count() != 3 {
		t.Errorf("user: %+v, %v after %d calls", acl, err, n.count())
	}
	if acl, err := owners.LoadGroup(ctx, g); err != nil || !acl.Known || !acl.Members[member] || len(acl.Members) != 1 {
		t.Errorf("group: %+v, %v", acl, err)
	}
	n.fail(status.Error(codes.NotFound, ""), status.Error(codes.NotFound, ""))
	if acl, err := owners.LoadUser(ctx, u); err != nil || !acl.Known || acl.Active {
		t.Errorf("no such user: %+v, %v", acl, err)
	}
	if acl, err := owners.LoadGroup(ctx, g); err != nil || !acl.Known || len(acl.Members) != 0 || n.count() != 2 {
		t.Errorf("no such group: %+v, %v", acl, err)
	}
	n.fail(status.Error(codes.Internal, ""))
	if acl, err := owners.LoadUser(ctx, u); err == nil || acl.Known {
		t.Errorf("a failure counts as known: %+v", acl)
	}
	n.user = &userv1.LoadUserAclResponse{State: userv1.UserState_USER_STATE_ACTIVE, BlockedUserIds: []string{"?"}}
	if acl, err := owners.LoadUser(ctx, u); err == nil || acl.Known {
		t.Errorf("an unreadable block was left out: %+v", acl)
	}
}

func TestSendIsTriedOnce(t *testing.T) {
	t.Parallel()
	n := &neighbours{}
	_, conn, open := start(t, n)
	to := []presence.Device{presencetest.NewDevice(presencetest.NewUser()), presencetest.NewDevice(presencetest.NewUser())}
	if reached, err := conn.Send(t.Context(), to, &connectionv1.ServerEvent{}); err != nil || reached != 1 {
		t.Errorf("reached %d, %v", reached, err)
	}
	away := status.Error(codes.Unavailable, "")
	n.fail(away, away, away, away, away)
	for range 5 {
		if _, err := conn.Send(t.Context(), to, &connectionv1.ServerEvent{}); err == nil {
			t.Error("no error")
		}
	}
	if n.count() != 5 {
		t.Errorf("%d calls, want 5", n.count())
	}
	if is, _ := open.Load("connection"); is != true {
		t.Error("the breaker did not open")
	}
	begin := time.Now()
	if _, err := conn.Send(t.Context(), to, &connectionv1.ServerEvent{}); status.Code(err) != codes.Unavailable || n.count() != 5 || time.Since(begin) > time.Second {
		t.Errorf("with an open breaker: %v, %d calls", err, n.count())
	}
}
