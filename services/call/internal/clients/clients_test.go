package clients_test

import (
	"context"
	"net"
	"slices"
	"sync"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/calltest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/clients"
)

// neighbours are User, Group and Connection on one port.
type neighbours struct {
	userv1.UnimplementedUserServiceServer
	groupv1.UnimplementedGroupServiceServer
	connectionv1.UnimplementedConnectionServiceServer

	mu      sync.Mutex
	calls   int
	errs    []error // of the first calls
	user    *userv1.LoadUserAclResponse
	devices *userv1.ListDevicesResponse
	group   *groupv1.LoadGroupAclResponse
	sent    *connectionv1.SendRequest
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

func (n *neighbours) LoadUserAcl(context.Context, *userv1.LoadUserAclRequest) (*userv1.LoadUserAclResponse, error) {
	return n.user, n.next()
}

func (n *neighbours) ListDevices(context.Context, *userv1.ListDevicesRequest) (*userv1.ListDevicesResponse, error) {
	return n.devices, n.next()
}

func (n *neighbours) LoadGroupAcl(context.Context, *groupv1.LoadGroupAclRequest) (*groupv1.LoadGroupAclResponse, error) {
	return n.group, n.next()
}

func (n *neighbours) Send(_ context.Context, r *connectionv1.SendRequest) (*connectionv1.SendResponse, error) {
	n.sent = r
	return &connectionv1.SendResponse{Reached: r.GetTargets()[:1]}, n.next()
}

type chat struct {
	chatv1.UnimplementedChatServiceServer
	appended []*chatv1.AppendItem
	results  []chatv1.AppendResult
}

func (c *chat) Append(_ context.Context, r *chatv1.AppendRequest) (*chatv1.AppendResponse, error) {
	c.appended = r.GetItems()
	return &chatv1.AppendResponse{Results: c.results}, nil
}

func start(t *testing.T, register func(*grpc.Server)) (target string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	register(server)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() { server.Stop(); <-done })
	return "passthrough:///" + listener.Addr().String()
}

func (n *neighbours) register(s *grpc.Server) {
	userv1.RegisterUserServiceServer(s, n)
	groupv1.RegisterGroupServiceServer(s, n)
	connectionv1.RegisterConnectionServiceServer(s, n)
}

func (c *chat) register(s *grpc.Server) { chatv1.RegisterChatServiceServer(s, c) }

func quiet(string, bool) {}

// must stops the test if a client cannot be made.
func must[C interface{ Close() }](t *testing.T, make func(string, func(string, bool), ...grpc.DialOption) (C, error), target string) C {
	t.Helper()
	c, err := make(target, quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestUserAndGroup(t *testing.T) {
	t.Parallel()
	a, b := calltest.NewUser(), calltest.NewUser()
	phone, web := calltest.NewDevice(a), calltest.NewDevice(a)
	n := &neighbours{
		user: &userv1.LoadUserAclResponse{State: userv1.UserState_USER_STATE_ACTIVE, BlockedUserIds: []string{b.String()}},
		devices: &userv1.ListDevicesResponse{Devices: []*userv1.Device{
			{DeviceId: web.ID.String(), Kind: commonv1.DeviceKind_DEVICE_KIND_WEB}, {DeviceId: phone.ID.String(), Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE}}},
		group: &groupv1.LoadGroupAclResponse{Version: 7, Members: []*groupv1.Member{{UserId: a.String()}}},
	}
	target := start(t, n.register)
	users, groups := must(t, clients.NewUser, target), must(t, clients.NewGroup, target)
	notFound, away := status.Error(codes.NotFound, ""), status.Error(codes.Unavailable, "")

	if acl, err := users.LoadUser(t.Context(), call.UserQuery{User: a, Other: b}); err != nil || acl != (call.UserACL{Known: true, Active: true, Blocked: true}) {
		t.Errorf("user: %+v, %v", acl, err)
	}
	n.fail(notFound)
	if acl, err := users.LoadUser(t.Context(), call.UserQuery{User: b}); err != nil || acl != (call.UserACL{Known: true}) {
		t.Errorf("unknown user: %+v, %v", acl, err)
	}
	if phones, err := users.Phones(t.Context(), a); err != nil || !slices.Equal(phones, []call.DeviceID{phone.ID}) {
		t.Errorf("phones: %v, %v", phones, err)
	}
	n.fail(away, away) // the third try works
	if acl, err := groups.LoadGroup(t.Context(), calltest.NewGroup()); err != nil || acl.Version != 7 || !acl.Members[a] || len(acl.Members) != 1 {
		t.Errorf("group: %+v, %v", acl, err)
	}
	n.fail(notFound)
	if acl, err := groups.LoadGroup(t.Context(), calltest.NewGroup()); err != nil || !acl.Known || len(acl.Members) != 0 {
		t.Errorf("unknown group: %+v, %v", acl, err)
	}
	n.group.Members[0].UserId = "?"
	if _, err := groups.LoadGroup(t.Context(), calltest.NewGroup()); err == nil {
		t.Error("a member list that cannot be read was accepted")
	}
}

func TestSend(t *testing.T) {
	t.Parallel()
	n := &neighbours{}
	c := must(t, clients.NewConnection, start(t, n.register))
	d, other := calltest.NewDevice(calltest.NewUser()), calltest.NewDevice(calltest.NewUser())
	n.fail(status.Error(codes.Unavailable, ""))
	to := []call.Target{{User: d.User, Device: d.ID}, {User: other.User, Except: other.ID}}
	reached, err := c.Send(t.Context(), to, &connectionv1.ServerEvent{})
	if err != nil || !slices.Equal(reached, []call.Device{d}) || n.calls != 2 {
		t.Errorf("send: %v, %v, %d calls", reached, err, n.calls)
	}
	if all := n.sent.GetTargets()[1]; all.GetDeviceId() != "" || all.GetExceptDeviceId() != other.ID.String() {
		t.Errorf("target %v", all)
	}
	n.fail(status.Error(codes.Unavailable, ""))
	if _, err := c.SendOnce(t.Context(), to, &connectionv1.ServerEvent{}); err == nil || n.calls != 1 {
		t.Errorf("send once: %v, %d calls", err, n.calls)
	}
}

func TestAppend(t *testing.T) {
	t.Parallel()
	done, retry := chatv1.AppendResult_APPEND_RESULT_DONE, chatv1.AppendResult_APPEND_RESULT_RETRY
	n := &chat{results: []chatv1.AppendResult{done, done}}
	c := must(t, clients.NewChat, start(t, n.register))
	missed := call.Call{ID: calltest.NewCall(), Kind: call.Direct, Caller: calltest.NewDevice(calltest.NewUser()), Video: true}
	us := []call.UserID{calltest.NewUser(), calltest.NewUser()}
	if err := c.Append(t.Context(), missed, us); err != nil {
		t.Fatal(err)
	}
	first := n.appended
	for i, item := range first {
		m := item.GetEntry().GetMissedCall()
		if item.GetUserId() != us[i].String() || m.GetCallId() != missed.ID.String() || m.GetCallerId() != missed.Caller.User.String() ||
			m.GetChat().GetId() != missed.Caller.User.String() || !m.GetVideo() {
			t.Errorf("item %v", item)
		}
		if want := uuid.NewSHA1(uuid.UUID(missed.ID), []byte(us[i].String())).String(); item.GetEntry().GetEntryId() != want {
			t.Errorf("entry id %s, want %s", item.GetEntry().GetEntryId(), want)
		}
	}
	for _, results := range [][]chatv1.AppendResult{{done, retry}, {done}, nil} {
		n.results = results
		if err := c.Append(t.Context(), missed, us); err == nil {
			t.Errorf("%v: no error", results)
		}
	}
	if n.appended[1].GetEntry().GetEntryId() != first[1].GetEntry().GetEntryId() {
		t.Error("a repeat has another entry id")
	}
}
