package users

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// fakeUser fails with the given codes first, and then answers.
type fakeUser struct {
	userv1.UserServiceClient
	fails  []codes.Code
	states map[string]userv1.UserState
	calls  atomic.Int32
}

func (f *fakeUser) CheckUsers(context.Context, *userv1.CheckUsersRequest, ...grpc.CallOption) (*userv1.CheckUsersResponse, error) {
	if n := int(f.calls.Add(1)); n <= len(f.fails) {
		return nil, status.Error(f.fails[n-1], "no")
	}
	return &userv1.CheckUsersResponse{States: f.states}, nil
}

func TestCheckUsers(t *testing.T) {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "group"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	a, b, c := group.UserID{UUID: uuid.New()}, group.UserID{UUID: uuid.New()}, group.UserID{UUID: uuid.New()}
	states := map[string]userv1.UserState{a.String(): userv1.UserState_USER_STATE_ACTIVE, b.String(): userv1.UserState_USER_STATE_DELETED}
	for name, tt := range map[string]struct {
		fails []codes.Code
		calls int32
		ok    bool
	}{
		"answers":           {nil, 1, true},
		"twice unavailable": {[]codes.Code{codes.Unavailable, codes.DeadlineExceeded}, 3, true},
		"stays unavailable": {[]codes.Code{codes.Unavailable, codes.Unavailable, codes.Unavailable}, 3, false},
		"refuses":           {[]codes.Code{codes.InvalidArgument}, 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fake := &fakeUser{fails: tt.fails, states: states}
			got, err := NewClient(fake, tel).CheckUsers(t.Context(), []group.UserID{a, b, c})
			if (err == nil) != tt.ok || fake.calls.Load() != tt.calls {
				t.Fatalf("%v after %d calls", err, fake.calls.Load())
			}
			if tt.ok && (len(got) != 2 || got[a] != group.AccountActive || got[b] != group.AccountDeleted || got[c] != group.AccountUnknown) {
				t.Errorf("got %v", got)
			}
		})
	}
}
