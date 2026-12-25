package names

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

type neighbours struct {
	userv1.UserServiceClient
	groupv1.GroupServiceClient
	down         atomic.Bool
	name         atomic.Value
	users, group atomic.Int32
}

func (n *neighbours) GetProfiles(_ context.Context, r *userv1.GetProfilesRequest, _ ...grpc.CallOption) (*userv1.GetProfilesResponse, error) {
	n.users.Add(1)
	if n.down.Load() {
		return nil, status.Error(codes.InvalidArgument, "no")
	}
	return &userv1.GetProfilesResponse{Profiles: []*userv1.Profile{{UserId: r.UserIds[0], DisplayName: n.name.Load().(string)}}}, nil
}

func (n *neighbours) GetGroupNames(_ context.Context, r *groupv1.GetGroupNamesRequest, _ ...grpc.CallOption) (*groupv1.GetGroupNamesResponse, error) {
	n.group.Add(1)
	if n.down.Load() {
		return nil, status.Error(codes.InvalidArgument, "no")
	}
	return &groupv1.GetGroupNamesResponse{Names: map[string]string{r.GroupIds[0]: "Trip-4c1d"}}, nil
}

func TestNames(t *testing.T) {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "notification"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	n, clock := &neighbours{}, testkit.NewClock(time.Now())
	n.name.Store("")
	d := New(n, n, tel, slog.New(slog.NewTextHandler(&logs, nil)), clock.Now)
	sender := storetest.NewID[notification.UserID]()
	chat := notification.Chat{Kind: notification.Group, ID: storetest.NewID[notification.ChatID]()}
	want := func(person, group string, users, groups int32) {
		t.Helper()
		got := d.Names(t.Context(), sender, chat)
		if got.Sender.Reveal() != person || got.Group.Reveal() != group || n.users.Load() != users || n.group.Load() != groups {
			t.Fatalf("%q in %q after %d and %d calls", got.Sender.Reveal(), got.Group.Reveal(), n.users.Load(), n.group.Load())
		}
	}
	want("", "Trip-4c1d", 1, 1)
	n.name.Store("Asha-77aa") // an empty name is not remembered
	want("Asha-77aa", "Trip-4c1d", 2, 1)
	n.down.Store(true)
	want("Asha-77aa", "Trip-4c1d", 2, 1)
	clock.Advance(10 * time.Minute)
	want("", "", 3, 2) // no answer: a general title is used
	n.down.Store(false)
	want("Asha-77aa", "Trip-4c1d", 4, 3)

	direct := d.Names(t.Context(), sender, notification.Chat{Kind: notification.Direct, ID: notification.ChatID(sender)})
	if direct.Sender.Reveal() != "Asha-77aa" || !direct.Group.IsZero() {
		t.Error("direct chat")
	}
	if out := logs.String(); out == "" || strings.Contains(out, "Asha-77aa") || strings.Contains(out, "Trip-4c1d") {
		t.Errorf("logs: %s", out)
	}
	for range maxNames + 10 {
		d.remember(notification.Chat{ID: storetest.NewID[notification.ChatID]()}, direct.Sender)
	}
	if len(d.known) > maxNames {
		t.Errorf("%d names are remembered", len(d.known))
	}
}

// slow answers when the test says so.
type slow struct {
	groupv1.GroupServiceClient
	calls atomic.Int32
	gate  chan struct{}
}

func (s *slow) GetGroupNames(_ context.Context, r *groupv1.GetGroupNamesRequest, _ ...grpc.CallOption) (*groupv1.GetGroupNamesResponse, error) {
	s.calls.Add(1)
	<-s.gate
	return &groupv1.GetGroupNamesResponse{Names: map[string]string{r.GroupIds[0]: "Trip"}}, nil
}

func TestOneCallForAGroupMessage(t *testing.T) {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "notification"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	n := &neighbours{}
	n.name.Store("Asha")
	s := &slow{gate: make(chan struct{})}
	d := New(n, s, tel, slog.New(slog.DiscardHandler), time.Now)
	chat := notification.Chat{Kind: notification.Group, ID: storetest.NewID[notification.ChatID]()}
	var wg, started sync.WaitGroup
	for range 100 {
		started.Add(1)
		wg.Go(func() {
			started.Done()
			if d.Names(t.Context(), storetest.NewID[notification.UserID](), chat).Group.Reveal() != "Trip" {
				t.Error("no name")
			}
		})
	}
	started.Wait()
	close(s.gate)
	wg.Wait()
	if calls := s.calls.Load(); calls != 1 {
		t.Errorf("%d calls", calls)
	}
}
