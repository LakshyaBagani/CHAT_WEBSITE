package access

import (
	"context"
	"errors"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

func TestReceivers(t *testing.T) {
	t.Parallel()
	g := GroupAcl{Roles: map[string]Role{"a": Admin, "b": Member, "c": Member, "d": Member},
		JoinedMs: map[string]int64{"a": 1, "b": 100, "c": 10_101, "left": 1}} // the time of d is not known
	for _, tt := range []struct {
		sender string
		at     int64
		want   []string
	}{{"a", 100, []string{"b", "d"}}, {"a", 101, []string{"b", "c", "d"}}, {"left", -9_999, []string{"a", "d"}}} {
		if got := g.Receivers(tt.sender, 0, tt.at); !slices.Equal(got, tt.want) {
			t.Errorf("message of %s at %d goes to %v, want %v", tt.sender, tt.at, got, tt.want)
		}
	}
}

// With versions no clock counts, except for somebody who joined between the look at
// the list and the save: the app of the sender waits for him.
func TestReceiversByVersion(t *testing.T) {
	t.Parallel()
	g := GroupAcl{Roles: map[string]Role{"a": Admin, "early": Member, "late": Member, "old": Member},
		JoinedMs:      map[string]int64{"a": 1, "early": 5_000, "late": 100, "old": 1},
		JoinedVersion: map[string]int64{"a": 1, "early": 3, "late": 4}} // old joined before there were versions
	for _, tt := range []struct {
		name        string
		version, at int64
		want        []string
	}{
		{"the clock of Group is ahead", 3, 50, []string{"early", "old"}},
		{"joined just after the message", 3, 99, []string{"early", "old"}},
		{"joined while it was saved", 3, 100, []string{"early", "late", "old"}},
		{"joined before it", 4, 50, []string{"early", "late", "old"}},
	} {
		if got := g.Receivers("a", tt.version, tt.at); !slices.Equal(got, tt.want) {
			t.Errorf("%s: goes to %v, want %v", tt.name, got, tt.want)
		}
	}
}

type lists struct {
	Copies
	acl GroupAcl
	err error
}

func (l lists) Member(context.Context, string, string) (GroupAcl, error) { return l.acl, l.err }

// service is the Group service.
type service struct{ asked int }

func (s *service) Invoke(_ context.Context, _ string, _, reply any, _ ...grpc.CallOption) error {
	s.asked++
	proto.Merge(reply.(proto.Message), &groupv1.GetStaysResponse{Stays: []*groupv1.Stay{
		{JoinedVersion: 1, JoinedAtMs: 10, LeftVersion: 4, LeftAtMs: 40}, {JoinedVersion: 6, JoinedAtMs: 60}}})
	return nil
}

func (s *service) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("no streams")
}

// Redis is enough only for somebody who has been a member since before all the messages.
func TestStays(t *testing.T) {
	t.Parallel()
	u := userlog.UserID{1}
	acl := func(version, joined int64) GroupAcl {
		return GroupAcl{Known: true, Version: version, Roles: map[string]Role{u.String(): Member},
			JoinedMs: map[string]int64{u.String(): 60}, JoinedVersion: map[string]int64{u.String(): joined}}
	}
	left := acl(9, 6)
	left.Roles = nil
	for _, tt := range []struct {
		name            string
		redis           lists
		lowest, highest int64
		asks            bool
	}{
		{"a member since before", lists{acl: acl(9, 6)}, 6, 9, false},
		{"a message from an earlier stay", lists{acl: acl(9, 6)}, 5, 9, true},
		{"an old list", lists{acl: acl(8, 6)}, 6, 9, true},
		{"he has left", lists{acl: left}, 6, 9, true},
		{"nobody knows when he joined", lists{acl: acl(9, 0)}, 6, 9, true},
		{"a message without a version", lists{acl: acl(9, 6)}, 0, 9, true},
		{"redis is empty", lists{}, 6, 9, true},
		{"redis is away", lists{err: errors.New("away")}, 6, 9, true},
	} {
		s := &service{}
		stays, err := NewChecker(tt.redis, s, s, func(string, bool) {}).Stays(t.Context(), "g", u, tt.lowest, tt.highest)
		if err != nil || s.asked > 0 != tt.asks {
			t.Errorf("%s: asked %d times, %v", tt.name, s.asked, err)
		}
		if last := stays[len(stays)-1]; last != (userlog.Stay{JoinedVersion: 6, JoinedMs: 60}) || tt.asks != (len(stays) == 2) {
			t.Errorf("%s: %v", tt.name, stays)
		}
	}
}
