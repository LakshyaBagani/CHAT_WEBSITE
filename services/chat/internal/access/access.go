// Package access checks blocks and group membership. It asks Redis first, and
// the User or Group service if Redis does not know. If neither answers, the
// check fails: it never guesses.
package access

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// ErrNotFound means that there is no such user or group.
var ErrNotFound = errors.New("does not exist")

// UserAcl is what one user says about another.
type UserAcl struct {
	Known   bool // false: not in Redis
	Active  bool // false: the account is deleted
	Blocked bool // this user blocked the other one
}

// Role is a member's role in a group. Empty: not a member.
type Role string

const (
	Member Role = "member"
	Admin  Role = "admin"
)

// GroupAcl is a group's members, or those that were asked for.
type GroupAcl struct {
	Known      bool // false: not in Redis
	Version    int64
	AdminsOnly bool
	Roles      map[string]Role
	// JoinedMs is when members joined. Those whose time is not known are not in it.
	JoinedMs map[string]int64
	// JoinedVersion is the first version of the group with a member. Not known for
	// those who joined before the Group service noted it.
	JoinedVersion map[string]int64
}

// clockSlack is only for members whose JoinedVersion is not known. It is how much the
// clocks of the Group and the Chat servers can differ. Without it, the first message of
// a new group could be for nobody.
const clockSlack = 10_000 // ms

// Receivers are the members who get a message that sender sent to the group, in
// order: those who had joined before and are still there. version is that of the
// member list that allowed the message, and sentAtMs is when it was saved.
//
// The version needs no clock. But between the look at the list and the save somebody
// can join. By the clock he was there first, so the app of the sender waits for his
// tick, and he must get the message. One of whom nothing is known counts too.
func (g GroupAcl) Receivers(sender string, version, sentAtMs int64) []string {
	users := make([]string, 0, len(g.Roles))
	for u := range g.Roles {
		if u != sender && g.wasThere(u, version, sentAtMs) {
			users = append(users, u)
		}
	}
	slices.Sort(users)
	return users
}

func (g GroupAcl) wasThere(user string, version, sentAtMs int64) bool {
	joined := g.JoinedVersion[user]
	if joined == 0 || version == 0 {
		return g.JoinedMs[user] <= sentAtMs+clockSlack
	}
	return joined <= version || g.JoinedMs[user] <= sentAtMs
}

// Copies are the lists in Redis.
type Copies interface {
	// Pair returns what a says about b, and b about a.
	Pair(ctx context.Context, a, b string) (ofA, ofB UserAcl, err error)
	// Members returns the roles of some users.
	Members(ctx context.Context, group string, users []string) (GroupAcl, error)
	AllMembers(ctx context.Context, group string) (GroupAcl, error)
	// Member is Members for one user, and also says when he joined.
	Member(ctx context.Context, group, user string) (GroupAcl, error)
}

// Checker answers who may do what.
type Checker struct {
	copies     Copies
	users      userv1.UserServiceClient
	groups     groupv1.GroupServiceClient
	userGuard  *clients.Guard
	groupGuard *clients.Guard
}

// NewChecker makes a checker. setBreaker reports the state of the breakers.
func NewChecker(c Copies, users, groups grpc.ClientConnInterface, setBreaker func(string, bool)) *Checker {
	return &Checker{
		copies: c, users: userv1.NewUserServiceClient(users), groups: groupv1.NewGroupServiceClient(groups),
		userGuard:  clients.NewGuard("user", func(open bool) { setBreaker("user", open) }),
		groupGuard: clients.NewGuard("group", func(open bool) { setBreaker("group", open) }),
	}
}

// Direct returns what each of two people says about the other. ErrNotFound: b
// does not exist.
func (c *Checker) Direct(ctx context.Context, a, b string) (ofA, ofB UserAcl, err error) {
	ofA, ofB, err = c.copies.Pair(ctx, a, b)
	if err != nil {
		return ofA, ofB, err
	}
	if !ofB.Known {
		if ofB, err = c.loadUser(ctx, b, a); err != nil {
			return ofA, ofB, err
		}
	}
	if !ofA.Known {
		if ofA, err = c.loadUser(ctx, a, b); errors.Is(err, ErrNotFound) {
			return UserAcl{Known: true}, ofB, nil // not active
		}
	}
	return ofA, ofB, err
}

func (c *Checker) loadUser(ctx context.Context, user, other string) (UserAcl, error) {
	var resp *userv1.LoadUserAclResponse
	err := c.userGuard.Call(ctx, clients.Usual, func(ctx context.Context) (err error) {
		resp, err = c.users.LoadUserAcl(ctx, &userv1.LoadUserAclRequest{UserId: user})
		return err
	})
	if err != nil {
		return UserAcl{}, fmt.Errorf("load block list: %w", notFound(err))
	}
	acl := UserAcl{Known: true, Active: resp.State == userv1.UserState_USER_STATE_ACTIVE}
	for _, id := range resp.BlockedUserIds {
		acl.Blocked = acl.Blocked || id == other
	}
	return acl, nil
}

// Members returns the roles of some users in a group. ErrNotFound: there is no
// such group.
func (c *Checker) Members(ctx context.Context, group string, users ...string) (GroupAcl, error) {
	g, err := c.copies.Members(ctx, group, users)
	if err != nil || g.Known {
		return g, err
	}
	return c.loadGroup(ctx, group)
}

// AllMembers returns the members at this moment. If Redis has an older version
// than atLeast, it is loaded again.
func (c *Checker) AllMembers(ctx context.Context, group string, atLeast int64) (GroupAcl, error) {
	g, err := c.copies.AllMembers(ctx, group)
	if err != nil || g.Known && g.Version >= atLeast {
		return g, err
	}
	if g, err = c.loadGroup(ctx, group); err == nil && g.Version < atLeast {
		return g, fmt.Errorf("the group is at version %d, want %d", g.Version, atLeast)
	}
	return g, err
}

func (c *Checker) loadGroup(ctx context.Context, group string) (GroupAcl, error) {
	var resp *groupv1.LoadGroupAclResponse
	err := c.groupGuard.Call(ctx, clients.Usual, func(ctx context.Context) (err error) {
		resp, err = c.groups.LoadGroupAcl(ctx, &groupv1.LoadGroupAclRequest{GroupId: group})
		return err
	})
	if err != nil {
		return GroupAcl{}, fmt.Errorf("load members: %w", notFound(err))
	}
	g := GroupAcl{Known: true, Version: resp.Version, AdminsOnly: resp.SendPolicy == groupv1.Policy_POLICY_ADMINS,
		Roles: map[string]Role{}, JoinedMs: map[string]int64{}, JoinedVersion: map[string]int64{}}
	for _, m := range resp.Members {
		if m.JoinedAtMs > 0 {
			g.JoinedMs[m.UserId] = m.JoinedAtMs
		}
		if m.JoinedVersion > 0 {
			g.JoinedVersion[m.UserId] = m.JoinedVersion
		}
		g.Roles[m.UserId] = Member
		if m.Role == groupv1.Role_ROLE_ADMIN {
			g.Roles[m.UserId] = Admin
		}
	}
	return g, nil
}

// Stays implements actor.Memberships. For somebody who is still a member since before
// all of these messages, Redis is enough. After a new join it knows only that one.
func (c *Checker) Stays(ctx context.Context, group string, u userlog.UserID, lowest, highest int64) ([]userlog.Stay, error) {
	user := u.String()
	if lowest > 0 {
		g, err := c.copies.Member(ctx, group, user)
		joined := g.JoinedVersion[user]
		if err == nil && g.Known && g.Version >= highest && g.Roles[user] != "" && joined > 0 && joined <= lowest {
			return []userlog.Stay{{JoinedVersion: joined, JoinedMs: g.JoinedMs[user]}}, nil
		}
	}
	var resp *groupv1.GetStaysResponse
	err := c.groupGuard.Call(ctx, clients.Usual, func(ctx context.Context) (err error) {
		resp, err = c.groups.GetStays(ctx, &groupv1.GetStaysRequest{GroupId: group, UserId: user})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("read when somebody was a member: %w", notFound(err))
	}
	stays := make([]userlog.Stay, len(resp.Stays))
	for i, s := range resp.Stays {
		stays[i] = userlog.Stay{JoinedVersion: s.JoinedVersion, JoinedMs: s.JoinedAtMs, LeftVersion: s.LeftVersion, LeftMs: s.LeftAtMs}
	}
	return stays, nil
}

func notFound(err error) error {
	if status.Code(err) == codes.NotFound {
		return ErrNotFound
	}
	return err
}

// Devices implements actor.DeviceLister.
func (c *Checker) Devices(ctx context.Context, u userlog.UserID) ([]userlog.Listed, error) {
	var resp *userv1.ListDevicesResponse
	err := c.userGuard.Call(ctx, clients.Usual, func(ctx context.Context) (err error) {
		resp, err = c.users.ListDevices(ctx, &userv1.ListDevicesRequest{UserId: u.String()})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	var list []userlog.Listed
	for _, d := range resp.Devices {
		list = append(list, userlog.Listed{ID: d.DeviceId, Kind: d.Kind, Active: d.State == userv1.DeviceState_DEVICE_STATE_ACTIVE})
	}
	return list, nil
}
