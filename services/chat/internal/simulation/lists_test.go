package simulation

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// lists are the blocks and the members of groups, as they were until a moment.
type lists struct {
	until    time.Time
	blocked  map[[2]string]bool
	groups   map[string][]string
	versions map[string]int64
}

// change changes the lists. Answers from Redis can show the old ones for as long
// as staleBy says. w.mu is held.
func (w *world) change(what, who string, do func()) {
	if w.staleBy > 0 {
		w.past = append(w.past, lists{until: time.Now(), blocked: maps.Clone(w.blocked), groups: maps.Clone(w.groups), versions: maps.Clone(w.versions)})
	}
	w.noted(event{what: "the lists", fault: what, user: who})
	do()
}

// block changes a block, and tells the oracle. Tests must not do it another way.
// The User service answers when Redis has the change everywhere.
func (w *world) block(who, whom string, on bool) {
	done := w.seen.Block(who, whom, on)
	what := "a block ends"
	if on {
		what = "a block begins"
	}
	w.set(func() { w.change(what, who, func() { w.blocked[[2]string{who, whom}] = on }) })
	w.everywhere(done)
}

// member lets somebody join or leave a group, and tells the oracle.
func (w *world) member(group, user string, in bool) {
	done := w.seen.Members(group, user, in)
	what := "leaves a group"
	if in {
		what = "joins a group"
	}
	w.set(func() {
		w.change(what, user, func() {
			users := slices.DeleteFunc(slices.Clone(w.groups[group]), func(u string) bool { return u == user })
			if in {
				users = append(users, user)
			}
			w.groups[group] = users
			w.versions[group]++
			w.stay(group, user, in)
		})
	})
	w.everywhere(done)
}

// stay notes that somebody joins or leaves now. w.mu is held.
func (w *world) stay(group, user string, in bool) {
	if w.stays[group] == nil {
		w.stays[group] = map[string][]userlog.Stay{}
	}
	list, version, now := w.stays[group][user], 1+w.versions[group], time.Now().UnixMilli()
	if n := len(list); n > 0 && list[n-1].LeftVersion == 0 {
		if !in {
			list[n-1].LeftVersion, list[n-1].LeftMs = version, now
		}
		return
	}
	if in {
		w.stays[group][user] = append(list, userlog.Stay{JoinedVersion: version, JoinedMs: now})
	}
}

// wasOutside tells whether an answer of the last seconds could say that a user is
// not in a group.
func (w *world) wasOutside(group, user string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.groups[group] == nil {
		return false
	}
	recent := time.Now().Add(-w.staleBy - 5*time.Second)
	return !slices.Contains(w.groups[group], user) || slices.ContainsFunc(w.past, func(old lists) bool {
		return old.until.After(recent) && !slices.Contains(old.groups[group], user)
	})
}

// everywhere calls done when no answer can show the old lists any more.
func (w *world) everywhere(done func()) {
	w.mu.Lock()
	wait := w.staleBy
	w.mu.Unlock()
	time.Sleep(wait)
	done()
}

// seenLists returns the lists as an answer shows them now, or a moment ago. w.mu is
// held.
func (w *world) seenLists() lists {
	if w.staleBy > 0 {
		at := time.Now().Add(-time.Duration(w.rnd.Int64N(int64(w.staleBy))))
		for _, old := range w.past { // in order
			if old.until.After(at) {
				w.n["an old list"]++
				return old
			}
		}
	}
	return lists{blocked: w.blocked, groups: w.groups, versions: w.versions}
}

// redis implements access.Copies.
type redis struct{ w *world }

func (r redis) Pair(_ context.Context, one, other string) (a, b access.UserAcl, err error) {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()
	if r.w.redisIsEmpty() {
		return a, b, nil
	}
	l := r.w.seenLists()
	acl := func(u, other string) access.UserAcl {
		return access.UserAcl{Known: true, Active: true, Blocked: l.blocked[[2]string{u, other}]}
	}
	return acl(one, other), acl(other, one), nil
}

func (r redis) Members(ctx context.Context, group string, _ []string) (access.GroupAcl, error) {
	return r.AllMembers(ctx, group)
}

func (r redis) Member(ctx context.Context, group, _ string) (access.GroupAcl, error) {
	return r.AllMembers(ctx, group)
}

func (r redis) AllMembers(_ context.Context, group string) (access.GroupAcl, error) {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()
	if time.Now().Before(r.w.noLists) {
		return access.GroupAcl{}, errors.New("redis is away")
	}
	if r.w.redisIsEmpty() {
		return access.GroupAcl{}, nil
	}
	l := r.w.seenLists()
	g := access.GroupAcl{Known: true, Version: 1 + l.versions[group], Roles: map[string]access.Role{}}
	g.JoinedVersion, g.JoinedMs = map[string]int64{}, map[string]int64{}
	for _, u := range l.groups[group] {
		g.Roles[u] = access.Member
		for _, s := range r.w.stays[group][u] {
			if s.JoinedVersion <= g.Version { // it can be an old list
				g.JoinedVersion[u], g.JoinedMs[u] = s.JoinedVersion, s.JoinedMs
			}
		}
	}
	return g, nil
}

// directory is the connection to the User and the Group service. They know the
// newest lists. Chat asks them when Redis has nothing, or something too old.
type directory struct{ w *world }

func (d directory) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, status.Error(codes.Unimplemented, "no streams")
}

func (d directory) Invoke(_ context.Context, method string, request, reply any, _ ...grpc.CallOption) error {
	d.w.sleep(time.Millisecond, 3*time.Millisecond)
	d.w.mu.Lock()
	defer d.w.mu.Unlock()
	d.w.n["asked another service"]++
	switch r := request.(type) {
	case *userv1.LoadUserAclRequest:
		answer := &userv1.LoadUserAclResponse{State: userv1.UserState_USER_STATE_ACTIVE}
		for pair, on := range d.w.blocked {
			if on && pair[0] == r.UserId {
				answer.BlockedUserIds = append(answer.BlockedUserIds, pair[1])
			}
		}
		proto.Merge(reply.(proto.Message), answer)
	case *groupv1.LoadGroupAclRequest:
		if time.Now().Before(d.w.noLists) {
			return status.Error(codes.Unavailable, "the Group service is away")
		}
		answer := &groupv1.LoadGroupAclResponse{Version: 1 + d.w.versions[r.GroupId]}
		for _, u := range d.w.groups[r.GroupId] {
			m := &groupv1.Member{UserId: u, Role: groupv1.Role_ROLE_MEMBER}
			if stays := d.w.stays[r.GroupId][u]; len(stays) > 0 {
				m.JoinedVersion, m.JoinedAtMs = stays[len(stays)-1].JoinedVersion, stays[len(stays)-1].JoinedMs
			}
			answer.Members = append(answer.Members, m)
		}
		proto.Merge(reply.(proto.Message), answer)
	case *groupv1.GetStaysRequest:
		if time.Now().Before(d.w.noLists) {
			return status.Error(codes.Unavailable, "the Group service is away")
		}
		answer := &groupv1.GetStaysResponse{Version: 1 + d.w.versions[r.GroupId]}
		for _, s := range d.w.stays[r.GroupId][r.UserId] {
			answer.Stays = append(answer.Stays, &groupv1.Stay{JoinedVersion: s.JoinedVersion, JoinedAtMs: s.JoinedMs, LeftVersion: s.LeftVersion, LeftAtMs: s.LeftMs})
		}
		proto.Merge(reply.(proto.Message), answer)
	default:
		return status.Error(codes.Unimplemented, method)
	}
	return nil
}
