package storetest

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// NewUser makes the id of a person.
func NewUser() group.UserID { return group.UserID{UUID: uuid.Must(uuid.NewV7())} }

// NewGroup describes a group of these people. The first one creates it.
func NewGroup(users ...group.UserID) group.NewGroup {
	return group.NewGroup{
		ID: group.ID{UUID: uuid.Must(uuid.NewV7())}, Request: group.RequestID{UUID: uuid.New()}, Creator: users[0], Others: users[1:],
		Name: logging.NewSecret("Trip"), Description: logging.NewSecret("Two\nlines"), CreatedAt: time.UnixMilli(1_700_000_000_000).UTC(),
	}
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %+v, want %+v", what, got, want)
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// inUTC makes times comparable: a database returns them in local time.
func inUTC(s group.Snapshot) group.Snapshot {
	s = s.Clone()
	if len(s.Members) == 0 {
		s.Members = nil // as good as an empty list
	}
	s.CreatedAt = s.CreatedAt.UTC()
	for i := range s.Members {
		s.Members[i].JoinedAt = s.Members[i].JoinedAt.UTC()
	}
	return s
}

// Run checks that an empty store behaves as group.Store says.
func Run(t *testing.T, store group.Store) {
	ctx := t.Context()
	a, b, c := NewUser(), NewUser(), NewUser()
	created := NewGroup(a, b)
	id, now := created.ID, created.CreatedAt.Add(time.Hour)

	read := func(id group.ID) group.Snapshot {
		t.Helper()
		s, err := store.Snapshot(ctx, id)
		check(t, err)
		return inUTC(s)
	}
	change := func(fn func(*group.Snapshot) ([]*group.Event, error)) group.Snapshot {
		t.Helper()
		s, err := store.Change(ctx, id, now, fn)
		check(t, err)
		equal(t, "the saved group", read(id), inUTC(s))
		return s
	}

	if _, err := store.Snapshot(ctx, id); !errors.Is(err, group.ErrNotFound) {
		t.Fatalf("a missing group: %v", err)
	}
	if _, err := store.Version(ctx, id); !errors.Is(err, group.ErrNotFound) {
		t.Fatalf("the version of a missing group: %v", err)
	}
	if _, err := store.Created(ctx, a, created.Request); !errors.Is(err, group.ErrNotFound) {
		t.Fatalf("a request not made: %v", err)
	}
	first, err := store.Create(ctx, created)
	check(t, err)
	equal(t, "the new group", read(id), inUTC(first))
	equal(t, "version", first.Version, int64(1))

	repeat := NewGroup(a, c)
	repeat.Request = created.Request
	again, err := store.Create(ctx, repeat)
	check(t, err)
	equal(t, "the same request", again.ID, id)
	again, err = store.Created(ctx, a, created.Request)
	check(t, err)
	equal(t, "the group of the request", inUTC(again), inUTC(first))

	s := change(func(g *group.Snapshot) ([]*group.Event, error) { return g.Add(a, []group.UserID{c}, 3, now) })
	equal(t, "version", s.Version, int64(2))
	equal(t, "the last to join", s.Members[2].User, c)
	s = change(func(g *group.Snapshot) ([]*group.Event, error) { return g.SetRole(a, c, group.RoleAdmin) })
	equal(t, "version", s.Version, int64(3))

	// Neither a refusal nor a change without events is saved.
	refusal := group.Refuse(group.Forbidden, "no")
	_, err = store.Change(ctx, id, now, func(g *group.Snapshot) ([]*group.Event, error) {
		g.Members = nil
		return nil, refusal
	})
	if !errors.Is(err, refusal) {
		t.Fatalf("a refused change: %v", err)
	}
	s = change(func(g *group.Snapshot) ([]*group.Event, error) {
		g.Members[0].Role = group.RoleMember
		return nil, nil
	})
	equal(t, "version", s.Version, int64(3))
	equal(t, "admin", s.Members[slices.IndexFunc(s.Members, func(m group.Member) bool { return m.User == a })].Role, group.RoleAdmin)

	// Lists.
	second := NewGroup(b, c)
	_, err = store.Create(ctx, second)
	check(t, err)
	list, err := store.ListFor(ctx, c, group.ID{}, 10)
	check(t, err)
	equal(t, "groups of c", list, []group.Summary{
		{ID: id, Name: created.Name, Version: 3, MemberCount: 3, Role: group.RoleAdmin},
		{ID: second.ID, Name: second.Name, Version: 1, MemberCount: 2, Role: group.RoleMember},
	})
	list, err = store.ListFor(ctx, c, id, 10)
	check(t, err)
	equal(t, "groups after the first", len(list), 1)
	list, err = store.ListFor(ctx, c, group.ID{}, 1)
	check(t, err)
	equal(t, "at most one group", len(list), 1)
	users, err := store.MemberIDs(ctx, group.UserID{}, 10)
	check(t, err)
	equal(t, "everyone", users, []group.UserID{a, b, c})
	users, err = store.MemberIDs(ctx, a, 1)
	check(t, err)
	equal(t, "one after a", users, []group.UserID{b})
	page, err := store.Page(ctx, group.ID{}, 10)
	check(t, err)
	equal(t, "groups in a page", len(page), 2)
	equal(t, "first of the page", inUTC(page[0]), read(id))
	page, err = store.Page(ctx, id, 1)
	check(t, err)
	equal(t, "second page", page[0].ID, second.ID)

	// What Redis has.
	unsynced := func() []group.ID {
		t.Helper()
		ids, err := store.Unsynced(ctx, group.ID{}, 10)
		check(t, err)
		return ids
	}
	equal(t, "unsynced", unsynced(), []group.ID{id, second.ID})
	check(t, store.MarkSynced(ctx, id, 2))
	equal(t, "unsynced after an old version", len(unsynced()), 2)
	check(t, store.MarkSynced(ctx, id, 3))
	check(t, store.MarkSynced(ctx, id, 2)) // does not go back
	equal(t, "unsynced", unsynced(), []group.ID{second.ID})
	check(t, store.MarkUnsynced(ctx, id))
	equal(t, "unsynced again", len(unsynced()), 2)
	raised, err := store.RaiseVersion(ctx, id, 2, 10)
	check(t, err)
	equal(t, "raised from an old version", raised, false)
	raised, err = store.RaiseVersion(ctx, id, 3, 10)
	check(t, err)
	equal(t, "raised", raised, true)
	version, err := store.Version(ctx, id)
	check(t, err)
	equal(t, "version", version, int64(10))

	// Who was a member, and when.
	stays := func(u group.UserID) []group.Stay {
		t.Helper()
		stays, _, err := store.Stays(ctx, id, u)
		check(t, err)
		for i := range stays {
			stays[i].JoinedAt, stays[i].LeftAt = stays[i].JoinedAt.UTC(), stays[i].LeftAt.UTC()
		}
		return stays
	}
	if _, _, err := store.Stays(ctx, group.ID{UUID: uuid.New()}, a); !errors.Is(err, group.ErrNotFound) {
		t.Fatalf("the stays in a missing group: %v", err)
	}
	equal(t, "a stay that lasts", stays(c), []group.Stay{{JoinedAt: now.UTC(), JoinedVersion: 2}})
	equal(t, "stays of a stranger", len(stays(NewUser())), 0)
	s = change(func(g *group.Snapshot) ([]*group.Event, error) { return g.Remove(a, c) })
	once := group.Stay{JoinedAt: now.UTC(), JoinedVersion: 2, LeftAt: now.UTC(), LeftVersion: s.Version}
	equal(t, "a stay that ended", stays(c), []group.Stay{once})
	now = now.Add(time.Hour)
	s = change(func(g *group.Snapshot) ([]*group.Event, error) { return g.Add(a, []group.UserID{c}, 3, now) })
	equal(t, "back again", stays(c), []group.Stay{once, {JoinedAt: now.UTC(), JoinedVersion: s.Version}})
	_, version, err = store.Stays(ctx, id, c)
	check(t, err)
	equal(t, "the version with the stays", version, s.Version)

	// Everyone leaves.
	for _, u := range []group.UserID{a, b, c} {
		s = change(func(g *group.Snapshot) ([]*group.Event, error) { return g.Remove(u, u) })
	}
	equal(t, "deleted", s.Deleted, true)
	equal(t, "members", len(s.Members), 0)
	equal(t, "stays in a deleted group", len(stays(c)), 2)
	names, err := store.Names(ctx, []group.ID{id, second.ID, {UUID: uuid.New()}})
	check(t, err)
	equal(t, "names", names, map[group.ID]logging.Content{second.ID: second.Name})
}
