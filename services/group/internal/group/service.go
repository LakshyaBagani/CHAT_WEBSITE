package group

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	// MaxMembers is the limit of the design, and of the table.
	MaxMembers = 1024
	// CheckAtOnce is how many people UserChecker takes in one call.
	CheckAtOnce = 1024
	groupsPage  = 100
)

// Store is group_db.
type Store interface {
	// Create saves a new group. If this creator has used the request id before,
	// it returns that group as it is now.
	Create(ctx context.Context, g NewGroup) (Snapshot, error)
	// Created finds the group of an earlier request. ErrNotFound if there is none.
	Created(ctx context.Context, creator UserID, request RequestID) (Snapshot, error)
	// Change locks the group, runs fn and saves what it changed together with
	// its events. Without events nothing is saved. fn can run more than once.
	Change(ctx context.Context, id ID, now time.Time, fn func(*Snapshot) ([]*Event, error)) (Snapshot, error)
	// Snapshot reads a group and its members at one moment. A deleted group has
	// no members.
	Snapshot(ctx context.Context, id ID) (Snapshot, error)
	Version(ctx context.Context, id ID) (int64, error)
	// Stays returns when a user was a member, in order, and the version of the group at
	// that moment. ErrNotFound: there never was such a group.
	Stays(ctx context.Context, id ID, u UserID) ([]Stay, int64, error)
	// ListFor returns the groups of a user in the order of their ids.
	ListFor(ctx context.Context, u UserID, after ID, limit int) ([]Summary, error)
	// Names leaves out groups that do not exist (any more).
	Names(ctx context.Context, ids []ID) (map[ID]logging.Content, error)

	// MarkSynced notes that Redis has this version. It never goes back.
	MarkSynced(ctx context.Context, id ID, version int64) error
	// MarkUnsynced makes the repair job write the group again.
	MarkUnsynced(ctx context.Context, id ID) error
	Unsynced(ctx context.Context, after ID, limit int) ([]ID, error)
	// Page returns all groups, also deleted ones, in the order of their ids.
	Page(ctx context.Context, after ID, limit int) ([]Snapshot, error)
	// RaiseVersion sets a higher version if the group still has version from.
	RaiseVersion(ctx context.Context, id ID, from, to int64) (raised bool, err error)
	// MemberIDs returns everyone who is in a group, each once, in order.
	MemberIDs(ctx context.Context, after UserID, limit int) ([]UserID, error)
}

// AccountState is what User says about a person.
type AccountState int

const (
	AccountUnknown AccountState = iota
	AccountActive
	AccountDeleted
)

// UserChecker asks the User service. It takes at most CheckAtOnce ids and
// leaves out the ones it does not know.
type UserChecker interface {
	CheckUsers(ctx context.Context, ids []UserID) (map[UserID]AccountState, error)
}

// Deps are what the service needs.
type Deps struct {
	Store      Store
	Acl        *AclSync
	Users      UserChecker
	MaxMembers int
	Metrics    *metrics.Metrics
	Now        func() time.Time
}

// Service answers the requests of the apps and removes deleted accounts.
type Service struct{ Deps }

// NewService makes it.
func NewService(d Deps) *Service { return &Service{d} }

// now has the precision of PostgreSQL, so that a group looks the same before
// and after it was saved.
func (s *Service) now() time.Time { return s.Now().UTC().Truncate(time.Microsecond) }

// The kinds of changes in the metrics.
const (
	actionCreate   = "create"
	actionAdd      = "add"
	actionRemove   = "remove"
	actionLeave    = "leave"
	actionRole     = "role"
	actionInfo     = "info"
	actionPolicies = "policies"
	actionDeleted  = "account_deleted"
)

// unconfirmed is the error of a change that is saved, but may be missing in
// Redis. The repair job or a repeat of the request completes it.
type unconfirmed struct{ err error }

func (u unconfirmed) Error() string { return "saved but not confirmed: " + u.err.Error() }
func (u unconfirmed) Unwrap() error { return u.err }

func (s *Service) count(action string, err error) {
	result := "ok"
	var refusal *Refusal
	var notConfirmed unconfirmed
	switch {
	case errors.As(err, &notConfirmed):
		result = "unconfirmed"
	case errors.As(err, &refusal):
		result = "refused"
	case err != nil:
		result = "error"
	}
	s.Metrics.Changes.WithLabelValues(action, result).Inc()
}

// confirm answers only after Redis has the snapshot.
func (s *Service) confirm(ctx context.Context, snapshot Snapshot) error {
	if err := s.Acl.Confirm(ctx, snapshot); err != nil {
		return unconfirmed{err}
	}
	return nil
}

// change saves a change and writes the member list to Redis, also when nothing
// changed: an earlier try may have been saved without being confirmed.
func (s *Service) change(ctx context.Context, action string, id ID, fn func(*Snapshot) ([]*Event, error)) (_ Snapshot, err error) {
	defer func() { s.count(action, err) }()
	snapshot, err := s.Store.Change(ctx, id, s.now(), fn)
	if err != nil {
		return Snapshot{}, err
	}
	return snapshot, s.confirm(ctx, snapshot)
}

// CreateRequest is a group as the creator wants it.
type CreateRequest struct {
	Request     RequestID
	Name        logging.Content
	Description logging.Content
	Members     []UserID
}

// Create makes a group with its creator as admin. The same request id returns
// the first group.
func (s *Service) Create(ctx context.Context, creator UserID, r CreateRequest) (_ Snapshot, err error) {
	defer func() { s.count(actionCreate, err) }()
	// First the repeat: someone in the list may have deleted their account since.
	snapshot, err := s.Store.Created(ctx, creator, r.Request)
	if errors.Is(err, ErrNotFound) {
		snapshot, err = s.create(ctx, creator, r)
	}
	if err != nil {
		return Snapshot{}, err
	}
	// A repeat shows the group as it is now, so it is only for its members.
	if _, err := snapshot.RoleOf(creator); err != nil {
		return Snapshot{}, err
	}
	return snapshot, s.confirm(ctx, snapshot)
}

func (s *Service) create(ctx context.Context, creator UserID, r CreateRequest) (Snapshot, error) {
	others := unique(r.Members)
	others = slices.DeleteFunc(others, func(u UserID) bool { return u == creator })
	if len(others) == 0 || len(others) >= s.MaxMembers {
		return Snapshot{}, Refuse(Invalid, fmt.Sprintf("member_ids must have 1 to %d other people.", s.MaxMembers-1))
	}
	states, err := s.Users.CheckUsers(ctx, append([]UserID{creator}, others...))
	if err != nil {
		return Snapshot{}, err
	}
	if states[creator] != AccountActive { // the token outlived the account
		return Snapshot{}, Refuse(Unauthenticated, "Log in again.")
	}
	if err := allActive(states, others); err != nil {
		return Snapshot{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Snapshot{}, fmt.Errorf("new id: %w", err)
	}
	return s.Store.Create(ctx, NewGroup{ID: ID{id}, Request: r.Request, Creator: creator, Name: r.Name,
		Description: r.Description, Others: others, CreatedAt: s.now()})
}

func allActive(states map[UserID]AccountState, users []UserID) error {
	for _, u := range users {
		if states[u] != AccountActive {
			return Refuse(UnknownUser, "Not all of these people have an account.")
		}
	}
	return nil
}

func unique(ids []UserID) []UserID {
	seen := make(map[UserID]bool, len(ids))
	var out []UserID
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// Get returns a group to one of its members.
func (s *Service) Get(ctx context.Context, caller UserID, id ID) (Snapshot, error) {
	snapshot, err := s.Store.Snapshot(ctx, id)
	if err != nil {
		return Snapshot{}, err
	}
	if _, err := snapshot.RoleOf(caller); err != nil {
		return Snapshot{}, err
	}
	return snapshot, nil
}

// List returns the caller's groups after a given one.
func (s *Service) List(ctx context.Context, caller UserID, after ID, limit int) ([]Summary, error) {
	return s.Store.ListFor(ctx, caller, after, limit)
}

// Add adds people to a group.
func (s *Service) Add(ctx context.Context, actor UserID, id ID, users []UserID) (Snapshot, error) {
	// Check the permission before asking about other people's accounts. Change
	// checks it again.
	before, err := s.Store.Snapshot(ctx, id)
	if err == nil {
		err = before.MayAdd(actor)
	}
	var states map[UserID]AccountState
	if err == nil {
		users = unique(users)
		states, err = s.Users.CheckUsers(ctx, users)
	}
	if err == nil {
		err = allActive(states, users)
	}
	if err != nil {
		s.count(actionAdd, err)
		return Snapshot{}, err
	}
	now := s.now()
	return s.change(ctx, actionAdd, id, func(g *Snapshot) ([]*Event, error) { return g.Add(actor, users, s.MaxMembers, now) })
}

// Remove takes target out of the group. If it is the actor, they leave.
func (s *Service) Remove(ctx context.Context, actor UserID, id ID, target UserID) error {
	action := actionRemove
	if actor == target {
		action = actionLeave
	}
	_, err := s.change(ctx, action, id, func(g *Snapshot) ([]*Event, error) { return g.Remove(actor, target) })
	return err
}

// SetRole changes the role of a member.
func (s *Service) SetRole(ctx context.Context, actor UserID, id ID, target UserID, role Role) error {
	_, err := s.change(ctx, actionRole, id, func(g *Snapshot) ([]*Event, error) { return g.SetRole(actor, target, role) })
	return err
}

// SetInfo changes the name and the description.
func (s *Service) SetInfo(ctx context.Context, actor UserID, id ID, c InfoChange) (Snapshot, error) {
	return s.change(ctx, actionInfo, id, func(g *Snapshot) ([]*Event, error) { return g.SetInfo(actor, c) })
}

// SetPolicies changes who may do what.
func (s *Service) SetPolicies(ctx context.Context, actor UserID, id ID, c PolicyChange) (Snapshot, error) {
	return s.change(ctx, actionPolicies, id, func(g *Snapshot) ([]*Event, error) { return g.SetPolicies(actor, c) })
}

// LeaveAll takes a deleted account out of all its groups. It can be repeated.
func (s *Service) LeaveAll(ctx context.Context, u UserID) error {
	for after := (ID{}); ; {
		list, err := s.Store.ListFor(ctx, u, after, groupsPage)
		if err != nil {
			return err
		}
		for _, g := range list {
			_, err := s.change(ctx, actionDeleted, g.ID, func(g *Snapshot) ([]*Event, error) { return g.RemoveDeletedUser(u), nil })
			// Saved is enough here: nobody waits for a confirmation, and the
			// repair job writes what Redis did not take.
			var notConfirmed unconfirmed
			if err != nil && !errors.As(err, &notConfirmed) {
				return err
			}
		}
		if len(list) < groupsPage {
			return nil
		}
		after = list[len(list)-1].ID
	}
}

// RemoveDeleted asks User about every member and takes out those whose account
// is gone. It finds people who were added while their account was being deleted.
func (s *Service) RemoveDeleted(ctx context.Context) error {
	for after := (UserID{}); ; {
		ids, err := s.Store.MemberIDs(ctx, after, CheckAtOnce)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		states, err := s.Users.CheckUsers(ctx, ids)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if states[id] == AccountDeleted {
				if err := s.LeaveAll(ctx, id); err != nil {
					return err
				}
			}
		}
		after = ids[len(ids)-1]
	}
}
