package group

import (
	"cmp"
	"slices"
	"time"

	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// Event says what changed and who did it. The store adds the rest: ids, version
// and time.
type Event = groupv1.GroupEvent

// The methods below change the snapshot and return what happened. No events
// mean that everything was so already. With an error nothing has changed.

// find returns the position of a member, or -1.
func (s *Snapshot) find(u UserID) int {
	return slices.IndexFunc(s.Members, func(m Member) bool { return m.User == u })
}

// RoleOf returns the role of a member. ErrNotFound if u is not in the group.
func (s *Snapshot) RoleOf(u UserID) (Role, error) {
	i := s.find(u)
	if i < 0 {
		return "", ErrNotFound
	}
	return s.Members[i].Role, nil
}

// allow checks that u may do what the policy is about.
func (s *Snapshot) allow(u UserID, p Policy) error {
	role, err := s.RoleOf(u)
	if err != nil {
		return err
	}
	if role != RoleAdmin && p != PolicyAll {
		return Refuse(Forbidden, "Only admins can do this.")
	}
	return nil
}

func (s *Snapshot) admins() int {
	n := 0
	for _, m := range s.Members {
		if m.Role == RoleAdmin {
			n++
		}
	}
	return n
}

// MayAdd checks that actor may add members.
func (s *Snapshot) MayAdd(actor UserID) error { return s.allow(actor, s.AddMembersPolicy) }

// Add adds people as members. Those who are in the group already are skipped.
// All of them join, or none.
func (s *Snapshot) Add(actor UserID, users []UserID, limit int, now time.Time) ([]*Event, error) {
	if err := s.MayAdd(actor); err != nil {
		return nil, err
	}
	known := make(map[UserID]bool, len(s.Members)+len(users))
	for _, m := range s.Members {
		known[m.User] = true
	}
	var added []Member
	for _, u := range users {
		if !known[u] {
			known[u] = true
			added = append(added, Member{User: u, Role: RoleMember, JoinedAt: now, JoinedVersion: s.Version + 1})
		}
	}
	if len(added) == 0 {
		return nil, nil
	}
	if len(s.Members)+len(added) > limit {
		return nil, Refuse(GroupFull, "The group has no room for so many people.")
	}
	s.Members = append(s.Members, added...)
	sortMembers(s.Members)
	names := make([]string, len(added))
	for i, m := range added {
		names[i] = m.User.String()
	}
	return []*Event{{ActorId: actor.String(), Change: &groupv1.GroupEvent_MembersAdded{
		MembersAdded: &groupv1.MembersAdded{UserIds: names}}}}, nil
}

// sortMembers puts the one who joined first in front. People who joined
// together are sorted by id, so that every server finds the same order.
func sortMembers(list []Member) {
	slices.SortFunc(list, func(a, b Member) int {
		return cmp.Or(a.JoinedAt.Compare(b.JoinedAt), slices.Compare(a.User.UUID[:], b.User.UUID[:]))
	})
}

// Remove takes target out: an admin can remove anyone, and everyone can leave.
// Someone who left already can "leave" again: the repeat of a request whose
// answer was lost must succeed.
func (s *Snapshot) Remove(actor, target UserID) ([]*Event, error) {
	if actor != target {
		if err := s.allow(actor, PolicyAdmins); err != nil {
			return nil, err
		}
	}
	return s.drop(actor.String(), target, actor == target), nil
}

// RemoveDeletedUser takes out someone whose account is gone. Nobody did it, so
// the event has no actor.
func (s *Snapshot) RemoveDeletedUser(target UserID) []*Event { return s.drop("", target, true) }

// drop removes a member. If no admin is left, the member who joined first
// becomes one. If nobody is left, the group is deleted.
func (s *Snapshot) drop(actor string, target UserID, left bool) []*Event {
	i := s.find(target)
	if i < 0 {
		return nil
	}
	s.Members = slices.Delete(s.Members, i, i+1)
	events := []*Event{{ActorId: actor, Change: &groupv1.GroupEvent_MembersRemoved{
		MembersRemoved: &groupv1.MembersRemoved{UserIds: []string{target.String()}, Left: left}}}}
	switch {
	case len(s.Members) == 0:
		s.Deleted = true
		events = append(events, &Event{ActorId: actor, Change: &groupv1.GroupEvent_Deleted{Deleted: &groupv1.GroupDeleted{}}})
	case s.admins() == 0:
		s.Members[0].Role = RoleAdmin
		events = append(events, roleChanged("", s.Members[0])) // the system chose
	}
	return events
}

func roleChanged(actor string, m Member) *Event {
	return &Event{ActorId: actor, Change: &groupv1.GroupEvent_RoleChanged{
		RoleChanged: &groupv1.RoleChanged{UserId: m.User.String(), Role: m.Role.Proto()}}}
}

// SetRole makes a member an admin, or an admin a member. An admin who gave up
// the role can do so again: the repeat of a request must succeed.
func (s *Snapshot) SetRole(actor, target UserID, role Role) ([]*Event, error) {
	if own, err := s.RoleOf(actor); err == nil && actor == target && own == role {
		return nil, nil
	}
	if err := s.allow(actor, PolicyAdmins); err != nil {
		return nil, err
	}
	i := s.find(target)
	if i < 0 {
		return nil, Refuse(NotFound, "This person is not in the group.")
	}
	if s.Members[i].Role == role {
		return nil, nil
	}
	if role != RoleAdmin && s.admins() == 1 {
		return nil, Refuse(LastAdmin, "The group needs an admin. Choose another one first.")
	}
	s.Members[i].Role = role
	return []*Event{roleChanged(actor.String(), s.Members[i])}, nil
}

// InfoChange has the new texts. Nil fields stay as they are.
type InfoChange struct {
	Name        *logging.Content
	Description *logging.Content
}

// SetInfo changes the name and the description.
func (s *Snapshot) SetInfo(actor UserID, change InfoChange) ([]*Event, error) {
	if err := s.allow(actor, s.EditInfoPolicy); err != nil {
		return nil, err
	}
	before := s.Group
	set(&s.Name, change.Name)
	set(&s.Description, change.Description)
	if s.Group == before {
		return nil, nil
	}
	return []*Event{{ActorId: actor.String(), Change: &groupv1.GroupEvent_InfoChanged{
		InfoChanged: &groupv1.InfoChanged{Name: s.Name.Reveal(), Description: s.Description.Reveal()}}}}, nil
}

// PolicyChange has the new policies. Nil fields stay as they are.
type PolicyChange struct {
	Send       *Policy
	EditInfo   *Policy
	AddMembers *Policy
}

// SetPolicies changes who may do what.
func (s *Snapshot) SetPolicies(actor UserID, change PolicyChange) ([]*Event, error) {
	if err := s.allow(actor, PolicyAdmins); err != nil {
		return nil, err
	}
	before := s.Group
	set(&s.SendPolicy, change.Send)
	set(&s.EditInfoPolicy, change.EditInfo)
	set(&s.AddMembersPolicy, change.AddMembers)
	if s.Group == before {
		return nil, nil
	}
	return []*Event{{ActorId: actor.String(), Change: &groupv1.GroupEvent_PolicyChanged{PolicyChanged: &groupv1.PolicyChanged{
		SendPolicy: s.SendPolicy.Proto(), EditInfoPolicy: s.EditInfoPolicy.Proto(), AddMembersPolicy: s.AddMembersPolicy.Proto(),
	}}}}, nil
}

func set[T any](field *T, value *T) {
	if value != nil {
		*field = *value
	}
}

// Start returns the first version of a new group and its event. The creator is
// the admin.
func (n NewGroup) Start() (Snapshot, *Event) {
	s := Snapshot{
		Group: Group{ID: n.ID, Name: n.Name, Description: n.Description, Version: 1, CreatedAt: n.CreatedAt,
			SendPolicy: PolicyAll, EditInfoPolicy: PolicyAll, AddMembersPolicy: PolicyAdmins},
		Members: []Member{{User: n.Creator, Role: RoleAdmin, JoinedAt: n.CreatedAt, JoinedVersion: 1}},
	}
	for _, u := range n.Others {
		s.Members = append(s.Members, Member{User: u, Role: RoleMember, JoinedAt: n.CreatedAt, JoinedVersion: 1})
	}
	sortMembers(s.Members)
	names := make([]string, len(s.Members))
	for i, m := range s.Members {
		names[i] = m.User.String()
	}
	return s, &Event{ActorId: n.Creator.String(), Change: &groupv1.GroupEvent_Created{
		Created: &groupv1.GroupCreated{Name: n.Name.Reveal(), MemberIds: names}}}
}
