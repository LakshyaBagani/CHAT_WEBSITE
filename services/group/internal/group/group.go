// Package group has the rules for groups and the flows around them: who may do
// what, saving a change, and keeping the copy of the member list in Redis equal
// to PostgreSQL.
package group

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// Distinct types, so that one id can never be passed as another. They embed
// uuid.UUID, which gives them their text, JSON and SQL forms.
type (
	ID        struct{ uuid.UUID }
	UserID    struct{ uuid.UUID }
	DeviceID  struct{ uuid.UUID }
	RequestID struct{ uuid.UUID } // Idempotency-Key, made by the app
)

// AnyID is one of the id types above.
type AnyID interface {
	~struct{ uuid.UUID }
}

// ParseID reads the 36-character form of an id. The zero id is refused.
func ParseID[T AnyID](text string) (T, error) {
	var zero T
	if len(text) != 36 { // uuid.Parse also takes other spellings
		return zero, errors.New("not a UUID")
	}
	id, err := uuid.Parse(text)
	if err != nil || id == uuid.Nil {
		return zero, errors.New("not a UUID")
	}
	return T(struct{ uuid.UUID }{id}), nil
}

// Role of a member.
type Role string

const (
	RoleMember Role = "member"
	RoleAdmin  Role = "admin"
)

// Proto translates the role for other services.
func (r Role) Proto() groupv1.Role {
	switch r {
	case RoleMember:
		return groupv1.Role_ROLE_MEMBER
	case RoleAdmin:
		return groupv1.Role_ROLE_ADMIN
	}
	return groupv1.Role_ROLE_UNSPECIFIED
}

// Policy says who may do something in the group.
type Policy string

const (
	PolicyAll    Policy = "all"
	PolicyAdmins Policy = "admins"
)

// Proto translates the policy for other services.
func (p Policy) Proto() groupv1.Policy {
	switch p {
	case PolicyAll:
		return groupv1.Policy_POLICY_ALL_MEMBERS
	case PolicyAdmins:
		return groupv1.Policy_POLICY_ADMINS
	}
	return groupv1.Policy_POLICY_UNSPECIFIED
}

// Group is one row of groups. Its texts are of type Content, so that no log can
// show them.
type Group struct {
	ID               ID
	Name             logging.Content
	Description      logging.Content
	SendPolicy       Policy
	EditInfoPolicy   Policy
	AddMembersPolicy Policy
	Version          int64 // grows with each change
	CreatedAt        time.Time
	Deleted          bool // the last member left
}

// Member is one row of members.
type Member struct {
	User     UserID
	Role     Role
	JoinedAt time.Time
	// JoinedVersion is the first version of the group with this member. 0: not known.
	JoinedVersion int64
}

// Snapshot is a group and its members at one version. The members are in the
// order in which they joined.
type Snapshot struct {
	Group
	Members []Member
}

// Clone returns a copy whose members can be changed.
func (s Snapshot) Clone() Snapshot {
	s.Members = slices.Clone(s.Members)
	return s
}

// Stay is the time of a membership.
type Stay struct {
	JoinedAt, LeftAt time.Time // LeftAt is zero while it lasts
	// The first versions of the group with and without the member. 0: not known, or
	// still a member.
	JoinedVersion, LeftVersion int64
}

// Acl is what other services check before they deliver something to the group.
type Acl struct {
	Group      ID
	Version    int64
	SendPolicy Policy
	Members    map[UserID]Role // empty when the group is deleted
	// JoinedMs is when each member joined. nil: the copy does not say it.
	JoinedMs map[UserID]int64
	// JoinedVersion comes with JoinedMs, for those of whom it is known.
	JoinedVersion map[UserID]int64
}

// Acl returns the part of the snapshot that goes to Redis.
func (s Snapshot) Acl() Acl {
	acl := Acl{Group: s.ID, Version: s.Version, SendPolicy: s.SendPolicy,
		Members: make(map[UserID]Role, len(s.Members)), JoinedMs: make(map[UserID]int64, len(s.Members)),
		JoinedVersion: make(map[UserID]int64, len(s.Members))}
	for _, m := range s.Members {
		acl.Members[m.User], acl.JoinedMs[m.User] = m.Role, m.JoinedAt.UnixMilli()
		if m.JoinedVersion > 0 {
			acl.JoinedVersion[m.User] = m.JoinedVersion
		}
	}
	return acl
}

// Summary is one entry of a user's list of groups.
type Summary struct {
	ID          ID
	Name        logging.Content
	Version     int64
	MemberCount int
	Role        Role // of that user
}

// NewGroup is a group that does not exist yet.
type NewGroup struct {
	ID          ID
	Request     RequestID
	Creator     UserID
	Name        logging.Content
	Description logging.Content
	Others      []UserID // without the creator, each once
	CreatedAt   time.Time
}

// Code says why a request was refused. The values are the ones of the HTTP
// contract.
type Code string

const (
	Invalid         Code = "invalid"
	UnknownUser     Code = "unknown_user"
	Unauthenticated Code = "unauthenticated"
	Forbidden       Code = "forbidden"
	NotFound        Code = "not_found"
	GroupFull       Code = "group_full"
	LastAdmin       Code = "last_admin"
)

// Refusal is an answer, not a failure: the request was understood, and the
// rules say no. Every other error means "try again".
type Refusal struct {
	Code    Code
	Message string // for people; never contains input
}

func (r *Refusal) Error() string { return fmt.Sprintf("%s: %s", r.Code, r.Message) }

// Is matches refusals with the same code, so that errors.Is(err, Refuse(code,
// "")) works.
func (r *Refusal) Is(target error) bool {
	t, ok := target.(*Refusal)
	return ok && t.Code == r.Code
}

// Refuse makes a refusal.
func Refuse(code Code, message string) *Refusal { return &Refusal{Code: code, Message: message} }

// ErrNotFound means that there is no such group. People who are not in a group
// get the same answer, so that they cannot find out whether it exists.
var ErrNotFound error = Refuse(NotFound, "You are not in such a group.")
