// Package presence knows who is online, when they were last seen and who is
// typing, and tells only the devices that have that chat open.
package presence

import (
	"context"
	"time"

	"github.com/google/uuid"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
)

type (
	UserID   uuid.UUID
	GroupID  uuid.UUID
	DeviceID uuid.UUID
	ConnID   uuid.UUID // new for each WebSocket
)

func (id UserID) String() string   { return uuid.UUID(id).String() }
func (id GroupID) String() string  { return uuid.UUID(id).String() }
func (id DeviceID) String() string { return uuid.UUID(id).String() }
func (id ConnID) String() string   { return uuid.UUID(id).String() }

// Device is one device of a user.
type Device struct {
	User UserID
	ID   DeviceID
}

// ChatKind is the kind of a chat. The zero value is no chat.
type ChatKind int

const (
	NoChat ChatKind = iota
	Direct
	Group
)

// Chat names a chat from the point of view of one user, who sees a direct chat
// as the other person. The zero value is no chat.
type Chat struct {
	Kind ChatKind
	id   uuid.UUID
}

// DirectWith is the direct chat with a person.
func DirectWith(u UserID) Chat { return Chat{Direct, uuid.UUID(u)} }

// InGroup is the chat of a group.
func InGroup(g GroupID) Chat { return Chat{Group, uuid.UUID(g)} }

// Person is the other person of a direct chat.
func (c Chat) Person() UserID { return UserID(c.id) }

// GroupID is the group of a group chat.
func (c Chat) GroupID() GroupID { return GroupID(c.id) }

// ID is the id as text.
func (c Chat) ID() string { return c.id.String() }

// State is what others may see of a user. The zero value means that nothing is
// known: the user never opened the app, or Redis lost its data.
type State struct {
	Online   bool
	LastSeen time.Time // zero while online or when not known
}

// DeviceState is what a Connection server knows about one of its devices.
type DeviceState struct {
	Device
	Conn     ConnID
	Open     bool
	Watching Chat // the zero value: no chat is open
}

// Store keeps open apps and open chats. Entries end by themselves when they are
// not refreshed. Every method can be repeated.
type Store interface {
	// Open notes an open app. It reports whether the user was offline before.
	Open(ctx context.Context, d Device, c ConnID, now time.Time) (cameOnline bool, err error)
	// Close undoes the Open of the same connection only, so a late close does
	// not hide a newer one. It reports whether no other device is open; now is
	// then the last seen time.
	Close(ctx context.Context, d Device, c ConnID, now time.Time) (wentOffline bool, err error)
	// Watch makes this the one chat that the device has open.
	Watch(ctx context.Context, d Device, c Chat, now time.Time) error
	// Unwatch notes that the device has no chat open.
	Unwatch(ctx context.Context, d Device) error
	// Watchers returns the devices that have a chat open. The watchers of
	// DirectWith(u) are the people who have their chat with u open.
	Watchers(ctx context.Context, c Chat, now time.Time) ([]Device, error)
	// Refresh extends open apps and chats, or restores them. It never replaces
	// something newer. The answers have the order of ds and report whether
	// the device still has the chat in Watching open.
	Refresh(ctx context.Context, ds []DeviceState, now time.Time) (watching []bool, err error)
	// States returns the state of each user, in the same order.
	States(ctx context.Context, us []UserID, now time.Time) ([]State, error)
	// Forget deletes what is kept about a user.
	Forget(ctx context.Context, u UserID) error
}

// UserQuery asks for the state of User and which of Others they blocked.
type UserQuery struct {
	User   UserID
	Others []UserID
}

// UserACL answers a UserQuery.
type UserACL struct {
	Known   bool // false: not in the copy, so nothing may be assumed
	Active  bool
	Blocked map[UserID]bool // people that this user blocked
}

// GroupACL says who is in a group.
type GroupACL struct {
	Known   bool
	Members map[UserID]bool
}

// ACLs is the copy of blocks and members in Redis.
type ACLs interface {
	Users(ctx context.Context, qs []UserQuery) ([]UserACL, error)
	// Group reports which of the users are members.
	Group(ctx context.Context, g GroupID, of []UserID) (GroupACL, error)
}

// Owners are the services that own blocks and members. They are asked when the
// copy has no entry, and fill it.
type Owners interface {
	LoadUser(ctx context.Context, u UserID) (UserACL, error)
	LoadGroup(ctx context.Context, g GroupID) (GroupACL, error)
}

// Sender is the Connection service.
type Sender interface {
	// Send delivers an event to at most MaxTargets devices, and returns how
	// many it reached.
	Send(ctx context.Context, to []Device, e *connectionv1.ServerEvent) (reached int, err error)
}

// MaxTargets is the most devices in one Send.
const MaxTargets = 1024
