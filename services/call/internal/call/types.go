// Package call has the rules of ringing, answering, joining and missed calls.
package call

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

type (
	ID       uuid.UUID // UUIDv7, made by the app
	UserID   uuid.UUID
	DeviceID uuid.UUID
	GroupID  uuid.UUID
)

func (id ID) String() string       { return uuid.UUID(id).String() }
func (id UserID) String() string   { return uuid.UUID(id).String() }
func (id DeviceID) String() string { return uuid.UUID(id).String() }
func (id GroupID) String() string  { return uuid.UUID(id).String() }

// Without these, logs show ids as lists of numbers.
func (id ID) LogValue() slog.Value       { return slog.StringValue(id.String()) }
func (id UserID) LogValue() slog.Value   { return slog.StringValue(id.String()) }
func (id DeviceID) LogValue() slog.Value { return slog.StringValue(id.String()) }

// Device is one device of a user.
type Device struct {
	User UserID
	ID   DeviceID
}

var (
	// ErrNotFound means that there is no such call, or not for this person.
	ErrNotFound = errors.New("call: no such call")
	// ErrNotAllowed means that this device has no part in the call.
	ErrNotAllowed = errors.New("call: not allowed")
	// ErrNotReached means that the other device is not connected now.
	ErrNotReached = errors.New("call: the other device is not connected")
	// ErrDamaged means that a stored call cannot be read.
	ErrDamaged = errors.New("call: stored call cannot be read")
)

// Result answers Start, Accept, Join and Signal.
type Result int

const (
	OK Result = iota + 1
	AnsweredElsewhere
	Ended
	Full
	NotAllowed
	AlreadyRunning
)

// Access is what a device needs to send audio and video. One field is set.
type Access struct {
	ICE     *ICE
	LiveKit *LiveKit
}

// ICE is the way through the relay for a direct call.
type ICE struct {
	URLs       []string
	Username   string
	Credential logging.Secret
	Expires    time.Time
}

// LiveKit lets one user join the room of one group call.
type LiveKit struct {
	URL   string
	Token logging.Token
}

// Started answers Start.
type Started struct {
	Result    Result
	Call      ID // the running call when Result is AlreadyRunning
	Access    *Access
	RingUntil time.Time // zero when nobody is rung
}

// Joined answers Accept and Join.
type Joined struct {
	Result Result
	Access *Access
	Peer   *Device // the other device of a direct call
}

// Active is a running group call as its members see it.
type Active struct {
	Call         ID
	Caller       UserID
	Video        bool
	Participants []UserID
}

// Participant is one person in a room, as the media server knows them.
type Participant struct {
	User    UserID
	Session string // new each time that a device joins
	Joined  time.Time
}

// Store keeps calls. Save and Create are atomic.
type Store interface {
	// Load returns a call, ErrNotFound or ErrDamaged.
	Load(ctx context.Context, id ID) (Call, error)
	// Create saves a new call. created is false when the id exists. For a group
	// that has another running call, it saves nothing and returns that one.
	Create(ctx context.Context, c Call) (created bool, running *ID, err error)
	// Save replaces the call if nobody changed it since it was loaded. It also
	// moves the timer to LookAt, and frees the group once the call is over.
	Save(ctx context.Context, c Call) (saved bool, err error)
	// Running returns the call that a group has, which can be over, or nil.
	Running(ctx context.Context, g GroupID) (*ID, error)
	// Due returns calls whose timer has come, the oldest first.
	Due(ctx context.Context, now time.Time, limit int) ([]ID, error)
	// DropTimer forgets the timer of a call that does not exist any more.
	DropTimer(ctx context.Context, id ID) error
}

// UserQuery asks for the state of User, and whether they blocked Other.
type UserQuery struct{ User, Other UserID }

// UserACL answers a UserQuery.
type UserACL struct {
	Known   bool // false: not in the copy, so nothing may be assumed
	Active  bool
	Blocked bool
}

// GroupACL says who is in a group.
type GroupACL struct {
	Known   bool
	Version int64
	Members map[UserID]bool
}

// ACLs is the copy of blocks and members in Redis.
type ACLs interface {
	Users(ctx context.Context, qs []UserQuery) ([]UserACL, error)
	// Group reports which of the users are members. Nobody named: all members.
	Group(ctx context.Context, g GroupID, of ...UserID) (GroupACL, error)
}

// People is the User service.
type People interface {
	LoadUser(ctx context.Context, q UserQuery) (UserACL, error)
	// Phones returns the phones of a user.
	Phones(ctx context.Context, u UserID) ([]DeviceID, error)
}

// Groups is the Group service.
type Groups interface {
	LoadGroup(ctx context.Context, g GroupID) (GroupACL, error)
}

// Target is one device, or all connected devices of a user.
type Target struct {
	User   UserID
	Device DeviceID // zero: all of them
	Except DeviceID // zero: no exception
}

// MaxTargets is the most targets in one Send.
const MaxTargets = 1024

// Sender is the Connection service.
type Sender interface {
	// Send delivers an event and returns the devices that it reached.
	Send(ctx context.Context, to []Target, e *connectionv1.ServerEvent) (reached []Device, err error)
	// SendOnce is Send without another try, for a caller that repeats it.
	SendOnce(ctx context.Context, to []Target, e *connectionv1.ServerEvent) (reached []Device, err error)
}

// Pusher wakes phones whose app is closed.
type Pusher interface {
	Ring(ctx context.Context, c Call, to []UserID) error
	// StopRing ends the ringing. again marks a second one, which must not be
	// taken for a repeat of the first.
	StopRing(ctx context.Context, c Call, to []UserID, again bool) error
}

// Missed writes missed calls. The same call and user are written only once.
type Missed interface {
	Append(ctx context.Context, c Call, users []UserID) error
}

// Rooms is the media server for group calls.
type Rooms interface {
	// Ensure creates the room if it is not there.
	Ensure(ctx context.Context, id ID, maxPeople int) error
	// Token lets a user join the room.
	Token(id ID, u UserID, ttl time.Duration) (LiveKit, error)
	// Remove takes a user out. It is no error if they are not there.
	Remove(ctx context.Context, id ID, u UserID) error
	// People lists who is in the room. running is false without a room.
	People(ctx context.Context, id ID) (people []Participant, running bool, err error)
}

// Relay gives access to the TURN server.
type Relay interface {
	Access(u UserID, now time.Time) ICE
}
