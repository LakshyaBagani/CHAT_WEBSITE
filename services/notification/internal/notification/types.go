// Package notification has the rules for pushes to phones: which command becomes
// which push, who gets it, when it is dropped or repeated. It also keeps push
// tokens and mutes.
package notification

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// Distinct types, so that one id can never be passed as another. They embed
// uuid.UUID, which gives them their text, JSON and SQL forms.
type (
	UserID    struct{ uuid.UUID }
	DeviceID  struct{ uuid.UUID }
	ChatID    struct{ uuid.UUID } // a user in a direct chat, else a group
	MessageID struct{ uuid.UUID }
	CallID    struct{ uuid.UUID }
	EventID   struct{ uuid.UUID }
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

// ChatKind is direct or group.
type ChatKind string

const (
	Direct ChatKind = "direct"
	Group  ChatKind = "group"
)

// Chat names a chat from the point of view of one user.
type Chat struct {
	Kind ChatKind
	ID   ChatID
}

// Platform of a phone.
type Platform string

const (
	Android Platform = "android"
	IOS     Platform = "ios"
)

// Phone is one row of push_tokens.
type Phone struct {
	Device   DeviceID
	Platform Platform
	Token    logging.Token
	Voip     logging.Token // iPhone calls; can be empty
	HideText bool
}

// Recipient is a phone and whether its user has muted the chat in question.
type Recipient struct {
	Phone
	Muted bool
}

// Forever is the end of a mute that has no end.
var Forever = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)

// Mute is one row of mutes.
type Mute struct {
	User    UserID
	Chat    Chat
	Until   time.Time // Forever: always
	Version int64     // grows with each change
}

// CommandKind says what a command asks for.
type CommandKind string

const (
	Message    CommandKind = "message"
	Dismiss    CommandKind = "dismiss"
	Retract    CommandKind = "retract"
	MissedCall CommandKind = "missed_call"
	RingCall   CommandKind = "ring"
	StopRing   CommandKind = "stop_ring"
)

// Command is one request of Chat or Call. Which fields are set depends on Kind.
type Command struct {
	Event   EventID
	User    UserID // who gets the push
	Kind    CommandKind
	At      time.Time
	Expires time.Time // zero: never

	Chat    Chat
	Message MessageID
	Sender  UserID // or the caller
	Call    CallID
	Video   bool
	Preview logging.Content
	UpTo    time.Time // of a dismiss
}

func (c Command) expired(now time.Time) bool { return !c.Expires.IsZero() && !now.Before(c.Expires) }

// PushKind says how a phone handles a push.
type PushKind string

const (
	Alert  PushKind = "alert"  // shown by the phone
	Silent PushKind = "silent" // wakes the app when it suits the phone
	Ring   PushKind = "ring"   // wakes the app at once
)

// Push is what a provider gets. The texts and the token are of types that no log
// can show.
type Push struct {
	ID          uuid.UUID // the same when the push is repeated
	Token       logging.Token
	Tag, Thread string          // Tag replaces an older push; Thread groups by chat
	Title, Body logging.Content // empty unless Kind is Alert
	Data        map[string]string
	Kind        PushKind
	Expires     time.Time // zero: the provider's own limit
}

// Sender gives a push to a provider. Its errors are ErrBadToken, ErrPaused, a
// *TryLater, or anything else for a push that the provider will never take.
// They never contain the token or a text.
type Sender interface {
	Send(ctx context.Context, p Push) error
}

var (
	// ErrBadToken: the app is gone from the phone, or has a new token.
	ErrBadToken = errors.New("the push token is not valid")
	// ErrPaused: nothing was sent, because the provider keeps failing.
	ErrPaused = errors.New("the push provider is paused")
	// ErrGivenUp: the command failed for good.
	ErrGivenUp = errors.New("push given up")
)

// TryLater is a failure that can pass.
type TryLater struct {
	Reason string
	After  time.Duration // what the provider asked for; can be 0
	// OnePhone: the limit is about this phone. The provider itself is well.
	OnePhone bool
}

func (e *TryLater) Error() string { return "try later: " + e.Reason }

// Code says why a request was refused. The values are the ones of the HTTP
// contract.
type Code string

const (
	Invalid         Code = "invalid"
	Unauthenticated Code = "unauthenticated"
	PhoneOnly       Code = "phone_only"
	NotFound        Code = "not_found"
)

// Refusal is an answer, not a failure. Every other error means "try again".
type Refusal struct {
	Code    Code
	Message string // for people; never contains input
}

func (r *Refusal) Error() string { return fmt.Sprintf("%s: %s", r.Code, r.Message) }

// Refuse makes a refusal.
func Refuse(code Code, message string) *Refusal { return &Refusal{Code: code, Message: message} }
