// Package user has the types that every part of the service shares: ids,
// accounts, devices, phone numbers and refusals.
package user

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/nyaruka/phonenumbers"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// Distinct types, so that one id can never be passed as another. They embed
// uuid.UUID, which gives them their text, JSON and SQL forms.
type (
	ID          struct{ uuid.UUID }
	DeviceID    struct{ uuid.UUID }
	InstallID   struct{ uuid.UUID } // made by the app when it is installed
	ChallengeID struct{ uuid.UUID }
	LinkID      struct{ uuid.UUID }
	FileID      struct{ uuid.UUID }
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

// NewID makes a UUIDv7.
func NewID[T AnyID]() (T, error) {
	id, err := uuid.NewV7()
	if err != nil {
		var zero T
		return zero, fmt.Errorf("new id: %w", err)
	}
	return T(struct{ uuid.UUID }{id}), nil
}

// State of an account.
type State string

const (
	Active  State = "active"
	Deleted State = "deleted"
)

// Account is one row of users.
type Account struct {
	ID          ID
	State       State
	DisplayName string
	About       string
	Avatar      *FileID
	AclVersion  int64
	CreatedAt   time.Time
}

// Profile is what other people see.
type Profile struct {
	ID          ID
	DisplayName string
	About       string
	Avatar      *FileID
}

// Profile returns the public part.
func (a Account) Profile() Profile {
	return Profile{ID: a.ID, DisplayName: a.DisplayName, About: a.About, Avatar: a.Avatar}
}

// Acl is what other services check before they deliver something to the user.
type Acl struct {
	User    ID
	Version int64
	State   State
	Blocked []ID
}

// DeviceKind is a phone or a website.
type DeviceKind string

const (
	Phone DeviceKind = "phone"
	Web   DeviceKind = "web"
)

// Proto translates the kind for other services.
func (k DeviceKind) Proto() commonv1.DeviceKind {
	switch k {
	case Phone:
		return commonv1.DeviceKind_DEVICE_KIND_PHONE
	case Web:
		return commonv1.DeviceKind_DEVICE_KIND_WEB
	}
	return commonv1.DeviceKind_DEVICE_KIND_UNSPECIFIED
}

// DeviceState moves forward only: pending, active, logged_out, removed.
type DeviceState string

const (
	DevicePending   DeviceState = "pending" // Chat has not confirmed it yet
	DeviceActive    DeviceState = "active"
	DeviceLoggedOut DeviceState = "logged_out" // phones only
	DeviceRemoved   DeviceState = "removed"
)

// Device is one row of devices.
type Device struct {
	ID           DeviceID
	User         ID
	Kind         DeviceKind
	State        DeviceState
	Incoming     bool // a new phone that still copies the chats
	Name         string
	Install      *InstallID
	Challenge    *ChallengeID
	Link         *LinkID
	CreatedAt    time.Time
	LastActiveAt time.Time
}

// Caller is the device that sent a request, already checked.
type Caller struct {
	User   ID
	Device DeviceID
	Kind   DeviceKind
}

// Number is a phone number in E.164 form. Logs show only its last 2 digits.
type Number struct{ logging.Phone }

// StoredNumber wraps a number that was checked before it was stored. Checking it
// again could refuse it after an update of the numbering rules.
func StoredNumber(e164 string) Number { return Number{logging.NewPhone(e164)} }

var fictional = regexp.MustCompile(`^\+1[0-9]{3}55501[0-9]{2}$`)

// Fictional tells whether the number is one of those that are kept for films and
// examples (+1 415 555 0123). Nobody can own one.
func (n Number) Fictional() bool { return fictional.MatchString(n.Reveal()) }

// ParseNumber accepts a real number in international form (+91...).
func ParseNumber(text string) (Number, error) {
	if len(text) < 8 || len(text) > 20 || text[0] != '+' {
		return Number{}, errors.New("not an E.164 phone number")
	}
	n, err := phonenumbers.Parse(text, "")
	if err != nil || !phonenumbers.IsValidNumber(n) {
		return Number{}, errors.New("not an E.164 phone number") // without the number
	}
	return Number{logging.NewPhone(phonenumbers.Format(n, phonenumbers.E164))}, nil
}
