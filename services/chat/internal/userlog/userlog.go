// Package userlog holds the rules of the Chat service. A State is what the
// server knows about one user. The Plan functions turn a request into rows of a
// Batch and an answer. They do no IO and change nothing but the Batch, so nearly
// all rules can be tested without a database.
package userlog

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// UserID names an account.
type UserID uuid.UUID

// DeviceID names a phone or a website of a user.
type DeviceID uuid.UUID

func (id UserID) String() string                 { return uuid.UUID(id).String() }
func (id UserID) MarshalText() ([]byte, error)   { return uuid.UUID(id).MarshalText() }
func (id DeviceID) String() string               { return uuid.UUID(id).String() }
func (id DeviceID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

// ParseID reads an id in its usual form of 36 characters.
func ParseID[ID ~[16]byte](text string) (ID, error) {
	id, err := uuid.Parse(text)
	if err != nil || len(text) != 36 {
		return ID{}, errors.New("not a UUID")
	}
	return ID(id), nil
}

// Kind is the first part of a row's key.
type Kind string

const (
	KindDevice  Kind = "dev"
	KindHidden  Kind = "hid" // only with Fixes.BlockedTicks
	KindID      Kind = "id"
	KindLast    Kind = "last"
	KindMessage Kind = "msg"
	KindTask    Kind = "task"
)

// Kinds has every kind of row.
var Kinds = []Kind{KindDevice, KindHidden, KindID, KindLast, KindMessage, KindTask}

const (
	messageTTL       = 30 * 24 * time.Hour
	idTTL            = 60 * 24 * time.Hour
	removedDeviceTTL = 60 * 24 * time.Hour
)

// RowKey names a row in one user's log.
type RowKey struct {
	Kind Kind
	Sort string
}

// Row is one row. Body is never changed after the row was made, because the
// cache, the slaves and the devices all read the same value.
type Row struct {
	RowKey
	Body      proto.Message
	TTL       time.Duration // 0: none
	OnlyIfNew bool          // id rows: a second one with this id must be refused
}

// NewBody returns an empty body for a kind of row.
func NewBody(k Kind) (proto.Message, error) {
	switch k {
	case KindDevice:
		return &chatv1.DeviceRow{}, nil
	case KindHidden:
		return &chatv1.HiddenRow{}, nil
	case KindID:
		return &chatv1.IdRow{}, nil
	case KindLast:
		return &chatv1.LastRow{}, nil
	case KindMessage:
		return &chatv1.LogEntry{}, nil
	case KindTask:
		return &chatv1.TaskRow{}, nil
	}
	return nil, fmt.Errorf("unknown kind of row %q", string(k))
}

// SeqKey is the sort key of a message. Text order is number order.
func SeqKey(seq int64) string { return fmt.Sprintf("%016x", seq) }

func taskKey(seq int64, n int) string { return fmt.Sprintf("%016x:%02d", seq, n) }

// lastKey names the chain of messages of one device in one chat.
func lastKey(chat *commonv1.ChatRef, device string) string {
	return chatKey(chat) + ":" + device
}

func chatKey(chat *commonv1.ChatRef) string {
	if chat.GetKind() == commonv1.ChatKind_CHAT_KIND_GROUP {
		return "g:" + chat.GetId()
	}
	return "d:" + chat.GetId()
}

func sameChat(a, b *commonv1.ChatRef) bool {
	return a.GetKind() == b.GetKind() && a.GetId() == b.GetId()
}

// Direct is the chat with another person.
func Direct(other string) *commonv1.ChatRef {
	return &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: other}
}

// Group is a group chat.
func Group(id string) *commonv1.ChatRef {
	return &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_GROUP, Id: id}
}

// Static are the columns that a user has once.
type Static struct {
	OwnerEpoch         int64
	Rev                int64
	LogSeq             int64 // no seq above it was given out
	LastSavedAtMs      int64
	DeliveredSeq       int64
	Deleted            bool
	DevicesCheckedAtMs int64
}

// Claimed is what a new owner of the user finds.
type Claimed struct {
	Static
	// LastSeq is the seq up to which numbers may be used already. Those above it, up
	// to LogSeq, were set aside for this owner by this very claim.
	LastSeq int64
}

var (
	// ErrBusy means that too much work waits for Kafka. Nothing is dropped; the
	// phone sends the message again.
	ErrBusy = errors.New("too many unfinished tasks")
	// ErrOutOfOrder means that a group message came before an earlier one of its
	// sender.
	ErrOutOfOrder = errors.New("an earlier message of the sender is missing")
	// ErrNoDevice means that the user has no such device.
	ErrNoDevice = errors.New("unknown device")
	// ErrDeviceGone means that the device was removed or logged out, or that the
	// account was deleted.
	ErrDeviceGone = errors.New("the device is not in use any more")
)

// NeedError says which row must be read before a plan can be made. Give the
// result to State.Remember and plan again. The Batch was not changed.
type NeedError struct{ Key RowKey }

func (e *NeedError) Error() string { return "row must be read: " + string(e.Key.Kind) }

func position(p *commonv1.Position) string {
	return fmt.Sprintf("%016x:%s", p.GetSavedAtMs(), p.GetMessageId())
}

// Later compares first the time and then the id.
func Later(a, b *commonv1.Position) bool { return position(a) > position(b) }
