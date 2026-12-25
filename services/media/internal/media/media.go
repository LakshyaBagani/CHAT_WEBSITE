// Package media has the types that every part of the service shares: ids,
// callers, files, transfers and refusals.
package media

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Distinct types, so that one id can never be passed as another. They embed
// uuid.UUID, which gives them their text, JSON and SQL forms.
type (
	UserID     struct{ uuid.UUID }
	DeviceID   struct{ uuid.UUID }
	FileID     struct{ uuid.UUID } // knowing it is the permission to download, so it is never logged
	MessageID  struct{ uuid.UUID }
	TransferID struct{ uuid.UUID }
	RequestID  struct{ uuid.UUID } // the phone is asked for an old file
	RetryKey   struct{ uuid.UUID } // the Idempotency-Key of an upload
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
func NewID[T AnyID]() (T, error) { return newID[T](uuid.NewV7()) }

// NewFileID makes a UUIDv4: nobody can guess it.
func NewFileID() (FileID, error) { return newID[FileID](uuid.NewRandom()) }

func newID[T AnyID](id uuid.UUID, err error) (T, error) {
	if err != nil {
		var zero T
		return zero, fmt.Errorf("new id: %w", err)
	}
	return T(struct{ uuid.UUID }{id}), nil
}

// DeviceKind is what a device is.
type DeviceKind string

const (
	Phone DeviceKind = "phone"
	Web   DeviceKind = "web"
)

// Caller is who makes a request, as the gateway says.
type Caller struct {
	User   UserID
	Device DeviceID
	Kind   DeviceKind
}

// Device is a device that is logged in.
type Device struct {
	ID       DeviceID
	Kind     DeviceKind
	LinkedAt time.Time
}

const (
	mb = 1 << 20
	gb = 1 << 30

	smallPart   = 8 * mb
	bigPart     = 16 * mb
	bigFileFrom = 512 * mb
)

// Kind is what a file is used for. It decides how large the file may be.
type Kind string

const (
	Photo    Kind = "photo"
	Video    Kind = "video"
	Voice    Kind = "voice"
	Document Kind = "document"
	Avatar   Kind = "avatar"
)

// MaxSize is the limit in bytes, or 0 for an unknown kind.
func (k Kind) MaxSize() int64 {
	switch k {
	case Document:
		return 2 * gb
	case Video:
		return 100 * mb
	case Photo, Voice:
		return 16 * mb
	case Avatar:
		return 2 * mb
	}
	return 0
}

// PartSize is how a file of this size is cut.
func PartSize(size int64) int64 {
	if size > bigFileFrom {
		return bigPart
	}
	return smallPart
}

// FileState moves only forward.
type FileState string

const (
	Uploading FileState = "uploading"
	Ready     FileState = "ready"
	Deleted   FileState = "deleted"
)

// File is one row of files.
type File struct {
	ID         FileID
	Owner      UserID
	Kind       Kind
	Size       int64
	PartSize   int64
	State      FileState
	UploadID   string // "": not started
	LastSentAt time.Time
	Pinned     bool
}

// PartCount is the number of parts. The last one can be smaller.
func (f File) PartCount() int { return int((f.Size + f.PartSize - 1) / f.PartSize) }

// SizeOfPart is the exact size of part n, counted from 1.
func (f File) SizeOfPart(n int) int64 {
	return min(f.PartSize, f.Size-int64(n-1)*f.PartSize)
}

// Usable says whether the file can be downloaded, sent and shown at now.
func (f File) Usable(now time.Time, ttl time.Duration) bool {
	return f.State == Ready && (f.Pinned || f.LastSentAt.Add(ttl).After(now))
}
