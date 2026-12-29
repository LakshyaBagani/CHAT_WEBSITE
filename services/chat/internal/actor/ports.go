package actor

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

var (
	// ErrNewerMaster means that a master with a higher number owns the user.
	ErrNewerMaster = errors.New("a newer master owns the user")
	// ErrConflict means that the batch was refused and nothing was saved.
	ErrConflict = errors.New("the log has changed")
	// ErrUnknown means that the write may have happened, or may still happen.
	ErrUnknown = errors.New("the result of the write is not known")
)

// LogStore is the table user_log.
type LogStore interface {
	// Claim makes the master with this number the owner of the user and returns
	// the static columns. ErrNewerMaster: someone else is, and nothing changed.
	Claim(ctx context.Context, u userlog.UserID, epoch int64) (userlog.Static, error)
	// Load reads devices, tasks and the newest messages. Call it after Claim.
	Load(ctx context.Context, u userlog.UserID) (userlog.Loaded, error)
	// Row reads one row; nil if it does not exist.
	Row(ctx context.Context, u userlog.UserID, key userlog.RowKey) (proto.Message, error)
	// Messages reads messages with after < seq <= upTo, in order.
	Messages(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error)
	// Write saves the batch as a whole, if the user is still owned by epoch and
	// at the batch's FromRev. Its errors are ErrConflict and ErrUnknown.
	Write(ctx context.Context, u userlog.UserID, epoch int64, b *userlog.Batch) error
}

// PlainStore has the tables that are written without a condition. A write that
// comes late or twice changes nothing newer there.
type PlainStore interface {
	// LoadPlain reads what the user has in them. Call it after Claim.
	LoadPlain(ctx context.Context, u userlog.UserID) (userlog.PlainRows, error)
	// Ticks reads ticks with after < seq <= upTo, in order.
	Ticks(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error)
	// WritePlain saves w. After an error it can still be saved, now or later.
	WritePlain(ctx context.Context, u userlog.UserID, w userlog.PlainWrite) error
	// DropPlain deletes everything of a deleted account, also what comes later.
	DropPlain(ctx context.Context, u userlog.UserID) error
}

// HintStore is the table task_hints: users that may have unfinished tasks.
type HintStore interface {
	PutHint(ctx context.Context, u userlog.UserID, epoch int64) error
	// DeleteHints removes the user's hints with this number or a lower one.
	DeleteHints(ctx context.Context, u userlog.UserID, epoch int64) error
}

// Route is where a device is connected.
type Route struct {
	Server string // host:port of the Connection server
	Conn   string
}

// PushOutcome says what became of entries for a device.
type PushOutcome int

const (
	PushFailed  PushOutcome = iota // no answer: the connection may still exist
	PushQueued                     // on their way
	PushNoRoute                    // the connection has ended or is being closed
)

// Deliverer sends to devices through the Connection servers.
type Deliverer interface {
	Push(ctx context.Context, to Route, device userlog.DeviceID, entries []*chatv1.LogEntry) (PushOutcome, error)
	// Close ends the connection of a device that was removed, or that logged out.
	Close(ctx context.Context, to Route, device userlog.DeviceID, loggedOut bool) error
}

// RouteSource knows where the devices of a user are connected.
type RouteSource interface {
	Routes(ctx context.Context, u userlog.UserID) (map[userlog.DeviceID]Route, error)
}

// TaskSender sends tasks to Kafka in order. It returns the keys of those that
// Kafka has confirmed, also together with an error.
type TaskSender interface {
	Send(ctx context.Context, u userlog.UserID, tasks []userlog.Task) (done []string, err error)
}

// DeviceLister asks the User service for the devices of a user.
type DeviceLister interface {
	Devices(ctx context.Context, u userlog.UserID) ([]userlog.Listed, error)
}

// Publisher sends saved batches to the slaves.
type Publisher interface {
	// Publish passes on a batch that was just applied to s. seen is what the
	// last call for this user returned, or 0. If a slave has joined since then,
	// all slaves get the whole state instead.
	Publish(s *userlog.State, b *userlog.Batch, seen uint64) uint64
}
