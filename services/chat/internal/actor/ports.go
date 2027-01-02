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
	// ErrOtherShards means that the users were divided among other shards when the
	// saved data was made. Trying again does not help.
	ErrOtherShards = errors.New("the data was made with another list of shards")
	// ErrConflict means that the batch was refused and nothing was saved.
	ErrConflict = errors.New("the log has changed")
	// ErrUnknown means that the write may have happened, or may still happen.
	ErrUnknown = errors.New("the result of the write is not known")
	// ErrExpired means that an entry must not be saved any more; see
	// userlog.EntryTTL.
	ErrExpired = errors.New("the time of the entry is over")
)

// LogStore has what conditional batches save: messages, devices, tasks and ids.
type LogStore interface {
	// Claim makes the master with this number the owner of the user and returns
	// the static columns. ErrNewerMaster: someone else is, and nothing changed.
	Claim(ctx context.Context, u userlog.UserID, epoch int64, o ClaimOptions) (userlog.Claimed, error)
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

// ClaimOptions say what a claim changes beside the owner, in the same step. With
// the zero value nothing.
type ClaimOptions struct {
	// Reserve raises LogSeq by this much, also if the user has this owner already.
	// The numbers are new only if this very claim is known to be saved: then
	// LastSeq is the old LogSeq, and otherwise the new one.
	Reserve int64
}

// PlainStore has the rows that are written without a condition. A write that
// comes late or twice changes nothing newer there. Each delete also covers what
// comes later: no seq and no key is used twice.
type PlainStore interface {
	// LoadPlain reads what the user has in them. Call it after Claim.
	LoadPlain(ctx context.Context, u userlog.UserID) (userlog.PlainRows, error)
	// Entries reads entries with after < seq <= upTo, in order. Fewer than limit
	// means that there are no more. Some can be left over from failed writes; see
	// userlog.Judge.
	Entries(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error)
	// IDs looks for entries with these ids in both kinds of rows that have them,
	// KindID and those of plain writes. An id without a row is not in the map.
	IDs(ctx context.Context, u userlog.UserID, ids []string) (map[string]*chatv1.IdRow, error)
	// WritePlain saves w as a whole. After an error it can still be saved, now or
	// later. ErrExpired: it has an entry whose time is over, and nothing is saved.
	WritePlain(ctx context.Context, u userlog.UserID, w userlog.PlainWrite) error
	// DropPlain deletes everything of a deleted account, also what comes later.
	DropPlain(ctx context.Context, u userlog.UserID) error
}

// HintStore knows the users that may have unfinished tasks.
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

// Place is where Kafka has a record.
type Place struct {
	Topic     string
	Partition int32
	Offset    int64
}

// TaskSender does the tasks, or passes them on.
type TaskSender interface {
	// Send gives tasks to Kafka in order. It returns the places of those that
	// Kafka has confirmed, by key, also together with an error.
	Send(ctx context.Context, u userlog.UserID, tasks []userlog.Task) (taken map[string]Place, err error)
	// Give tries once to bring a copy or ticks to the logs of t.Left, without
	// Kafka. nil means everybody. It returns who is still without. It can wait for
	// long before it begins, if there is much to do, so ctx should have no time limit.
	Give(ctx context.Context, u userlog.UserID, t userlog.Task) (left []string, err error)
	// Passed reports whether the workers have read past a record. known is false if
	// Kafka does not say. It never blocks.
	Passed(p Place) (passed, known bool)
}

// Report says what became of the task with an event id: these users are still
// without it, or nobody.
type Report struct {
	EventID string
	Left    []string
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
