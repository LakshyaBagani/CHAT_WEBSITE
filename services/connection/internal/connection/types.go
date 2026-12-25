// Package connection holds the WebSockets of the devices. It turns their frames
// into calls to other services, and events of other services into frames.
package connection

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

type (
	UserID   uuid.UUID
	DeviceID uuid.UUID
	ConnID   uuid.UUID // new for each WebSocket
)

func (id UserID) String() string   { return uuid.UUID(id).String() }
func (id DeviceID) String() string { return uuid.UUID(id).String() }
func (id ConnID) String() string   { return uuid.UUID(id).String() }

// DeviceKind is the kind of a device.
type DeviceKind string

const (
	Phone DeviceKind = "phone"
	Web   DeviceKind = "web"
)

// ParseDeviceKind accepts only the known kinds.
func ParseDeviceKind(s string) (DeviceKind, error) {
	switch k := DeviceKind(s); k {
	case Phone, Web:
		return k, nil
	}
	return "", errors.New("connection: unknown kind of device")
}

// Identity says who opened a WebSocket. It comes from the checked access token.
type Identity struct {
	User    UserID
	Device  DeviceID
	Kind    DeviceKind
	Expires time.Time // of the access token
}

// Route says which server holds the connection of a device.
type Route struct {
	User   UserID
	Device DeviceID
	Server string // host:port of its gRPC endpoint
	Conn   ConnID
	Kind   DeviceKind
}

// Close codes of the contract.
const (
	codeGoingAway    = 1001
	codeBadFrame     = 1008
	CodeTooLarge     = 1009
	codeInternal     = 1011
	codeTokenExpired = 4401
	codeNotAllowed   = 4403
	codeNoSignal     = 4408
	codeReplaced     = 4409
	codeTooSlow      = 4429
)

// CloseError is the reason why this server ends a connection. The app gets both
// fields.
type CloseError struct {
	Code   int
	Reason string
}

func (e *CloseError) Error() string { return fmt.Sprintf("close %d %s", e.Code, e.Reason) }

var (
	errStopping       = &CloseError{codeGoingAway, "server is stopping"}
	errMoved          = &CloseError{codeGoingAway, "reconnect"}
	errBadFrame       = &CloseError{codeBadFrame, "bad frame"}
	errNoHello        = &CloseError{codeBadFrame, "hello expected"}
	errInternal       = &CloseError{codeInternal, "internal error"}
	errTokenExpired   = &CloseError{codeTokenExpired, "token expired"}
	errLoggedOut      = &CloseError{codeNotAllowed, "logged_out"}
	errRemoved        = &CloseError{codeNotAllowed, "removed"}
	errAccountDeleted = &CloseError{codeNotAllowed, "account_deleted"}
	errNoSignal       = &CloseError{codeNoSignal, "no signal"}
	errReplaced       = &CloseError{codeReplaced, "connected again"}
	errTooSlow        = &CloseError{codeTooSlow, "reading too slowly"}
)

var (
	// ErrPeerClosed means that the app closed the WebSocket.
	ErrPeerClosed = errors.New("closed by the app")
	// ErrWriteTimeout means that the app did not take a frame in time.
	ErrWriteTimeout = errors.New("write timeout")
	// ErrPongTimeout means that the app did not answer a ping in time.
	ErrPongTimeout = errors.New("no pong")
)

// Socket is one accepted WebSocket. Read and one of the other methods may run
// at the same time.
type Socket interface {
	// Read returns the next message. A message that is not text or is too
	// large gives a *CloseError; a close by the app gives ErrPeerClosed.
	Read(ctx context.Context) ([]byte, error)
	// Write sends one message, and returns ErrWriteTimeout after within.
	Write(ctx context.Context, p []byte, within time.Duration) error
	// Ping waits for the pong, and returns ErrPongTimeout after within. It
	// needs a Read that runs at the same time.
	Ping(ctx context.Context, within time.Duration) error
	// Close tells the app why, waits a limited time for its answer, and ends
	// every other call. Calls after the first one do nothing.
	Close(code int, reason string)
}

// RefreshState is what a refresh found in Redis.
type RefreshState int

const (
	RouteKept    RefreshState = iota
	RouteMissing              // it was gone and has been written again
	RouteTaken                // another connection of the device is there; nothing was changed
)

// Routes is the list of all connected devices of all servers.
type Routes interface {
	// Put writes a route and returns the one it replaced, if that belonged to
	// another connection that may still be open.
	Put(ctx context.Context, r Route) (*Route, error)
	// Refresh makes routes last longer. The answers have the order of rs.
	Refresh(ctx context.Context, rs []Route) ([]RefreshState, error)
	// Remove deletes a route if it still names this connection.
	Remove(ctx context.Context, r Route) error
	// Of returns the routes of each user.
	Of(ctx context.Context, users []UserID) (map[UserID][]Route, error)
}

// Limiter is the message limit of a user on all devices together.
type Limiter interface {
	// Take counts one message. If it is one too many, it returns how long to wait.
	Take(ctx context.Context, u UserID) (wait time.Duration, err error)
}

// Tokens checks access tokens that come in a frame, past the gateway.
type Tokens interface {
	// Verify returns ErrBadToken if the token is not valid.
	Verify(ctx context.Context, token logging.Token) (Identity, error)
}

// ErrBadToken means that an access token is not valid.
var ErrBadToken = errors.New("invalid access token")

// Masters knows the Chat server that is responsible for each user.
type Masters interface {
	MasterOf(u UserID) (shardroute.Master, bool)
	// Changed returns a channel that is closed at the next change.
	Changed() <-chan struct{}
}

// Chat is Chat's gRPC service. Errors have a gRPC status code. Calls are
// limited in time; Send, MarkRead and DeleteChat are repeated if that helps.
type Chat interface {
	Send(ctx context.Context, r *chatv1.SendRequest) (*chatv1.SendResponse, error)
	MarkRead(ctx context.Context, r *chatv1.MarkReadRequest) error
	DeleteChat(ctx context.Context, r *chatv1.DeleteChatRequest) error
	AckLog(ctx context.Context, r *chatv1.AckLogRequest) error
	Attach(ctx context.Context, r *chatv1.AttachRequest) error
	Detach(ctx context.Context, r *chatv1.DetachRequest) error
}

// Presence is the Presence service, with errors as in Chat.
type Presence interface {
	SetAppState(ctx context.Context, r *presencev1.SetAppStateRequest) error
	Refresh(ctx context.Context, r *presencev1.RefreshRequest) error
	Watch(ctx context.Context, r *presencev1.WatchRequest) (*presencev1.WatchResponse, error)
	Unwatch(ctx context.Context, r *presencev1.UnwatchRequest) error
	Typing(ctx context.Context, r *presencev1.TypingRequest) error
}

// Call is the Call service, with errors as in Chat.
type Call interface {
	Start(ctx context.Context, r *callv1.StartRequest) (*callv1.StartResponse, error)
	ReportRinging(ctx context.Context, r *callv1.ReportRingingRequest) error
	Accept(ctx context.Context, r *callv1.AcceptRequest) (*callv1.AcceptResponse, error)
	Decline(ctx context.Context, r *callv1.DeclineRequest) error
	Hangup(ctx context.Context, r *callv1.HangupRequest) error
	Signal(ctx context.Context, r *callv1.SignalRequest) (*callv1.SignalResponse, error)
	Join(ctx context.Context, r *callv1.JoinRequest) (*callv1.JoinResponse, error)
}

// Peers are the other Connection servers, named by their address.
type Peers interface {
	// Push is tried once: the caller of Send repeats the whole request.
	Push(ctx context.Context, server string, r *connectionv1.PushRequest) (connectionv1.PushResult, error)
	CloseDevice(ctx context.Context, server string, r *connectionv1.CloseDeviceRequest) error
}
