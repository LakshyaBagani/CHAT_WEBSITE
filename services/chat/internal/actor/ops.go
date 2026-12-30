package actor

import (
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// Op is one request to a user's actor. The types below are all there are.
type Op interface {
	// plan adds the request to the batch and returns the answer. It runs in the
	// actor's goroutine and can run again for the same request.
	plan(a *Actor, b *userlog.Batch) (answer any, err error)
	// saved runs once, after the batch was saved.
	saved(a *Actor)
	size() int
}

// noEffect is for requests that change only the log.
type noEffect struct{}

func (noEffect) saved(*Actor) {}
func (noEffect) size() int    { return 0 }

// Send saves a message. Answer: *chatv1.SendResponse.
type Send struct {
	noEffect
	userlog.Send
}

func (o Send) plan(a *Actor, b *userlog.Batch) (any, error) { return a.state.PlanSend(b, o.Send) }
func (o Send) size() int                                    { return proto.Size(o.SendRequest) }

// Append adds an entry from somewhere else. One of its errors is
// userlog.ErrOutOfOrder.
type Append struct {
	noEffect
	Entry *chatv1.LogEntry
	After string // a message that the log must have already, or empty
	Trace map[string]string
}

func (o Append) plan(a *Actor, b *userlog.Batch) (any, error) {
	if a.split().Journal {
		return nil, a.state.PlanAfter(b, o.Entry, o.After, o.Trace)
	}
	if err := a.state.CheckOrder(b, o.Entry, o.After); err != nil {
		return nil, err
	}
	return nil, a.state.PlanAppend(b, o.Entry, o.Trace)
}
func (o Append) size() int { return proto.Size(o.Entry) }

// AppendToGroup adds a message to the log of a group. Answer: *chatv1.LogPlace, or nil
// if the message has expired. One of its errors is userlog.ErrOutOfOrder.
type AppendToGroup struct{ Append }

func (o AppendToGroup) plan(a *Actor, b *userlog.Batch) (any, error) {
	if _, err := o.Append.plan(a, b); err != nil {
		return nil, err
	}
	return a.state.Place(b, o.Entry.EntryId), nil
}

// reserve is for a group whose log needs a batch before the next plain write: to set
// seqs aside, or to settle which entries count. Its messages never go into a batch,
// because their readers would not find them there.
type reserve struct{ noEffect }

func (reserve) plan(_ *Actor, b *userlog.Batch) (any, error) { b.Need(); return nil, nil }

// MarkRead passes on what the user has read.
type MarkRead struct {
	noEffect
	userlog.Read
}

func (o MarkRead) plan(a *Actor, b *userlog.Batch) (any, error) {
	return nil, a.state.PlanRead(b, o.Read)
}

// DeleteChat tells the other devices to drop a chat.
type DeleteChat struct {
	noEffect
	Op, Device string
	Chat       *commonv1.ChatRef
	UpToMs     int64
}

func (o DeleteChat) plan(a *Actor, b *userlog.Batch) (any, error) {
	a.state.PlanDeleteChat(b, o.Op, o.Device, o.Chat, o.UpToMs)
	return nil, nil
}

// RegisterDevice keeps messages for a device from now on.
type RegisterDevice struct {
	noEffect
	Device      userlog.DeviceID
	Kind        commonv1.DeviceKind
	InheritFrom string // empty: none
}

func (o RegisterDevice) plan(a *Actor, b *userlog.Batch) (any, error) {
	return nil, a.state.PlanRegister(b, o.Device.String(), o.Kind, o.InheritFrom)
}

// UserEvent applies an event of the User service.
type UserEvent struct {
	Event *userv1.UserEvent
	Trace map[string]string
}

func (o UserEvent) plan(a *Actor, b *userlog.Batch) (any, error) {
	if o.Event.GetUserDeleted() != nil {
		return nil, a.state.PlanDeleteAccount(b)
	}
	return nil, a.state.PlanUserEvent(b, o.Event, o.Trace)
}
func (UserEvent) size() int { return 0 }

func (o UserEvent) saved(a *Actor) {
	switch change := o.Event.Change.(type) {
	case *userv1.UserEvent_DeviceRemoved:
		a.closeDevice(change.DeviceRemoved.DeviceId, change.DeviceRemoved.Reason == userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_LOGOUT)
	case *userv1.UserEvent_DeviceLoggedOut:
		a.closeDevice(change.DeviceLoggedOut.DeviceId, true)
	case *userv1.UserEvent_UserDeleted:
		clear(a.routes) // Connection closes the connections itself
	}
}

// Attach starts sending to a device. Its errors are ErrNoDevice and
// ErrDeviceGone.
type Attach struct {
	noEffect
	Device userlog.DeviceID
	Route  Route
	Saved  int64 // the highest seq that the device has
}

func (o Attach) plan(a *Actor, _ *userlog.Batch) (any, error) {
	d := a.state.Device(o.Device)
	switch {
	case a.state.Deleted:
		return nil, userlog.ErrDeviceGone
	case d == nil:
		return nil, userlog.ErrNoDevice
	case d.State != chatv1.DeviceRowState_DEVICE_ROW_STATE_ACTIVE:
		return nil, userlog.ErrDeviceGone
	}
	return nil, nil
}

func (o Attach) saved(a *Actor) {
	a.attach(o.Device, o.Route, o.Saved)
	// This call may be late, and the device already somewhere else.
	a.findRoutes(0)
}

// Detach forgets a connection that has ended.
type Detach struct {
	noEffect
	Device userlog.DeviceID
	Conn   string
}

func (o Detach) plan(*Actor, *userlog.Batch) (any, error) { return nil, nil }
func (o Detach) saved(a *Actor)                           { a.connectionEnded(o.Device, o.Conn) }

// Ack says that a device has everything up to a seq.
type Ack struct {
	noEffect
	Device userlog.DeviceID
	Seq    int64
	Conn   string // on which the device said it
}

func (o Ack) plan(*Actor, *userlog.Batch) (any, error) { return nil, nil }
func (o Ack) saved(a *Actor)                           { a.confirmed(o.Device, o.Seq, o.Conn) }

// Wake makes sure that the user's unfinished tasks are worked on.
type Wake struct{ noEffect }

func (Wake) plan(*Actor, *userlog.Batch) (any, error) { return nil, nil }
func (Wake) saved(a *Actor)                           { a.hinted = true }

// devicesChecked has the answer of the User service.
type devicesChecked struct {
	noEffect
	noted  []string
	listed []userlog.Listed
}

func (o devicesChecked) plan(a *Actor, b *userlog.Batch) (any, error) {
	a.state.PlanDevicesChecked(b, o.noted, o.listed)
	return nil, nil
}

func (o devicesChecked) saved(a *Actor) {
	for device := range a.routes {
		if d := a.state.Device(device); d == nil || d.State == chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED {
			a.closeDevice(device.String(), false)
		}
	}
}

// noteExpired saves which messages have expired before any device had them.
type noteExpired struct{ noEffect }

func (noteExpired) plan(a *Actor, b *userlog.Batch) (any, error) {
	a.state.PlanExpired(b)
	return nil, nil
}

var _ = []Op{Send{}, Append{}, MarkRead{}, DeleteChat{}, RegisterDevice{}, UserEvent{}, Attach{}, Detach{}, Ack{}, Wake{}, devicesChecked{}, noteExpired{}, AppendToGroup{}, reserve{}}

// job is an Op on its way through the inbox.
type job struct {
	op    Op
	gone  <-chan struct{} // closed when the caller does not wait any more
	reply chan reply      // buffer 1
}

type reply struct {
	answer any
	err    error
}

func (j *job) answer(answer any, err error) {
	if j.reply != nil {
		j.reply <- reply{answer, err}
	}
}

func (j *job) abandoned() bool {
	select {
	case <-j.gone:
		return true
	default:
		return false
	}
}

// earliest returns the earlier of two times; zero means never.
func earliest(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}
