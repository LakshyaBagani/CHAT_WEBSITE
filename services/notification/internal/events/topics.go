package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	usualSession = 45 * time.Second
	// A ring lasts 45 seconds, so the calls of a dead server must move sooner.
	callsSession = 10 * time.Second
)

// Commander carries out push commands: a *notification.Pusher.
type Commander interface {
	Handle(ctx context.Context, c notification.Command) error
}

// Messages is the topic with commands from Chat.
func Messages(to Commander) Topic[notification.Command] {
	return commands("notify.push", "notification-push", usualSession, to)
}

// Calls is the topic with commands from Call. It has its own consumer, so that
// messages never delay ringing.
func Calls(to Commander) Topic[notification.Command] {
	return commands("notify.calls", "notification-calls", callsSession, to)
}

func commands(name, group string, session time.Duration, to Commander) Topic[notification.Command] {
	return Topic[notification.Command]{Name: name, Group: group, Session: session, Decode: decodeCommand,
		Handle: func(ctx context.Context, c notification.Command) error {
			err := to.Handle(logging.With(ctx, slog.Any(logging.KeyUserID, c.User), slog.String("command", string(c.Kind))), c)
			if errors.Is(err, notification.ErrGivenUp) {
				return fmt.Errorf("%w: %w", errHopeless, err)
			}
			return err
		}}
}

// reader collects the first problem of a record.
type reader struct{ err error }

func read[T notification.AnyID](r *reader, field, text string) T {
	id, err := notification.ParseID[T](text)
	if err != nil && r.err == nil {
		r.err = fmt.Errorf("%s: %w", field, err) // without the value
	}
	return id
}

func (r *reader) chat(ref *commonv1.ChatRef) (c notification.Chat) {
	switch ref.GetKind() {
	case commonv1.ChatKind_CHAT_KIND_DIRECT:
		c.Kind = notification.Direct
	case commonv1.ChatKind_CHAT_KIND_GROUP:
		c.Kind = notification.Group
	default:
		r.fail("chat: unknown kind")
	}
	c.ID = read[notification.ChatID](r, "chat id", ref.GetId())
	return c
}

func (r *reader) fail(text string) {
	if r.err == nil {
		r.err = errors.New(text)
	}
}

func decodeCommand(value []byte) (c notification.Command, err error) {
	var in notificationv1.PushCommand
	if err := proto.Unmarshal(value, &in); err != nil {
		return c, errors.New("not a PushCommand") // err could quote the record
	}
	r := &reader{}
	c.Event = read[notification.EventID](r, "event id", in.GetMeta().GetEventId())
	c.User = read[notification.UserID](r, "user id", in.GetUserId())
	c.At = time.UnixMilli(in.GetMeta().GetOccurredAtMs())
	if in.ExpiresAtMs != 0 {
		c.Expires = time.UnixMilli(in.ExpiresAtMs)
	}
	switch command := in.Command.(type) {
	case *notificationv1.PushCommand_Message:
		m := command.Message
		c.Kind, c.Chat, c.Preview = notification.Message, r.chat(m.GetChat()), logging.NewSecret(m.GetPreview())
		c.Message = read[notification.MessageID](r, "message id", m.GetMessageId())
		c.Sender = read[notification.UserID](r, "sender id", m.GetSenderId())
	case *notificationv1.PushCommand_Dismiss:
		c.Kind, c.Chat = notification.Dismiss, r.chat(command.Dismiss.GetChat())
		c.UpTo = time.UnixMilli(command.Dismiss.GetUpToMs())
	case *notificationv1.PushCommand_Retract:
		c.Kind, c.Chat = notification.Retract, r.chat(command.Retract.GetChat())
		c.Message = read[notification.MessageID](r, "message id", command.Retract.GetMessageId())
	case *notificationv1.PushCommand_MissedCall:
		m := command.MissedCall
		c.Kind, c.Chat, c.Video = notification.MissedCall, r.chat(m.GetChat()), m.GetVideo()
		c.Call = read[notification.CallID](r, "call id", m.GetCallId())
		c.Sender = read[notification.UserID](r, "caller id", m.GetCallerId())
	case *notificationv1.PushCommand_Ring:
		m := command.Ring
		c.Kind, c.Chat, c.Video = notification.RingCall, r.chat(m.GetChat()), m.GetVideo()
		c.Call = read[notification.CallID](r, "call id", m.GetCallId())
		c.Sender = read[notification.UserID](r, "caller id", m.GetCallerId())
		if c.Expires.IsZero() {
			r.fail("a ring that never expires")
		}
	case *notificationv1.PushCommand_StopRing:
		c.Kind = notification.StopRing
		c.Call = read[notification.CallID](r, "call id", command.StopRing.GetCallId())
	default:
		r.fail("unknown command")
	}
	return c, r.err
}

// Phones forgets devices and accounts: a *notification.Settings.
type Phones interface {
	RemoveDevice(ctx context.Context, u notification.UserID, d notification.DeviceID) error
	DeleteUser(ctx context.Context, u notification.UserID) error
}

// userGone is what matters here of a user event.
type userGone struct {
	user    notification.UserID
	device  notification.DeviceID // of a device that logged out or was removed
	account bool                  // the whole account is deleted
}

// Users is the topic with the events of User.
func Users(phones Phones) Topic[userGone] {
	return Topic[userGone]{Name: "user.events", Group: "notification-user-events", Session: usualSession, Decode: decodeUserEvent,
		Handle: func(ctx context.Context, e userGone) error {
			ctx = logging.With(ctx, slog.Any(logging.KeyUserID, e.user))
			switch {
			case e.account:
				return phones.DeleteUser(ctx, e.user)
			case e.device != notification.DeviceID{}:
				return phones.RemoveDevice(ctx, e.user, e.device)
			}
			return nil
		}}
}

func decodeUserEvent(value []byte) (e userGone, err error) {
	var in userv1.UserEvent
	if err := proto.Unmarshal(value, &in); err != nil {
		return e, errors.New("not a UserEvent")
	}
	r := &reader{}
	switch change := in.Change.(type) {
	case *userv1.UserEvent_DeviceLoggedOut:
		e.device = read[notification.DeviceID](r, "device id", change.DeviceLoggedOut.GetDeviceId())
	case *userv1.UserEvent_DeviceRemoved:
		e.device = read[notification.DeviceID](r, "device id", change.DeviceRemoved.GetDeviceId())
	case *userv1.UserEvent_UserDeleted:
		e.account = true
	default:
		return e, nil // does not matter here
	}
	e.user = read[notification.UserID](r, "user id", in.GetUserId())
	return e, r.err
}
