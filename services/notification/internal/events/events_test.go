package events

import (
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

func TestOffsetsMoveOnlyOverFinishedRecords(t *testing.T) {
	p := newPartition(t.Context())
	var rs []*kgo.Record
	for offset := range int64(5) {
		r := &kgo.Record{Offset: offset * 2} // offsets can have gaps
		rs = append(rs, r)
		p.start(r)
	}
	for _, step := range []struct {
		finish int
		want   *kgo.Record
	}{{1, nil}, {2, nil}, {0, rs[2]}, {4, nil}, {3, rs[4]}} {
		if got := p.finish(rs[step.finish]); got != step.want {
			t.Errorf("after record %d: commit %v, want %v", step.finish, got, step.want)
		}
	}
	if len(p.done) != 0 || len(p.waiting) != 0 {
		t.Error("something is left")
	}
}

func TestLanes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLanes()
		var mu sync.Mutex
		got := map[string][]int{}
		for i := range 50 {
			for _, key := range []string{"a", "b", "slow"} {
				l.add(key, func() {
					if key == "slow" {
						time.Sleep(time.Hour)
					}
					mu.Lock()
					defer mu.Unlock()
					got[key] = append(got[key], i)
				})
			}
		}
		synctest.Wait()
		mu.Lock()
		if len(got["a"]) != 50 || len(got["b"]) != 50 || len(got["slow"]) != 0 {
			t.Errorf("a slow key holds up others: %v", got)
		}
		mu.Unlock()
		l.wait()
		for key, list := range got {
			for i, n := range list {
				if i != n {
					t.Fatalf("%s: %v", key, list)
				}
			}
		}
		if len(got["slow"]) != 50 || len(l.waiting) != 0 {
			t.Error("something is left")
		}
	})
}

func TestDecodeCommand(t *testing.T) {
	id := uuid.NewString
	event, user, other, message, call := id(), id(), id(), id(), id()
	chat := &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: other}
	parse := func(text string) uuid.UUID { return uuid.MustParse(text) }
	base := notification.Command{Event: notification.EventID{UUID: parse(event)}, User: notification.UserID{UUID: parse(user)},
		At: time.UnixMilli(5), Expires: time.UnixMilli(9), Chat: notification.Chat{Kind: notification.Direct, ID: notification.ChatID{UUID: parse(other)}}}
	want := func(change func(*notification.Command)) *notification.Command { c := base; change(&c); return &c }
	sender := notification.UserID{UUID: parse(other)}

	for name, tt := range map[string]struct {
		in     *notificationv1.PushCommand
		change func(*notificationv1.PushCommand)
		want   *notification.Command // nil: hopeless
	}{
		"message": {in: &notificationv1.PushCommand{Command: &notificationv1.PushCommand_Message{Message: &notificationv1.MessagePush{Chat: chat, MessageId: message, SenderId: other, Preview: "hi"}}},
			want: want(func(c *notification.Command) {
				c.Kind, c.Message, c.Sender, c.Preview = notification.Message, notification.MessageID{UUID: parse(message)}, sender, logging.NewSecret("hi")
			})},
		"dismiss": {in: &notificationv1.PushCommand{Command: &notificationv1.PushCommand_Dismiss{Dismiss: &notificationv1.DismissPush{Chat: chat, UpToMs: 7}}},
			want: want(func(c *notification.Command) { c.Kind, c.UpTo = notification.Dismiss, time.UnixMilli(7) })},
		"retract": {in: &notificationv1.PushCommand{Command: &notificationv1.PushCommand_Retract{Retract: &notificationv1.RetractPush{Chat: chat, MessageId: message}}},
			want: want(func(c *notification.Command) {
				c.Kind, c.Message = notification.Retract, notification.MessageID{UUID: parse(message)}
			})},
		"missed call": {in: &notificationv1.PushCommand{Command: &notificationv1.PushCommand_MissedCall{MissedCall: &notificationv1.MissedCallPush{Chat: chat, CallId: call, CallerId: other, Video: true}}},
			want: want(func(c *notification.Command) {
				c.Kind, c.Call, c.Sender, c.Video = notification.MissedCall, notification.CallID{UUID: parse(call)}, sender, true
			})},
		"ring": {in: &notificationv1.PushCommand{Command: &notificationv1.PushCommand_Ring{Ring: &notificationv1.RingPush{Chat: chat, CallId: call, CallerId: other}}},
			want: want(func(c *notification.Command) {
				c.Kind, c.Call, c.Sender = notification.RingCall, notification.CallID{UUID: parse(call)}, sender
			})},
		"stop ring": {in: &notificationv1.PushCommand{Command: &notificationv1.PushCommand_StopRing{StopRing: &notificationv1.StopRingPush{CallId: call}}},
			want: want(func(c *notification.Command) {
				c.Kind, c.Call, c.Chat = notification.StopRing, notification.CallID{UUID: parse(call)}, notification.Chat{}
			})},
		"ring without an end": {in: &notificationv1.PushCommand{Command: &notificationv1.PushCommand_Ring{Ring: &notificationv1.RingPush{Chat: chat, CallId: call, CallerId: other}}},
			change: func(c *notificationv1.PushCommand) { c.ExpiresAtMs = 0 }},
		"nothing": {in: &notificationv1.PushCommand{}},
		"no user": {in: &notificationv1.PushCommand{Command: &notificationv1.PushCommand_StopRing{StopRing: &notificationv1.StopRingPush{CallId: call}}},
			change: func(c *notificationv1.PushCommand) { c.UserId = "secret-91" }},
		"no chat": {in: &notificationv1.PushCommand{Command: &notificationv1.PushCommand_Retract{Retract: &notificationv1.RetractPush{MessageId: message}}}},
	} {
		t.Run(name, func(t *testing.T) {
			tt.in.Meta, tt.in.UserId, tt.in.ExpiresAtMs = &commonv1.EventMeta{EventId: event, OccurredAtMs: 5}, user, 9
			if tt.change != nil {
				tt.change(tt.in)
			}
			value, err := proto.Marshal(tt.in)
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodeCommand(value)
			if (err == nil) != (tt.want != nil) || err != nil && strings.Contains(err.Error(), "secret-91") {
				t.Fatalf("got %v", err)
			}
			if tt.want != nil && got != *tt.want {
				t.Errorf("got %+v, want %+v", got, *tt.want)
			}
		})
	}
	if _, err := decodeCommand([]byte("\xffsecret-91")); err == nil || strings.Contains(err.Error(), "secret-91") {
		t.Errorf("rubbish: %v", err)
	}
}

func TestUserEvents(t *testing.T) {
	u, d := storetest.NewID[notification.UserID](), storetest.NewID[notification.DeviceID]()
	for name, tt := range map[string]struct {
		event    *userv1.UserEvent
		left     int // phones
		hopeless bool
	}{
		"logged out": {event: &userv1.UserEvent{Change: &userv1.UserEvent_DeviceLoggedOut{DeviceLoggedOut: &userv1.DeviceLoggedOut{DeviceId: d.String()}}}, left: 1},
		"removed":    {event: &userv1.UserEvent{Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: d.String()}}}, left: 1},
		"deleted":    {event: &userv1.UserEvent{Change: &userv1.UserEvent_UserDeleted{}}, left: 0},
		"profile":    {event: &userv1.UserEvent{Change: &userv1.UserEvent_ProfileChanged{}}, left: 2},
		"no device":  {event: &userv1.UserEvent{Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{}}}, left: 2, hopeless: true},
	} {
		t.Run(name, func(t *testing.T) {
			store := &storetest.Fake{}
			gone, stays := storetest.NewPhone(notification.Android), storetest.NewPhone(notification.IOS)
			gone.Device = d
			for _, p := range []notification.Phone{gone, stays} {
				if err := store.SetPhone(t.Context(), u, p, time.Now()); err != nil {
					t.Fatal(err)
				}
			}
			tt.event.UserId = u.String()
			value, err := proto.Marshal(tt.event)
			if err != nil {
				t.Fatal(err)
			}
			topic := Users(notification.NewSettings(store, func() {}, time.Now))
			for range 2 { // records can arrive twice
				e, err := topic.Decode(value)
				if (err != nil) != tt.hopeless {
					t.Fatalf("got %v", err)
				}
				if err == nil {
					if err := topic.Handle(t.Context(), e); err != nil {
						t.Fatal(err)
					}
				}
			}
			if !tt.hopeless && tt.left < 2 { // its access token still works
				if err := store.SetPhone(t.Context(), u, gone, time.Now()); err != notification.ErrLoggedOut {
					t.Errorf("a removed phone saves a token: %v", err)
				}
			}
			if list, _ := store.Recipients(t.Context(), u, notification.Chat{}, time.Now()); len(list) != tt.left {
				t.Errorf("%d phones left", len(list))
			}
		})
	}
}
