package events

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
)

func TestOffsetsMoveOnlyOverFinishedRecords(t *testing.T) {
	t.Parallel()
	p := newPartition()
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

type closed struct {
	user   connection.UserID
	device *connection.DeviceID
	reason connection.CloseReason
}

type closer struct {
	got []closed
	err error
}

func (c *closer) CloseEverywhere(_ context.Context, u connection.UserID, d *connection.DeviceID, r connection.CloseReason) error {
	c.got = append(c.got, closed{u, d, r})
	return c.err
}

func TestWhichEventsCloseConnections(t *testing.T) {
	t.Parallel()
	user, device := uuid.New(), uuid.New()
	removed := func(id string, why userv1.DeviceRemovedReason) *userv1.UserEvent {
		return &userv1.UserEvent{UserId: user.String(), Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: id, Reason: why}}}
	}
	for name, tt := range map[string]struct {
		event    *userv1.UserEvent
		want     *connection.CloseReason // nil: nothing is closed
		hopeless bool
	}{
		"removed by the phone":  {event: removed(device.String(), userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_REMOVED_BY_PHONE), want: new(connection.Removed)},
		"website logged out":    {event: removed(device.String(), userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_LOGOUT), want: new(connection.LoggedOut)},
		"phone logged out":      {event: &userv1.UserEvent{UserId: user.String(), Change: &userv1.UserEvent_DeviceLoggedOut{DeviceLoggedOut: &userv1.DeviceLoggedOut{DeviceId: device.String()}}}, want: new(connection.LoggedOut)},
		"account deleted":       {event: &userv1.UserEvent{UserId: user.String(), Change: &userv1.UserEvent_UserDeleted{}}, want: new(connection.AccountDeleted)},
		"profile changed":       {event: &userv1.UserEvent{UserId: user.String(), Change: &userv1.UserEvent_ProfileChanged{}}},
		"from a newer version":  {event: &userv1.UserEvent{UserId: "?"}},
		"device is not an id":   {event: removed("x", 0), hopeless: true},
		"deleted without an id": {event: &userv1.UserEvent{Change: &userv1.UserEvent_UserDeleted{}}, hopeless: true},
	} {
		t.Run(name, func(t *testing.T) {
			value, err := proto.Marshal(tt.event)
			if err != nil {
				t.Fatal(err)
			}
			c := &closer{}
			err = (&Consumer{closer: c}).handle(t.Context(), value)
			if errors.Is(err, errHopeless) != tt.hopeless || (err != nil) != tt.hopeless {
				t.Errorf("error %v", err)
			}
			if tt.want == nil {
				if len(c.got) != 0 {
					t.Errorf("closed %v", c.got)
				}
				return
			}
			if len(c.got) != 1 || c.got[0].reason != *tt.want || c.got[0].user != connection.UserID(user) {
				t.Fatalf("closed %+v", c.got)
			}
			if all := c.got[0].device == nil; all != (*tt.want == connection.AccountDeleted) {
				t.Errorf("all devices: %v", all)
			}
		})
	}
	c := &closer{err: errors.New("redis is down")}
	value, _ := proto.Marshal(removed(device.String(), 0))
	if err := (&Consumer{closer: c}).handle(t.Context(), value); err == nil || errors.Is(err, errHopeless) {
		t.Errorf("error %v, want one that is tried again", err)
	}
	if err := (&Consumer{closer: c}).handle(t.Context(), []byte{0xff}); !errors.Is(err, errHopeless) {
		t.Errorf("rubbish: %v", err)
	}
}
