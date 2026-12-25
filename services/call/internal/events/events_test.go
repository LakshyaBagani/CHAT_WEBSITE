package events

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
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

type calls struct {
	asked   bool
	group   call.GroupID
	version int64
	users   []call.UserID
	err     error
}

func (c *calls) MembersRemoved(_ context.Context, g call.GroupID, version int64, us []call.UserID) error {
	c.asked, c.group, c.version, c.users = true, g, version, us
	return c.err
}

func TestWhichEventsCount(t *testing.T) {
	t.Parallel()
	group, user := uuid.New(), uuid.New()
	removed := func(group string, users ...string) *groupv1.GroupEvent {
		return &groupv1.GroupEvent{Meta: &commonv1.EventMeta{Version: 7}, GroupId: group,
			Change: &groupv1.GroupEvent_MembersRemoved{MembersRemoved: &groupv1.MembersRemoved{UserIds: users}}}
	}
	for name, tt := range map[string]struct {
		event    *groupv1.GroupEvent
		users    []call.UserID
		asked    bool
		hopeless bool
	}{
		"removed":              {event: removed(group.String(), user.String()), asked: true, users: []call.UserID{call.UserID(user)}},
		"nobody removed":       {event: removed(group.String())}, // must not mean everybody
		"group deleted":        {event: &groupv1.GroupEvent{Meta: &commonv1.EventMeta{Version: 7}, GroupId: group.String(), Change: &groupv1.GroupEvent_Deleted{Deleted: &groupv1.GroupDeleted{}}}, asked: true},
		"members added":        {event: &groupv1.GroupEvent{Change: &groupv1.GroupEvent_MembersAdded{MembersAdded: &groupv1.MembersAdded{}}}},
		"from a newer version": {event: &groupv1.GroupEvent{GroupId: "?"}},
		"bad group":            {event: removed("?", user.String()), hopeless: true},
		"bad user":             {event: removed(group.String(), "?"), hopeless: true},
	} {
		value, err := proto.Marshal(tt.event)
		if err != nil {
			t.Fatal(err)
		}
		c := &calls{}
		err = (&Consumer{calls: c}).handle(t.Context(), value)
		if errors.Is(err, errHopeless) != tt.hopeless || (err != nil) != tt.hopeless {
			t.Errorf("%s: error %v", name, err)
		}
		if c.asked != tt.asked || tt.asked && (c.group != call.GroupID(group) || c.version != 7 || !slices.Equal(c.users, tt.users)) {
			t.Errorf("%s: %+v", name, c)
		}
		if tt.asked {
			c.err = errors.New("redis is away")
			if err := (&Consumer{calls: c}).handle(t.Context(), value); err == nil || errors.Is(err, errHopeless) {
				t.Errorf("error %v, want one that is tried again", err)
			}
		}
	}
	if err := (&Consumer{calls: &calls{}}).handle(t.Context(), []byte{0xff}); !errors.Is(err, errHopeless) {
		t.Errorf("rubbish: %v", err)
	}
}
