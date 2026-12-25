package events

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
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

type forgetter struct {
	got []presence.UserID
	err error
}

func (f *forgetter) Forget(_ context.Context, u presence.UserID) error {
	f.got = append(f.got, u)
	return f.err
}

func TestOnlyDeletedAccountsAreForgotten(t *testing.T) {
	t.Parallel()
	user := uuid.New()
	for name, tt := range map[string]struct {
		event    *userv1.UserEvent
		forgets  bool
		hopeless bool
	}{
		"account deleted":       {event: &userv1.UserEvent{UserId: user.String(), Change: &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}}, forgets: true},
		"blocks changed":        {event: &userv1.UserEvent{UserId: user.String(), Change: &userv1.UserEvent_BlocksChanged{BlocksChanged: &userv1.BlocksChanged{}}}},
		"from a newer version":  {event: &userv1.UserEvent{UserId: "?"}},
		"deleted without an id": {event: &userv1.UserEvent{Change: &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}}, hopeless: true},
	} {
		value, err := proto.Marshal(tt.event)
		if err != nil {
			t.Fatal(err)
		}
		f := &forgetter{}
		err = (&Consumer{forgetter: f}).handle(t.Context(), value)
		if errors.Is(err, errHopeless) != tt.hopeless || (err != nil) != tt.hopeless {
			t.Errorf("%s: error %v", name, err)
		}
		if (len(f.got) == 1) != tt.forgets || tt.forgets && f.got[0] != presence.UserID(user) {
			t.Errorf("%s: forgot %v", name, f.got)
		}
		if tt.forgets {
			f.err = errors.New("redis is away")
			if err := (&Consumer{forgetter: f}).handle(t.Context(), value); err == nil || errors.Is(err, errHopeless) {
				t.Errorf("error %v, want one that is tried again", err)
			}
		}
	}
	if err := (&Consumer{forgetter: &forgetter{}}).handle(t.Context(), []byte{0xff}); !errors.Is(err, errHopeless) {
		t.Errorf("rubbish: %v", err)
	}
}
