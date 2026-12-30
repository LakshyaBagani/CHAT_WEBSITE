package events

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

// groupLog is a fake of the log of one group. The first answers are in answers.
type groupLog struct {
	answers []chatv1.AppendResult
	expired bool
	asked   []*chatv1.GroupAppendRequest
}

func (g *groupLog) AppendToGroup(_ context.Context, r *chatv1.GroupAppendRequest) (*chatv1.LogPlace, chatv1.AppendResult) {
	g.asked = append(g.asked, r)
	if n := len(g.asked); n <= len(g.answers) && g.answers[n-1] != done {
		return nil, g.answers[n-1]
	}
	if g.expired {
		return nil, done
	}
	return &chatv1.LogPlace{Seq: 7, PrevSeq: proto.Int64(6)}, done
}

const (
	done  = chatv1.AppendResult_APPEND_RESULT_DONE
	early = chatv1.AppendResult_APPEND_RESULT_OUT_OF_ORDER
	retry = chatv1.AppendResult_APPEND_RESULT_RETRY
)

// The members, and the sender because of the number, are told only when the group has the
// message.
func TestTellingTheMembers(t *testing.T) {
	t.Parallel()
	us := ids(4)
	sender, down := us[0], us[3]
	for _, tt := range []struct {
		name    string
		log     groupLog
		only    []string
		want    []string // who is told
		left    []string
		nothing bool // no report
	}{
		{name: "all", want: us, left: []string{down}},
		{name: "some are left", only: []string{us[1]}, want: us[1:2]},
		{name: "the group cannot take it now", log: groupLog{answers: []chatv1.AppendResult{retry}}, nothing: true},
		{name: "the one before is missing", log: groupLog{answers: []chatv1.AppendResult{early}}, left: us},
		{name: "it has expired", log: groupLog{expired: true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			l := newLogs(down)
			d, reports := reporting(l, listOf(us...))
			d.Groups, d.SharedGroups = &tt.log, true
			task := groupCopy(sender)
			task.Report, task.GetGroup().Version, task.AfterMessageId, task.OnlyUserIds = true, 3, uuid.NewString(), tt.only
			if err := Copies(d, &producer{}, tel()).Handle(t.Context(), []*chatv1.CopyTask{task}); err != nil {
				t.Fatal(err)
			}
			var told []string
			for _, item := range l.items {
				told = append(told, item.UserId)
				if !item.Shared || item.Place.GetSeq() != 7 || item.Place.GetPrevSeq() != 6 || item.AfterMessageId != "" || item.Entry.GroupVersion != 3 {
					t.Errorf("item %v", item)
				}
			}
			slices.Sort(told)
			same(t, "told", told, tt.want)
			got := reports.take()
			if tt.nothing != (len(got) == 0) {
				t.Fatalf("reports %v", got)
			}
			if len(got) > 0 {
				left := slices.Sorted(slices.Values(got[0].LeftUserIds))
				same(t, "left", left, tt.left)
			}
		})
	}
}

// Without a report the worker looks after the members itself, until the group has it.
func TestTellingTheMembersSurely(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		us := ids(3)
		l, log := newLogs(), &groupLog{answers: []chatv1.AppendResult{retry, retry, early}}
		d := deps(l, listOf(us...))
		d.Groups, d.SharedGroups = log, true
		task := groupCopy(us[0])
		task.AfterMessageId = uuid.NewString()
		if err := Copies(d, &producer{}, tel()).Handle(t.Context(), []*chatv1.CopyTask{task}); err != nil {
			t.Fatal(err)
		}
		same(t, "told", l.users(), us[1:])
		if len(log.asked) != 4 || log.asked[3].AfterMessageId != "" {
			t.Errorf("%d requests to the group", len(log.asked))
		}
	})
}
