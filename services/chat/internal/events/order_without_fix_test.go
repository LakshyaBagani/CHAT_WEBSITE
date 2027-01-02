package events

import (
	"testing"
	"testing/synctest"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

// Without CHAT_FIX_COPY_ORDER a copy names no earlier one. After a member's shard
// was away for a minute, he then gets the second message before the first, with
// any store. This shows that it is so, not that it should be.
func TestWithoutTheFixALaterCopyPassesOneThatWasAway(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		users := ids(3)
		l, m, p := newLogs(users[2]), &members{version: 1, list: users}, &producer{}
		first := groupCopy(users[0])
		second := proto.CloneOf(first)
		second.Message.MessageId = uuid.NewString()
		topic := Copies(deps(l, m), p, tel())
		if err := topic.Handle(t.Context(), []*chatv1.CopyTask{first}); err != nil {
			t.Fatal(err)
		}
		clear(l.down)
		if err := topic.Handle(t.Context(), []*chatv1.CopyTask{second}); err != nil {
			t.Fatal(err)
		}
		rest, err := decodeCopy(p.got[0].Value)
		if err != nil {
			t.Fatal(err)
		}
		if err := CopyRetries(deps(l, m), tel()).Handle(t.Context(), []*chatv1.CopyTask{rest}); err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, e := range l.got[users[2]] {
			got = append(got, e.EntryId)
		}
		same(t, "the log of who was away", got, []string{second.Message.MessageId, first.Message.MessageId})
	})
}
