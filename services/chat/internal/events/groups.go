package events

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

// GroupLogs adds messages to the logs of groups: a *cluster.Router.
type GroupLogs interface {
	AppendToGroup(ctx context.Context, item *chatv1.GroupAppendRequest) (*chatv1.LogPlace, chatv1.AppendResult)
}

var errGroupLog = errors.New("the log of the group did not take the message")

// toGroup brings a message into the log of its group, once. inOrder is false if the
// log does not have the message that the sender had sent before it.
func (f *fanout) toGroup(ctx context.Context, t *chatv1.CopyTask) (place *chatv1.LogPlace, inOrder bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	place, result := f.groups.AppendToGroup(ctx, &chatv1.GroupAppendRequest{GroupId: t.GetGroup().GetGroupId(),
		Entry: groupEntry(t), AfterMessageId: t.AfterMessageId})
	switch result {
	case chatv1.AppendResult_APPEND_RESULT_DONE:
		return place, true, nil
	case chatv1.AppendResult_APPEND_RESULT_OUT_OF_ORDER:
		return nil, false, nil
	}
	return nil, false, errGroupLog
}

// groupEntry is what the log of a group has: also which member list allowed the message.
func groupEntry(t *chatv1.CopyTask) *chatv1.LogEntry {
	e := copyEntry(t)
	e.GroupVersion = t.GetGroup().GetVersion()
	return e
}

// sharedItem tells a member that the log of the group has a message, at this place. The
// order of the messages is that of the log.
func sharedItem(t *chatv1.CopyTask, place *chatv1.LogPlace) *chatv1.AppendItem {
	return &chatv1.AppendItem{Entry: groupEntry(t), Place: place, Shared: true}
}

// toGroupSurely repeats it until it is done. It is for copies whose master does not
// look after them.
func (f *fanout) toGroupSurely(ctx context.Context, t *chatv1.CopyTask) (*chatv1.LogPlace, error) {
	for failed := 0; ; failed++ {
		place, inOrder, err := f.toGroup(ctx, t)
		if err == nil && inOrder {
			return place, nil
		}
		if err == nil { // the one before it is from before there was a log
			t = proto.CloneOf(t)
			t.AfterMessageId = ""
			continue
		}
		if !pause(ctx, failed) {
			return nil, ctx.Err()
		}
	}
}
