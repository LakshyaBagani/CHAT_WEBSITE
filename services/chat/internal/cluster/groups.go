package cluster

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// AppendToGroup adds a message to the log of a group, at its master. The id of the
// group says in which shard that is, like that of a user: many groups share a shard.
// The place is nil if the result is not DONE, or if the message has expired.
func (r *Router) AppendToGroup(ctx context.Context, item *chatv1.GroupAppendRequest) (*chatv1.LogPlace, chatv1.AppendResult) {
	const again = chatv1.AppendResult_APPEND_RESULT_RETRY
	group, err := userlog.ParseID[userlog.UserID](item.GroupId)
	if err != nil || r.GroupLogs == nil || item.Entry.GetMessage() == nil {
		return nil, again
	}
	if logs, ok := r.GroupLogs(group); ok {
		answer, err := logs.Do(ctx, group, actor.AppendToGroup{Append: actor.Append{Entry: item.Entry, After: item.AfterMessageId, Trace: r.trace(ctx)}})
		switch {
		case errors.Is(err, userlog.ErrOutOfOrder):
			return nil, chatv1.AppendResult_APPEND_RESULT_OUT_OF_ORDER
		case err != nil:
			return nil, again
		}
		place, _ := answer.(*chatv1.LogPlace)
		return place, chatv1.AppendResult_APPEND_RESULT_DONE
	}
	master, ok := r.table.Table().MasterOf(uuid.UUID(group))
	if !ok {
		return nil, again
	}
	resp := &chatv1.GroupAppendResponse{}
	err = r.forward(ctx, master, func(ctx context.Context, conn grpc.ClientConnInterface) error {
		return conn.Invoke(ctx, fullMethod(groupAppendMethod), item, resp)
	})
	if err != nil {
		return nil, again
	}
	return resp.Place, resp.Result
}
