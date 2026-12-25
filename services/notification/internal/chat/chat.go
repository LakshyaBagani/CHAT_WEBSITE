// Package chat writes mutes into users' logs, which the Chat service keeps.
package chat

import (
	"context"
	"fmt"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/remote"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// Log calls ChatService.Append.
type Log struct {
	client  chatv1.ChatServiceClient
	service *remote.Service
}

// NewLog uses a connection made with telemetry.DialOptions("chat").
func NewLog(client chatv1.ChatServiceClient, t *telemetry.Telemetry) *Log {
	return &Log{client: client, service: remote.New("chat", t)}
}

// Append adds a chat_settings entry for each mute.
func (l *Log) Append(ctx context.Context, entries []notification.MuteEntry) (saved []bool, err error) {
	req := &chatv1.AppendRequest{Items: make([]*chatv1.AppendItem, len(entries))}
	for i, e := range entries {
		kind := commonv1.ChatKind_CHAT_KIND_DIRECT
		if e.Chat.Kind == notification.Group {
			kind = commonv1.ChatKind_CHAT_KIND_GROUP
		}
		req.Items[i] = &chatv1.AppendItem{UserId: e.User.String(), Entry: &chatv1.LogEntry{
			EntryId: e.ID.String(),
			Body: &chatv1.LogEntry_ChatSettings{ChatSettings: &chatv1.ChatSettings{
				Chat: &commonv1.ChatRef{Kind: kind, Id: e.Chat.ID.String()}, MutedUntilMs: e.Until,
			}},
		}}
	}
	var resp *chatv1.AppendResponse
	err = l.service.Call(ctx, func(ctx context.Context) (err error) {
		resp, err = l.client.Append(ctx, req)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("append mutes: %w", err)
	}
	saved = make([]bool, len(resp.GetResults()))
	for i, result := range resp.GetResults() {
		saved[i] = result == chatv1.AppendResult_APPEND_RESULT_DONE
	}
	return saved, nil
}
