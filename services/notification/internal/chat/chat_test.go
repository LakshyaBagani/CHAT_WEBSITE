package chat

import (
	"context"
	"log/slog"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

type fakeChat struct {
	chatv1.ChatServiceClient
	fails []codes.Code
	got   []*chatv1.AppendRequest
}

func (f *fakeChat) Append(_ context.Context, r *chatv1.AppendRequest, _ ...grpc.CallOption) (*chatv1.AppendResponse, error) {
	f.got = append(f.got, r)
	if n := len(f.got); n <= len(f.fails) {
		return nil, status.Error(f.fails[n-1], "no")
	}
	return &chatv1.AppendResponse{Results: []chatv1.AppendResult{chatv1.AppendResult_APPEND_RESULT_DONE, chatv1.AppendResult_APPEND_RESULT_RETRY}}, nil
}

func TestAppend(t *testing.T) {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "notification"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	entry := func(kind notification.ChatKind, until int64) notification.MuteEntry {
		return notification.MuteEntry{ID: storetest.NewID[notification.EventID]().UUID, User: storetest.NewID[notification.UserID](),
			Chat: notification.Chat{Kind: kind, ID: storetest.NewID[notification.ChatID]()}, Until: until}
	}
	entries := []notification.MuteEntry{entry(notification.Direct, -1), entry(notification.Group, 5)}

	f := &fakeChat{fails: []codes.Code{codes.Unavailable}}
	saved, err := NewLog(f, tel).Append(t.Context(), entries)
	if err != nil || !slices.Equal(saved, []bool{true, false}) || len(f.got) != 2 {
		t.Fatalf("%v, %v after %d calls", saved, err, len(f.got))
	}
	for i, kind := range []commonv1.ChatKind{commonv1.ChatKind_CHAT_KIND_DIRECT, commonv1.ChatKind_CHAT_KIND_GROUP} {
		item, e := f.got[1].Items[i], entries[i]
		s := item.GetEntry().GetChatSettings()
		if item.UserId != e.User.String() || item.Entry.EntryId != e.ID.String() || s.GetChat().GetKind() != kind ||
			s.GetChat().GetId() != e.Chat.ID.String() || s.GetMutedUntilMs() != e.Until {
			t.Errorf("item %d is %v", i, item)
		}
	}
	f = &fakeChat{fails: []codes.Code{codes.InvalidArgument}}
	if _, err := NewLog(f, tel).Append(t.Context(), entries); err == nil || len(f.got) != 1 {
		t.Errorf("%v after %d calls", err, len(f.got))
	}
}
