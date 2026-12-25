package events

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// The topics and the groups that read them.
const (
	TopicMediaLinks = "chat.media-links"
	GroupMediaLinks = "media-links"
	TopicUserEvents = "user.events"
	GroupUserEvents = "media-user-events"
)

// Links is told which messages use a file.
type Links interface {
	LinkAdded(ctx context.Context, m media.MessageID, id media.FileID, sentAt time.Time) error
	LinkRemoved(ctx context.Context, m media.MessageID) error
}

// HandleLinks handles the records of chat.media-links.
func HandleLinks(links Links) Handler {
	return func(ctx context.Context, value []byte) error {
		var change chatv1.MediaLinkChanged
		if err := proto.Unmarshal(value, &change); err != nil {
			return hopeless("not a media link")
		}
		m, err := media.ParseID[media.MessageID](change.MessageId)
		if err != nil {
			return hopeless("message_id: %w", err)
		}
		ctx = logging.With(ctx, slog.Any(logging.KeyMessageID, m))
		switch change.Op {
		case chatv1.MediaLinkOp_MEDIA_LINK_OP_ADD:
			id, err := media.ParseID[media.FileID](change.FileId)
			if err != nil {
				return hopeless("file_id: %w", err)
			}
			return links.LinkAdded(ctx, m, id, time.UnixMilli(change.AtMs))
		case chatv1.MediaLinkOp_MEDIA_LINK_OP_REMOVE:
			return links.LinkRemoved(ctx, m)
		}
		return hopeless("op: unknown")
	}
}

// Files is told about the owners of files.
type Files interface {
	AvatarChanged(ctx context.Context, owner media.UserID, now, before *media.FileID) error
	OwnerDeleted(ctx context.Context, owner media.UserID) error
}

// Transfers is told about users and their devices.
type Transfers interface {
	DeviceRemoved(ctx context.Context, u media.UserID, d media.DeviceID) error
	UserDeleted(ctx context.Context, u media.UserID) error
}

// HandleUsers handles the records of user.events. It skips changes that do not
// matter here, also those that are newer than this code.
func HandleUsers(files Files, transfers Transfers) Handler {
	return func(ctx context.Context, value []byte) error {
		var event userv1.UserEvent
		if err := proto.Unmarshal(value, &event); err != nil {
			return hopeless("not a user event")
		}
		u, err := media.ParseID[media.UserID](event.UserId)
		if err != nil {
			return hopeless("user_id: %w", err)
		}
		ctx = logging.With(ctx, slog.Any(logging.KeyUserID, u))
		switch change := event.Change.(type) {
		case *userv1.UserEvent_ProfileChanged:
			now, err := optionalFile(change.ProfileChanged.AvatarFileId)
			if err != nil {
				return hopeless("avatar_file_id: %w", err)
			}
			before, err := optionalFile(change.ProfileChanged.PreviousAvatarFileId)
			if err != nil {
				return hopeless("previous_avatar_file_id: %w", err)
			}
			if now == nil && before == nil {
				return nil
			}
			return files.AvatarChanged(ctx, u, now, before)
		case *userv1.UserEvent_DeviceRemoved:
			d, err := media.ParseID[media.DeviceID](change.DeviceRemoved.DeviceId)
			if err != nil {
				return hopeless("device_id: %w", err)
			}
			return transfers.DeviceRemoved(ctx, u, d)
		case *userv1.UserEvent_UserDeleted:
			if err := files.OwnerDeleted(ctx, u); err != nil {
				return err
			}
			return transfers.UserDeleted(ctx, u)
		}
		return nil
	}
}

func optionalFile(text string) (*media.FileID, error) {
	if text == "" {
		return nil, nil
	}
	id, err := media.ParseID[media.FileID](text)
	return &id, err
}
