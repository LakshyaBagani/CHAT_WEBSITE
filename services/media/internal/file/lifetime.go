package file

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/postgres"
)

const (
	unfinishedFor = 7 * 24 * time.Hour // then an upload is given up
	deleteAtOnce  = 500
	erasers       = 16
)

// LinkAdded notes that a message with the file was sent. It does nothing when
// it is repeated.
//
// If the message was deleted before this arrived, the file ends up as if both
// had come in order: without this link, and unlinked if it has no other.
func (s *Service) LinkAdded(ctx context.Context, m media.MessageID, id media.FileID, sentAt time.Time) error {
	now := s.Now()
	return s.DB.InTx(ctx, "add_link", func(ctx context.Context, tx *postgres.Tx) error {
		if err := tx.LockMessage(ctx, m); err != nil {
			return err
		}
		link, err := tx.Link(ctx, m)
		if err != nil && !errors.Is(err, postgres.ErrNotFound) {
			return err
		}
		if link.File != nil {
			return nil // a repeat
		}
		f, err := tx.LockFile(ctx, id)
		if errors.Is(err, postgres.ErrNotFound) || err == nil && f.State == media.Deleted {
			return nil // it cannot come back; the app answers "gone" with a new upload
		}
		if err != nil {
			return err
		}
		link.File = &id
		if err := tx.SaveLink(ctx, m, link, now); err != nil {
			return err
		}
		return tx.LinksChanged(ctx, id, sentAt, now)
	})
}

// LinkRemoved notes that a message was deleted for everyone. The message may
// have had no file, or its LinkAdded comes later.
func (s *Service) LinkRemoved(ctx context.Context, m media.MessageID) error {
	now := s.Now()
	return s.DB.InTx(ctx, "remove_link", func(ctx context.Context, tx *postgres.Tx) error {
		if err := tx.LockMessage(ctx, m); err != nil {
			return err
		}
		link, err := tx.Link(ctx, m)
		if err != nil && !errors.Is(err, postgres.ErrNotFound) {
			return err
		}
		if link.Removed {
			return nil // a repeat
		}
		link.Removed = true
		if link.File == nil {
			return tx.SaveLink(ctx, m, link, now)
		}
		if _, err := tx.LockFile(ctx, *link.File); err != nil {
			return err
		}
		if err := tx.SaveLink(ctx, m, link, now); err != nil {
			return err
		}
		return tx.LinksChanged(ctx, *link.File, time.Time{}, now)
	})
}

// ForgetRemoved drops old notes about removed messages. Each deleted text
// message leaves one too. If the message's file still became known after this
// time, it would have expired anyway.
func (s *Service) ForgetRemoved(ctx context.Context) error {
	return s.DB.ForgetRemoved(ctx, s.Now().Add(-s.FileTTL-s.UnlinkedWait))
}

// AvatarChanged keeps the photo that a user shows, and lets the old one expire.
func (s *Service) AvatarChanged(ctx context.Context, owner media.UserID, now, before *media.FileID) error {
	return s.DB.ChangeAvatar(ctx, owner, now, before)
}

// OwnerDeleted gives up the files of a deleted account that no message uses.
func (s *Service) OwnerDeleted(ctx context.Context, owner media.UserID) error {
	return s.DB.ForgetOwner(ctx, owner, s.Now())
}

// Clean deletes files whose time is over. A file is first marked, so that
// nobody gets a new address, and marked files are tried until storage has
// deleted them.
func (s *Service) Clean(ctx context.Context) error {
	now, left := s.Now(), deleteAtOnce
	for _, rule := range []struct {
		reason postgres.DeleteReason
		after  time.Duration
	}{
		{postgres.DeleteUnlinked, s.UnlinkedWait},
		// Download refuses after FileTTL. The app asked it before a forward, so
		// one that was just allowed has this time to arrive.
		{postgres.DeleteExpired, s.FileTTL + s.UnlinkedWait},
		{postgres.DeleteUnfinished, unfinishedFor},
	} {
		count, err := s.DB.MarkDeleted(ctx, rule.reason, now.Add(-rule.after), left)
		if err != nil {
			return err
		}
		s.Metrics.FilesDeleted.WithLabelValues(string(rule.reason)).Add(float64(count))
		if left -= count; left == 0 {
			break
		}
	}
	files, err := s.DB.ToErase(ctx, deleteAtOnce)
	if err != nil {
		return err
	}
	var g errgroup.Group // without a common ctx: one failure does not stop the others
	g.SetLimit(erasers)
	for _, f := range files {
		g.Go(func() error { return s.erase(ctx, f) })
	}
	return g.Wait()
}

// erase ends the upload first. After that no complete can work any more, so the
// object cannot come back.
func (s *Service) erase(ctx context.Context, f media.File) error {
	key := objectKey(f.ID)
	if f.UploadID != "" {
		if err := s.Objects.Abort(ctx, key, f.UploadID); err != nil {
			return err
		}
	}
	if err := s.Objects.Delete(ctx, key); err != nil {
		return err
	}
	return s.DB.Erased(ctx, f.ID)
}
