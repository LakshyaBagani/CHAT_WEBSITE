package transfer

import (
	"context"
	"errors"
	"time"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/postgres"
)

const (
	quietFor    = 7 * 24 * time.Hour // then a transfer expires
	closeAtOnce = 500
)

// closed does what follows after a transfer was closed: count it, tell the
// given devices, and delete the parts that nobody will save.
func (s *Service) closed(ctx context.Context, tr media.Transfer, outcome media.Outcome, tell ...*media.DeviceID) {
	s.Metrics.Transfers.WithLabelValues(string(outcome)).Inc()
	state := connectionv1.TransferState_TRANSFER_STATE_CANCELLED
	if outcome == media.Finished {
		state = connectionv1.TransferState_TRANSFER_STATE_FINISHED
	}
	for _, d := range tell {
		s.notify(ctx, tr, d, state, 0)
	}
	if err := s.erase(ctx, tr.ID); err != nil {
		s.Log.WarnContext(ctx, "parts of a closed transfer are deleted later", "err", err) // by Clean
	}
}

// closeIf closes a transfer that is still open and for which when is true. It
// tells every device except gone.
func (s *Service) closeIf(ctx context.Context, id media.TransferID, outcome media.Outcome, gone media.DeviceID, when func(media.Transfer) bool) error {
	var tr media.Transfer
	done := false
	err := s.DB.InTx(ctx, "close_transfer", func(ctx context.Context, tx *postgres.Tx) (err error) {
		done = false
		if tr, err = tx.LockTransfer(ctx, id); err != nil {
			return err
		}
		if tr.State == media.Closed || !when(tr) {
			return nil
		}
		done = true
		return tx.CloseTransfer(ctx, tr, outcome, s.Now())
	})
	if errors.Is(err, postgres.ErrNotFound) {
		return nil // its user was deleted
	}
	if err != nil || !done {
		return err
	}
	var tell []*media.DeviceID
	for _, d := range []*media.DeviceID{tr.From, &tr.To} {
		if d != nil && *d != gone {
			tell = append(tell, d)
		}
	}
	s.closed(ctx, tr, outcome, tell...)
	return nil
}

func always(media.Transfer) bool { return true }

// DeviceRemoved closes the transfers from or to a device that was removed.
func (s *Service) DeviceRemoved(ctx context.Context, u media.UserID, d media.DeviceID) error {
	list, err := s.DB.OpenOfDevice(ctx, u, d)
	if err != nil {
		return err
	}
	for _, id := range list {
		if err := s.closeIf(ctx, id, media.Skipped, d, always); err != nil {
			return err
		}
	}
	return nil
}

// UserDeleted deletes everything about the transfers of a deleted account.
func (s *Service) UserDeleted(ctx context.Context, u media.UserID) error {
	list, err := s.DB.OfUser(ctx, u)
	if err != nil {
		return err
	}
	for _, id := range list {
		if err := s.closeIf(ctx, id, media.Skipped, media.DeviceID{}, always); err != nil {
			return err
		}
		if err := s.erase(ctx, id); err != nil {
			return err // the row stays until its objects are gone
		}
		if err := s.DB.DeleteTransfer(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// Clean closes transfers that nobody has used for 7 days, and deletes objects
// that were left when a transfer was closed.
func (s *Service) Clean(ctx context.Context) error {
	since := s.Now().Add(-quietFor)
	quiet, err := s.DB.Quiet(ctx, since, closeAtOnce)
	if err != nil {
		return err
	}
	for _, id := range quiet {
		err := s.closeIf(ctx, id, media.Expired, media.DeviceID{}, func(tr media.Transfer) bool { return tr.LastActiveAt.Before(since) })
		if err != nil {
			return err
		}
	}
	left, err := s.DB.Leftovers(ctx, closeAtOnce)
	if err != nil {
		return err
	}
	for _, id := range left {
		if err := s.erase(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// erase deletes the objects of a closed transfer.
func (s *Service) erase(ctx context.Context, id media.TransferID) error {
	parts, err := s.DB.PartsToErase(ctx, id)
	if err != nil {
		return err
	}
	for _, part := range parts {
		if err := s.Objects.Delete(ctx, objectKey(id, part)); err != nil {
			return err
		}
		if err := s.DB.ErasedPart(ctx, id, part); err != nil {
			return err
		}
	}
	return nil
}

// Observe updates the metric of waiting parts.
func (s *Service) Observe(ctx context.Context) error {
	count, err := s.DB.AllWaitingParts(ctx)
	if err == nil {
		s.Metrics.PartsWaiting.Set(float64(count))
	}
	return err
}
