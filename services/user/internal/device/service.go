// Package device links websites to a phone, lists devices and removes them.
package device

import (
	"context"
	"errors"
	"time"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/login"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

// Deps are what the package needs.
type Deps struct {
	DB       *postgres.DB
	Links    Links
	Chat     login.ChatDevices
	Sessions *login.Sessions
	Now      func() time.Time
}

// Service manages the devices of a user.
type Service struct{ Deps }

// NewService makes it.
func NewService(d Deps) *Service { return &Service{d} }

// List returns the devices that are logged in, oldest first.
func (s *Service) List(ctx context.Context, u user.ID) ([]user.Device, error) {
	all, err := s.DB.Devices(ctx, u)
	if err != nil {
		return nil, err
	}
	active := make([]user.Device, 0, len(all))
	for _, d := range all {
		if d.State == user.DeviceActive {
			active = append(active, d)
		}
	}
	return active, nil
}

// Remove logs a device out for good. A phone can remove any device of its user,
// a website only itself. Removing it twice is fine.
func (s *Service) Remove(ctx context.Context, c user.Caller, id user.DeviceID) error {
	reason := userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_REMOVED_BY_PHONE
	if c.Kind != user.Phone {
		if id != c.Device {
			return user.Refuse(user.Forbidden, "Only the phone can remove other devices.")
		}
		reason = userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_LOGOUT
	}
	now := s.Now()
	return s.DB.InTx(ctx, "remove_device", func(ctx context.Context, tx *postgres.Tx) error {
		if _, err := tx.LockUser(ctx, c.User); err != nil {
			return orRefuse(err, user.NotFound, "There is no such device.")
		}
		if _, err := tx.Device(ctx, c.User, id); err != nil {
			return orRefuse(err, user.NotFound, "There is no such device.")
		}
		return tx.RemoveDevice(ctx, c.User, id, reason, now)
	})
}

func orRefuse(err error, code user.Code, message string) error {
	if errors.Is(err, postgres.ErrNotFound) {
		return user.Refuse(code, message)
	}
	return err
}

const (
	neverUsedAfter   = 10 * time.Minute
	phoneUnusedAfter = 14 * 24 * time.Hour
	batch            = 500
)

// RemoveNeverUsed removes devices that Chat never confirmed and websites that
// never fetched their session.
func (s *Service) RemoveNeverUsed(ctx context.Context) error {
	now := s.Now()
	until := now.Add(-neverUsedAfter)
	return s.sweep(ctx, now, userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_NEVER_ACTIVATED,
		func() ([]postgres.Owned, error) { return s.DB.NeverUsedDevices(ctx, until, batch) },
		func(ctx context.Context, tx *postgres.Tx, d user.DeviceID) (bool, error) {
			return tx.NeverUsed(ctx, d, until)
		})
}

// RemoveUnused removes websites not used for 7 days, and all websites of a phone
// that was not used for 14.
func (s *Service) RemoveUnused(ctx context.Context) error {
	now := s.Now()
	web, phone := now.Add(-login.WebLife), now.Add(-phoneUnusedAfter)
	return s.sweep(ctx, now, userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_UNUSED,
		func() ([]postgres.Owned, error) { return s.DB.UnusedWebsites(ctx, web, phone, batch) },
		func(ctx context.Context, tx *postgres.Tx, d user.DeviceID) (bool, error) {
			return tx.UnusedWebsite(ctx, d, web, phone)
		})
}

// sweep removes everything that find returns. Each device is checked again once
// its user is locked, because it can have been used in the meantime.
func (s *Service) sweep(ctx context.Context, now time.Time, reason userv1.DeviceRemovedReason,
	find func() ([]postgres.Owned, error),
	still func(context.Context, *postgres.Tx, user.DeviceID) (bool, error),
) error {
	for {
		found, err := find()
		if err != nil {
			return err
		}
		for _, o := range found {
			err := s.DB.InTx(ctx, "sweep_device", func(ctx context.Context, tx *postgres.Tx) error {
				if _, err := tx.LockUser(ctx, o.User); err != nil {
					if errors.Is(err, postgres.ErrNotFound) {
						return nil // deleted, and its devices too
					}
					return err
				}
				if yes, err := still(ctx, tx, o.Device); err != nil || !yes {
					return err
				}
				return tx.RemoveDevice(ctx, o.User, o.Device, reason, now)
			})
			if err != nil {
				return err
			}
		}
		if len(found) < batch {
			return nil
		}
	}
}
