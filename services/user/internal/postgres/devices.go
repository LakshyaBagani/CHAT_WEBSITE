package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

func isNotFound(err error) bool { return errors.Is(err, ErrNotFound) }

const deviceColumns = `id, user_id, kind, state, incoming, name, install_id, challenge_id, link_id, created_at, last_active_at`

func (t *Tx) device(ctx context.Context, where string, args ...any) (user.Device, error) {
	rows, err := t.tx.Query(ctx, `SELECT `+deviceColumns+` FROM devices WHERE `+where, args...)
	if err != nil {
		return user.Device{}, fmt.Errorf("read device: %w", err)
	}
	d, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[user.Device])
	if err != nil {
		return user.Device{}, fmt.Errorf("read device: %w", notFound(err))
	}
	return d, nil
}

// Device reads a device of a user, in any state.
func (t *Tx) Device(ctx context.Context, u user.ID, id user.DeviceID) (user.Device, error) {
	return t.device(ctx, `id = $1 AND user_id = $2`, id, u)
}

// DeviceByChallenge finds the device that a login made.
func (t *Tx) DeviceByChallenge(ctx context.Context, id user.ChallengeID) (user.Device, error) {
	return t.device(ctx, `challenge_id = $1`, id)
}

// DeviceByLink finds the device that a link session made.
func (t *Tx) DeviceByLink(ctx context.Context, id user.LinkID) (user.Device, error) {
	return t.device(ctx, `link_id = $1`, id)
}

const devicesQuery = `SELECT ` + deviceColumns + ` FROM devices
	WHERE user_id = $1 AND state <> 'removed' ORDER BY created_at, id`

// Devices lists the user's devices that are not removed, oldest first.
func (t *Tx) Devices(ctx context.Context, u user.ID) ([]user.Device, error) {
	rows, err := t.tx.Query(ctx, devicesQuery, u)
	if err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[user.Device])
	if err != nil {
		return nil, fmt.Errorf("list devices: %w", err)
	}
	return list, nil
}

// Devices lists the user's devices that are not removed, oldest first.
func (db *DB) Devices(ctx context.Context, u user.ID) (list []user.Device, err error) {
	err = db.call(ctx, "read_devices", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, devicesQuery, u)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, pgx.RowToStructByPos[user.Device])
		return err
	})
	return list, err
}

// ActiveDevice reads a device that may send requests now. ErrNotFound otherwise.
func (db *DB) ActiveDevice(ctx context.Context, u user.ID, id user.DeviceID) (d user.Device, err error) {
	err = db.call(ctx, "read_device", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `SELECT `+deviceColumns+` FROM devices
			WHERE id = $1 AND user_id = $2 AND state = 'active'`, id, u)
		if err != nil {
			return err
		}
		d, err = pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[user.Device])
		return notFound(err)
	})
	return d, err
}

// AddDevice stores a new device as pending. ErrNotFound if its link session has
// a device already, which then belongs to someone else.
func (t *Tx) AddDevice(ctx context.Context, d user.Device) error {
	tag, err := t.tx.Exec(ctx, `
		INSERT INTO devices (`+deviceColumns+`) VALUES ($1, $2, $3, 'pending', $4, $5, $6, $7, $8, $9, $9)
		ON CONFLICT (link_id) DO NOTHING`,
		d.ID, d.User, d.Kind, d.Incoming, d.Name, d.Install, d.Challenge, d.Link, d.CreatedAt)
	if err != nil {
		return fmt.Errorf("add device: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("add device: %w", ErrNotFound)
	}
	return nil
}

// ActivateDevice lets a pending device work.
func (t *Tx) ActivateDevice(ctx context.Context, d user.Device, now time.Time) error {
	_, err := t.tx.Exec(ctx, `
		UPDATE devices SET state = 'active', incoming = $2, last_active_at = $3 WHERE id = $1`, d.ID, d.Incoming, now)
	if err != nil {
		return fmt.Errorf("activate device: %w", err)
	}
	return t.addEvent(ctx, d.User, now, &userv1.UserEvent{Change: &userv1.UserEvent_DeviceLinked{
		DeviceLinked: &userv1.DeviceLinked{DeviceId: d.ID.String(), Kind: d.Kind.Proto()},
	}})
}

// SetArrived makes a new phone the user's only phone.
func (t *Tx) SetArrived(ctx context.Context, d user.DeviceID) error {
	if _, err := t.tx.Exec(ctx, `UPDATE devices SET incoming = false WHERE id = $1`, d); err != nil {
		return fmt.Errorf("set phone arrived: %w", err)
	}
	return nil
}

// RemoveDevice ends a device for good. Nothing happens if it is removed already.
func (t *Tx) RemoveDevice(ctx context.Context, u user.ID, d user.DeviceID, reason userv1.DeviceRemovedReason, now time.Time) error {
	ended, err := t.endDevice(ctx, u, d, user.DeviceRemoved, now)
	if err != nil || !ended {
		return err
	}
	return t.addEvent(ctx, u, now, &userv1.UserEvent{Change: &userv1.UserEvent_DeviceRemoved{
		DeviceRemoved: &userv1.DeviceRemoved{DeviceId: d.String(), Reason: reason},
	}})
}

// LogOutPhone ends a phone's login. Its messages are kept.
func (t *Tx) LogOutPhone(ctx context.Context, u user.ID, d user.DeviceID, now time.Time) error {
	ended, err := t.endDevice(ctx, u, d, user.DeviceLoggedOut, now)
	if err != nil || !ended {
		return err
	}
	return t.addEvent(ctx, u, now, &userv1.UserEvent{Change: &userv1.UserEvent_DeviceLoggedOut{
		DeviceLoggedOut: &userv1.DeviceLoggedOut{DeviceId: d.String()},
	}})
}

func (t *Tx) endDevice(ctx context.Context, u user.ID, d user.DeviceID, state user.DeviceState, now time.Time) (bool, error) {
	tag, err := t.tx.Exec(ctx, `
		UPDATE devices SET state = $3, removed_at = CASE WHEN $3 = 'removed' THEN $4::timestamptz END
		WHERE id = $1 AND user_id = $2 AND state <> 'removed' AND state <> $3`, d, u, string(state), now)
	if err != nil {
		return false, fmt.Errorf("end device: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if _, err := t.tx.Exec(ctx, `DELETE FROM sessions WHERE device_id = $1`, d); err != nil {
		return false, fmt.Errorf("end session: %w", err)
	}
	return true, nil
}

// Owned names a device and its user.
type Owned struct {
	User   user.ID
	Device user.DeviceID
}

func (db *DB) owned(ctx context.Context, operation, query string, args ...any) (list []Owned, err error) {
	err = db.call(ctx, operation, func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Owned])
		return err
	})
	return list, err
}

// neverUsed: Chat did not confirm the device, or the website never fetched its
// session.
const neverUsed = `d.created_at <= $1 AND (d.state = 'pending' OR
	d.state = 'active' AND d.kind = 'web' AND NOT EXISTS (SELECT FROM sessions s WHERE s.device_id = d.id))`

// NeverUsedDevices lists devices made until then that never came into use.
func (db *DB) NeverUsedDevices(ctx context.Context, until time.Time, limit int) ([]Owned, error) {
	return db.owned(ctx, "read_never_used", `SELECT d.user_id, d.id FROM devices d WHERE `+neverUsed+` LIMIT $2`, until, limit)
}

// NeverUsed checks one device again after its user is locked.
func (t *Tx) NeverUsed(ctx context.Context, d user.DeviceID, until time.Time) (yes bool, err error) {
	err = t.tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM devices d WHERE `+neverUsed+` AND d.id = $2)`, until, d).Scan(&yes)
	if err != nil {
		return false, fmt.Errorf("check device: %w", err)
	}
	return yes, nil
}

// unused: a website that was not used since $1, or whose phone was not used
// since $2. Removed phones count too: without them the user would have none.
const unused = `d.kind = 'web' AND d.state = 'active' AND (d.last_active_at <= $1 OR
	(SELECT max(p.last_active_at) FROM devices p WHERE p.user_id = d.user_id AND p.kind = 'phone') <= $2)`

// UnusedWebsites lists websites to log out.
func (db *DB) UnusedWebsites(ctx context.Context, webSince, phoneSince time.Time, limit int) ([]Owned, error) {
	return db.owned(ctx, "read_unused", `SELECT d.user_id, d.id FROM devices d WHERE `+unused+` LIMIT $3`, webSince, phoneSince, limit)
}

// UnusedWebsite checks one website again after its user is locked.
func (t *Tx) UnusedWebsite(ctx context.Context, d user.DeviceID, webSince, phoneSince time.Time) (yes bool, err error) {
	err = t.tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM devices d WHERE `+unused+` AND d.id = $3)`, webSince, phoneSince, d).Scan(&yes)
	if err != nil {
		return false, fmt.Errorf("check website: %w", err)
	}
	return yes, nil
}
