package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
)

const transferColumns = `id, user_id, from_device_id, to_device_id, to_kind, claim_hash, claim_expires_at, state, outcome, last_active_at`

// OpenTransfer stores a transfer, unless its new device already has one that is
// not closed. It returns the open one, locked.
func (t *Tx) OpenTransfer(ctx context.Context, tr media.Transfer) (stored media.Transfer, err error) {
	_, err = t.tx.Exec(ctx, `
		INSERT INTO transfers (`+transferColumns+`, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, $9, $9)
		ON CONFLICT (to_device_id) WHERE state <> 'closed' DO NOTHING`,
		tr.ID, tr.User, tr.From, tr.To, tr.ToKind, tr.ClaimHash, tr.ClaimExpiresAt, tr.State, tr.LastActiveAt)
	if err != nil {
		return stored, fmt.Errorf("open transfer: %w", err)
	}
	return oneTransfer(t.tx.Query(ctx, `
		SELECT `+transferColumns+` FROM transfers WHERE to_device_id = $1 AND state <> 'closed' FOR UPDATE`, tr.To))
}

// LockTransfer reads a transfer and makes other changes to it wait.
func (t *Tx) LockTransfer(ctx context.Context, id media.TransferID) (media.Transfer, error) {
	return oneTransfer(t.tx.Query(ctx, `SELECT `+transferColumns+` FROM transfers WHERE id = $1 FOR UPDATE`, id))
}

func oneTransfer(rows pgx.Rows, err error) (media.Transfer, error) {
	if err != nil {
		return media.Transfer{}, fmt.Errorf("read transfer: %w", err)
	}
	tr, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[media.Transfer])
	if err != nil {
		return tr, fmt.Errorf("read transfer: %w", notFound(err))
	}
	return tr, nil
}

// SaveTransfer writes what can change about a locked transfer that stays open.
func (t *Tx) SaveTransfer(ctx context.Context, tr media.Transfer) error {
	_, err := t.tx.Exec(ctx, `
		UPDATE transfers SET from_device_id = $2, claim_hash = $3, claim_expires_at = $4, state = $5, last_active_at = $6
		WHERE id = $1`, tr.ID, tr.From, tr.ClaimHash, tr.ClaimExpiresAt, tr.State, tr.LastActiveAt)
	if err != nil {
		return fmt.Errorf("save transfer: %w", err)
	}
	return nil
}

// CloseTransfer closes a locked transfer and writes the event.
func (t *Tx) CloseTransfer(ctx context.Context, tr media.Transfer, outcome media.Outcome, now time.Time) error {
	_, err := t.tx.Exec(ctx, `
		UPDATE transfers SET state = 'closed', outcome = $2, last_active_at = $3 WHERE id = $1`, tr.ID, outcome, now)
	if err != nil {
		return fmt.Errorf("close transfer: %w", err)
	}
	return t.addClosed(ctx, tr, outcome, now)
}

// Parts reads the parts of a transfer in order.
func (t *Tx) Parts(ctx context.Context, id media.TransferID) ([]media.TransferPart, error) {
	rows, err := t.tx.Query(ctx, `SELECT part, size_bytes, state FROM transfer_parts WHERE transfer_id = $1 ORDER BY part`, id)
	if err != nil {
		return nil, fmt.Errorf("read parts: %w", err)
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[media.TransferPart])
	if err != nil {
		return nil, fmt.Errorf("read parts: %w", err)
	}
	return list, nil
}

// Part reads one part. ErrNotFound if it was never started.
func (t *Tx) Part(ctx context.Context, id media.TransferID, number int) (p media.TransferPart, err error) {
	err = t.tx.QueryRow(ctx, `SELECT part, size_bytes, state FROM transfer_parts WHERE transfer_id = $1 AND part = $2`, id, number).
		Scan(&p.Number, &p.Size, &p.State)
	if err != nil {
		return p, fmt.Errorf("read part: %w", notFound(err))
	}
	return p, nil
}

// WaitingParts counts the parts that the new device has not saved.
func (t *Tx) WaitingParts(ctx context.Context, id media.TransferID) (count int, err error) {
	err = t.tx.QueryRow(ctx, `SELECT count(*) FROM transfer_parts WHERE transfer_id = $1 AND state <> 'saved'`, id).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count parts: %w", err)
	}
	return count, nil
}

// SavePart writes a part of a locked transfer.
func (t *Tx) SavePart(ctx context.Context, id media.TransferID, p media.TransferPart) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO transfer_parts (transfer_id, part, size_bytes, state) VALUES ($1, $2, $3, $4)
		ON CONFLICT (transfer_id, part) DO UPDATE SET size_bytes = excluded.size_bytes, state = excluded.state`,
		id, p.Number, p.Size, p.State)
	if err != nil {
		return fmt.Errorf("save part: %w", err)
	}
	return nil
}

// Quiet lists open transfers that nobody has asked about since the given time.
func (db *DB) Quiet(ctx context.Context, since time.Time, limit int) ([]media.TransferID, error) {
	return db.transferIDs(ctx, "quiet_transfers", `
		SELECT id FROM transfers WHERE state <> 'closed' AND last_active_at < $1 ORDER BY last_active_at LIMIT $2`, since, limit)
}

// OpenOfDevice lists the open transfers from or to a device of the user.
func (db *DB) OpenOfDevice(ctx context.Context, u media.UserID, d media.DeviceID) ([]media.TransferID, error) {
	return db.transferIDs(ctx, "transfers_of_device", `
		SELECT id FROM transfers WHERE user_id = $1 AND (from_device_id = $2 OR to_device_id = $2) AND state <> 'closed'`, u, d)
}

// OfUser lists all transfers of a user.
func (db *DB) OfUser(ctx context.Context, u media.UserID) ([]media.TransferID, error) {
	return db.transferIDs(ctx, "transfers_of_user", `SELECT id FROM transfers WHERE user_id = $1`, u)
}

// Leftovers lists closed transfers with parts whose object may still exist.
func (db *DB) Leftovers(ctx context.Context, limit int) ([]media.TransferID, error) {
	return db.transferIDs(ctx, "transfer_leftovers", `
		SELECT id FROM transfers t WHERE state = 'closed'
		  AND EXISTS (SELECT FROM transfer_parts WHERE transfer_id = t.id AND state <> 'saved') LIMIT $1`, limit)
}

func (db *DB) transferIDs(ctx context.Context, operation, sql string, args ...any) (list []media.TransferID, err error) {
	err = db.call(ctx, operation, func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, pgx.RowTo[media.TransferID])
		return err
	})
	return list, err
}

// PartsToErase lists the parts of a closed transfer whose object may still exist.
func (db *DB) PartsToErase(ctx context.Context, id media.TransferID) (list []int, err error) {
	err = db.call(ctx, "parts_to_erase", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT p.part FROM transfer_parts p JOIN transfers t ON t.id = p.transfer_id
			WHERE t.id = $1 AND t.state = 'closed' AND p.state <> 'saved' ORDER BY p.part`, id)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, pgx.RowTo[int])
		return err
	})
	return list, err
}

// ErasedPart forgets a part that was never saved, after its object is gone.
func (db *DB) ErasedPart(ctx context.Context, id media.TransferID, number int) error {
	_, err := db.changesOne(ctx, "erased_part", `
		DELETE FROM transfer_parts WHERE transfer_id = $1 AND part = $2 AND state <> 'saved'`, id, number)
	return err
}

// DeleteTransfer removes a closed transfer and its parts.
func (db *DB) DeleteTransfer(ctx context.Context, id media.TransferID) error {
	_, err := db.changesOne(ctx, "delete_transfer", `DELETE FROM transfers WHERE id = $1 AND state = 'closed'`, id)
	return err
}

// AllWaitingParts counts the parts that wait in all transfers.
func (db *DB) AllWaitingParts(ctx context.Context) (count int, err error) {
	err = db.call(ctx, "waiting_parts", func(ctx context.Context) error {
		return db.pool.QueryRow(ctx, `SELECT count(*) FROM transfer_parts WHERE state <> 'saved'`).Scan(&count)
	})
	return count, err
}
