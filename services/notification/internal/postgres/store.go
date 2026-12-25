package postgres

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// exec runs one statement.
func (db *DB) exec(ctx context.Context, operation, sql string, args ...any) error {
	return db.call(ctx, operation, func(ctx context.Context) error {
		_, err := db.pool.Exec(ctx, sql, args...)
		return err
	})
}

// Recipients returns the phones of a user, and whether chat is muted at now.
func (db *DB) Recipients(ctx context.Context, u notification.UserID, chat notification.Chat, now time.Time) (list []notification.Recipient, err error) {
	err = db.call(ctx, "recipients", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT device_id, platform, token, coalesce(voip_token, ''), hide_text,
			       EXISTS (SELECT FROM mutes WHERE user_id = $1 AND chat_kind = $2 AND chat_id = $3 AND muted_until > $4)
			FROM push_tokens WHERE user_id = $1 ORDER BY device_id`,
			u.UUID, string(chat.Kind), chat.ID.UUID, now)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (r notification.Recipient, err error) {
			var token, voip string
			err = row.Scan(&r.Device.UUID, &r.Platform, &token, &voip, &r.HideText, &r.Muted)
			r.Token, r.Voip = logging.NewSecret(token), logging.NewSecret(voip)
			return r, err
		})
		return err
	})
	return list, err
}

// inUserTx runs fn in a transaction that no other one for the same user can
// overlap. So a token request either sees that its device was removed, or is
// finished before the removal deletes what it saved. Each statement of fn must
// see what was saved before it, which "read committed" gives.
func (db *DB) inUserTx(ctx context.Context, operation string, u notification.UserID, fn func(context.Context, pgx.Tx) error) error {
	return db.inTx(ctx, operation, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`, lockUsers, u.String()); err != nil {
			return err
		}
		return fn(ctx, tx)
	})
}

// refuseRemoved fails with notification.ErrLoggedOut if one of the ids was
// removed. Call it in inUserTx.
func refuseRemoved(ctx context.Context, tx pgx.Tx, ids ...uuid.UUID) error {
	var gone bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM removed_logins WHERE id = ANY($1))`, ids).Scan(&gone); err != nil {
		return err
	}
	if gone {
		return notification.ErrLoggedOut
	}
	return nil
}

func remember(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time) error {
	_, err := tx.Exec(ctx, `INSERT INTO removed_logins AS r (id, removed_at) VALUES ($1, $2)
		ON CONFLICT (id) DO UPDATE SET removed_at = greatest(r.removed_at, excluded.removed_at)`, id, now)
	return err
}

// SetPhone saves the token of a phone. The same token on another device is
// removed there, because the phone was logged in again.
func (db *DB) SetPhone(ctx context.Context, u notification.UserID, p notification.Phone, now time.Time) error {
	return db.inUserTx(ctx, "set token", u, func(ctx context.Context, tx pgx.Tx) error {
		if err := refuseRemoved(ctx, tx, u.UUID, p.Device.UUID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM push_tokens WHERE platform = $1 AND token = $2 AND device_id <> $3`,
			string(p.Platform), p.Token.Reveal(), p.Device.UUID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO push_tokens (device_id, user_id, platform, token, voip_token, hide_text, updated_at)
			VALUES ($1, $2, $3, $4, nullif($5, ''), $6, $7)
			ON CONFLICT (device_id) DO UPDATE SET user_id = excluded.user_id, platform = excluded.platform, token = excluded.token,
				voip_token = excluded.voip_token, hide_text = excluded.hide_text, updated_at = excluded.updated_at`,
			p.Device.UUID, u.UUID, string(p.Platform), p.Token.Reveal(), p.Voip.Reveal(), p.HideText, now)
		return err
	})
}

// DeletePhone forgets the tokens of a device.
func (db *DB) DeletePhone(ctx context.Context, u notification.UserID, d notification.DeviceID) error {
	return db.exec(ctx, "delete token", `DELETE FROM push_tokens WHERE device_id = $1 AND user_id = $2`, d.UUID, u.UUID)
}

// DropToken forgets one token of a device, if it still has it. A bad token for
// calls does not stop the other pushes.
func (db *DB) DropToken(ctx context.Context, d notification.DeviceID, token logging.Token) error {
	return db.inTx(ctx, "drop token", pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM push_tokens WHERE device_id = $1 AND token = $2`, d.UUID, token.Reveal()); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE push_tokens SET voip_token = NULL WHERE device_id = $1 AND voip_token = $2`, d.UUID, token.Reveal())
		return err
	})
}

// RemoveDevice forgets the tokens of a device and refuses new ones.
func (db *DB) RemoveDevice(ctx context.Context, u notification.UserID, d notification.DeviceID, now time.Time) error {
	return db.inUserTx(ctx, "remove device", u, func(ctx context.Context, tx pgx.Tx) error {
		if err := remember(ctx, tx, d.UUID, now); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM push_tokens WHERE device_id = $1 AND user_id = $2`, d.UUID, u.UUID)
		return err
	})
}

// DeleteUser forgets the tokens and mutes of a user and refuses new ones.
func (db *DB) DeleteUser(ctx context.Context, u notification.UserID, now time.Time) error {
	return db.inUserTx(ctx, "delete user", u, func(ctx context.Context, tx pgx.Tx) error {
		if err := remember(ctx, tx, u.UUID, now); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM push_tokens WHERE user_id = $1`, u.UUID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM mutes WHERE user_id = $1`, u.UUID)
		return err
	})
}

// ForgetRemoved deletes up to limit removed devices and deleted users that were
// noted before a time.
func (db *DB) ForgetRemoved(ctx context.Context, before time.Time, limit int) (n int, err error) {
	err = db.call(ctx, "forget removed", func(ctx context.Context) error {
		tag, err := db.pool.Exec(ctx, `DELETE FROM removed_logins WHERE id IN (
			SELECT id FROM removed_logins WHERE removed_at < $1 ORDER BY removed_at LIMIT $2 FOR UPDATE SKIP LOCKED)`, before, limit)
		n = int(tag.RowsAffected())
		return err
	})
	return n, err
}

// Forever is 'infinity' in the table.
func toSQL(t time.Time) pgtype.Timestamptz {
	if t.Equal(notification.Forever) {
		return pgtype.Timestamptz{InfinityModifier: pgtype.Infinity, Valid: true}
	}
	return pgtype.Timestamptz{Time: t, Valid: true}
}

func scanMute(row pgx.CollectableRow) (m notification.Mute, err error) {
	var until pgtype.Timestamptz
	err = row.Scan(&m.User.UUID, &m.Chat.Kind, &m.Chat.ID.UUID, &until, &m.Version)
	m.Until = until.Time
	if until.InfinityModifier == pgtype.Infinity {
		m.Until = notification.Forever
	}
	return m, err
}

// Mutes returns the mutes that have not ended at now.
func (db *DB) Mutes(ctx context.Context, u notification.UserID, now time.Time) (list []notification.Mute, err error) {
	err = db.call(ctx, "mutes", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT user_id, chat_kind, chat_id, muted_until, version FROM mutes
			WHERE user_id = $1 AND muted_until > $2 ORDER BY chat_kind, chat_id`, u.UUID, now)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, scanMute)
		return err
	})
	return list, err
}

// SetMute saves until when a chat is muted.
func (db *DB) SetMute(ctx context.Context, u notification.UserID, chat notification.Chat, until time.Time) error {
	return db.inUserTx(ctx, "set mute", u, func(ctx context.Context, tx pgx.Tx) error {
		if err := refuseRemoved(ctx, tx, u.UUID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO mutes AS m (user_id, chat_kind, chat_id, muted_until, version) VALUES ($1, $2, $3, $4, 1)
			ON CONFLICT (user_id, chat_kind, chat_id) DO UPDATE SET muted_until = excluded.muted_until, version = m.version + 1`,
			u.UUID, string(chat.Kind), chat.ID.UUID, toSQL(until))
		return err
	})
}

// EndMute ends a mute at now. The row stays, so that the change can be sent.
func (db *DB) EndMute(ctx context.Context, u notification.UserID, chat notification.Chat, now time.Time) error {
	return db.exec(ctx, "end mute", `
		UPDATE mutes SET muted_until = $4, version = version + 1
		WHERE user_id = $1 AND chat_kind = $2 AND chat_id = $3 AND muted_until > $4`,
		u.UUID, string(chat.Kind), chat.ID.UUID, now)
}

// Unsynced returns the next mutes after the given one that Chat does not have in
// their newest version.
func (db *DB) Unsynced(ctx context.Context, after *notification.Mute, limit int) (list []notification.Mute, err error) {
	if after == nil {
		after = &notification.Mute{} // before every other
	}
	err = db.call(ctx, "unsynced mutes", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT user_id, chat_kind, chat_id, muted_until, version FROM mutes
			WHERE synced_version < version AND (user_id, chat_kind, chat_id) > ($1, $2, $3)
			ORDER BY user_id, chat_kind, chat_id LIMIT $4`,
			after.User.UUID, string(after.Chat.Kind), after.Chat.ID.UUID, limit)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, scanMute)
		return err
	})
	return list, err
}

// MarkSynced notes the versions that Chat has.
func (db *DB) MarkSynced(ctx context.Context, list []notification.Mute) error {
	if len(list) == 0 {
		return nil
	}
	var batch pgx.Batch
	for _, m := range list {
		batch.Queue(`
			UPDATE mutes SET synced_version = $4
			WHERE user_id = $1 AND chat_kind = $2 AND chat_id = $3 AND synced_version < $4`,
			m.User.UUID, string(m.Chat.Kind), m.Chat.ID.UUID, m.Version)
	}
	return db.call(ctx, "mark synced", func(ctx context.Context) error {
		return db.pool.SendBatch(ctx, &batch).Close()
	})
}
