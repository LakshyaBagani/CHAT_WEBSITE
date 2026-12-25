package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
)

const fileColumns = `id, owner_id, kind, size_bytes, part_size, state, coalesce(s3_upload_id, ''), last_sent_at, pinned`

// CreateFile stores a new file, unless its owner has used the key before. It
// returns the file of the key.
func (db *DB) CreateFile(ctx context.Context, f media.File, key media.RetryKey, now time.Time) (stored media.File, created bool, err error) {
	err = db.InTx(ctx, "create_file", func(ctx context.Context, tx *Tx) error {
		tag, err := tx.tx.Exec(ctx, `
			INSERT INTO files (id, owner_id, kind, size_bytes, part_size, state, request_id, last_sent_at, created_at)
			VALUES ($1, $2, $3, $4, $5, 'uploading', $6, $7, $7)
			ON CONFLICT (owner_id, request_id) DO NOTHING`,
			f.ID, f.Owner, f.Kind, f.Size, f.PartSize, key, now)
		if err != nil {
			return err
		}
		created = tag.RowsAffected() == 1
		stored, err = oneFile(tx.tx.Query(ctx, `SELECT `+fileColumns+` FROM files WHERE owner_id = $1 AND request_id = $2`, f.Owner, key))
		return err
	})
	return stored, created, err
}

// File reads a file. ErrNotFound if there never was one.
func (db *DB) File(ctx context.Context, id media.FileID) (f media.File, err error) {
	err = db.call(ctx, "read_file", func(ctx context.Context) error {
		f, err = oneFile(db.pool.Query(ctx, `SELECT `+fileColumns+` FROM files WHERE id = $1`, id))
		return err
	})
	return f, err
}

func oneFile(rows pgx.Rows, err error) (media.File, error) {
	if err != nil {
		return media.File{}, err
	}
	f, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[media.File])
	return f, notFound(err)
}

// SetUpload stores the id of an upload in place of the old one ("": none). ok is
// false if someone else was faster, or the file is no longer uploading.
func (db *DB) SetUpload(ctx context.Context, id media.FileID, old, uploadID string) (ok bool, err error) {
	return db.changesOne(ctx, "set_upload", `
		UPDATE files SET s3_upload_id = $3
		WHERE id = $1 AND state = 'uploading' AND coalesce(s3_upload_id, '') = $2`, id, old, uploadID)
}

// SetReady ends an upload. ok is false if the file was not uploading any more.
func (db *DB) SetReady(ctx context.Context, id media.FileID) (ok bool, err error) {
	return db.changesOne(ctx, "set_ready", `UPDATE files SET state = 'ready' WHERE id = $1 AND state = 'uploading'`, id)
}

func (db *DB) changesOne(ctx context.Context, operation, sql string, args ...any) (ok bool, err error) {
	err = db.call(ctx, operation, func(ctx context.Context) error {
		tag, err := db.pool.Exec(ctx, sql, args...)
		ok = tag.RowsAffected() == 1
		return err
	})
	return ok, err
}

// Link is one row of file_links.
type Link struct {
	File    *media.FileID // nil: removed before it was added
	Removed bool
}

// LockMessage makes other changes to the link of this message wait. Two
// messages with the same hash only wait for each other without need.
func (t *Tx) LockMessage(ctx context.Context, m media.MessageID) error {
	if _, err := t.tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1, hashtext($1))`, m.String()); err != nil {
		return fmt.Errorf("lock message: %w", err)
	}
	return nil
}

// Link reads the link of a message. ErrNotFound if it has none.
func (t *Tx) Link(ctx context.Context, m media.MessageID) (l Link, err error) {
	err = t.tx.QueryRow(ctx, `SELECT file_id, removed_at IS NOT NULL FROM file_links WHERE message_id = $1`, m).
		Scan(&l.File, &l.Removed)
	if err != nil {
		return l, fmt.Errorf("read link: %w", notFound(err))
	}
	return l, nil
}

// LockFile reads a file and makes other changes to it wait.
func (t *Tx) LockFile(ctx context.Context, id media.FileID) (media.File, error) {
	f, err := oneFile(t.tx.Query(ctx, `SELECT `+fileColumns+` FROM files WHERE id = $1 FOR UPDATE`, id))
	if err != nil {
		return f, fmt.Errorf("lock file: %w", err)
	}
	return f, nil
}

// SaveLink writes the link of a locked message.
func (t *Tx) SaveLink(ctx context.Context, m media.MessageID, l Link, now time.Time) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO file_links (message_id, file_id, removed_at, created_at)
		VALUES ($1, $2, CASE WHEN $3 THEN $4::timestamptz END, $4)
		ON CONFLICT (message_id) DO UPDATE
		SET file_id = excluded.file_id, removed_at = coalesce(file_links.removed_at, excluded.removed_at)`,
		m, l.File, l.Removed, now)
	if err != nil {
		return fmt.Errorf("save link: %w", err)
	}
	return nil
}

// LinksChanged brings a locked file up to date after a change to its links.
// sentAt is when a message with it was sent, or the zero time.
func (t *Tx) LinksChanged(ctx context.Context, id media.FileID, sentAt, now time.Time) error {
	_, err := t.tx.Exec(ctx, `
		UPDATE files SET last_sent_at = greatest(last_sent_at, $2), unlinked_at = CASE
			WHEN EXISTS (SELECT FROM file_links WHERE file_id = $1 AND removed_at IS NULL) THEN NULL
			ELSE $3::timestamptz END
		WHERE id = $1`, id, sentAt, now)
	if err != nil {
		return fmt.Errorf("update file: %w", err)
	}
	return nil
}

// ForgetRemoved drops notes about messages that were removed before the given
// time and whose file never became known: most of them had none.
func (db *DB) ForgetRemoved(ctx context.Context, before time.Time) error {
	return db.call(ctx, "forget_removed", func(ctx context.Context) error {
		_, err := db.pool.Exec(ctx, `DELETE FROM file_links WHERE message_id IN (
			SELECT message_id FROM file_links WHERE file_id IS NULL AND created_at < $1 LIMIT 5000)`, before)
		return err
	})
}

// ChangeAvatar pins the photo that a user shows now, and unpins the one before.
// Only the user's own profile photos can be pinned. Either can be nil.
func (db *DB) ChangeAvatar(ctx context.Context, owner media.UserID, now, before *media.FileID) error {
	return db.InTx(ctx, "change_avatar", func(ctx context.Context, tx *Tx) error {
		_, err := tx.tx.Exec(ctx, `
			UPDATE files SET pinned = true
			WHERE id = $1 AND owner_id = $2 AND kind = 'avatar' AND state = 'ready'`, now, owner)
		if err != nil {
			return err
		}
		_, err = tx.tx.Exec(ctx, `UPDATE files SET pinned = false WHERE id = $1 AND owner_id = $2 AND pinned`, before, owner)
		return err
	})
}

// ForgetOwner gives up the files of a deleted account that no message uses.
// Unfinished uploads go at once. Finished ones count as unlinked from now, so
// that a message that is still on its way keeps its file.
func (db *DB) ForgetOwner(ctx context.Context, owner media.UserID, now time.Time) error {
	return db.InTx(ctx, "forget_owner", func(ctx context.Context, tx *Tx) error {
		// The statements after this one see every link that was added before.
		_, err := tx.tx.Exec(ctx, `SELECT FROM files WHERE owner_id = $1 AND state <> 'deleted' ORDER BY id FOR UPDATE`, owner)
		if err != nil {
			return err
		}
		_, err = tx.tx.Exec(ctx, `
			UPDATE files f SET pinned = false, unlinked_at = CASE
				WHEN EXISTS (SELECT FROM file_links WHERE file_id = f.id AND removed_at IS NULL) THEN NULL
				ELSE coalesce(unlinked_at, $2) END
			WHERE owner_id = $1 AND state = 'ready'`, owner, now)
		if err != nil {
			return err
		}
		_, err = tx.tx.Exec(ctx, `
			UPDATE files f SET state = 'deleted', s3_upload_id = coalesce(s3_upload_id, '')
			WHERE owner_id = $1 AND state = 'uploading'
			  AND NOT EXISTS (SELECT FROM file_links WHERE file_id = f.id AND removed_at IS NULL)`, owner)
		if err != nil {
			return err
		}
		_, err = tx.tx.Exec(ctx, `DELETE FROM reupload_requests WHERE user_id = $1`, owner)
		return err
	})
}

// DeleteReason says why files are deleted. It is a label in the metrics.
type DeleteReason string

const (
	DeleteExpired    DeleteReason = "expired"    // not sent for a long time
	DeleteUnlinked   DeleteReason = "unlinked"   // no message uses it
	DeleteUnfinished DeleteReason = "unfinished" // the upload was given up
)

// The conditions name only columns of files, so that PostgreSQL checks them
// again on a row that was changed at the same moment.
var deleteWhere = map[DeleteReason]string{
	DeleteExpired:    `state = 'ready' AND NOT pinned AND last_sent_at < $1 ORDER BY last_sent_at`,
	DeleteUnlinked:   `state = 'ready' AND NOT pinned AND unlinked_at < $1 ORDER BY unlinked_at`,
	DeleteUnfinished: `state = 'uploading' AND created_at < $1 ORDER BY created_at`,
}

// MarkDeleted sets the oldest files to deleted, at most limit, if their time
// for this reason is before the given one. They keep an upload id, also an
// empty one, until Erased.
func (db *DB) MarkDeleted(ctx context.Context, reason DeleteReason, before time.Time, limit int) (count int, err error) {
	err = db.call(ctx, "mark_deleted", func(ctx context.Context) error {
		tag, err := db.pool.Exec(ctx, `
			UPDATE files SET state = 'deleted', s3_upload_id = coalesce(s3_upload_id, '')
			WHERE id IN (SELECT id FROM files WHERE `+deleteWhere[reason]+` LIMIT $2 FOR UPDATE SKIP LOCKED)`, before, limit)
		count = int(tag.RowsAffected())
		return err
	})
	return count, err
}

// ToErase lists deleted files whose object may still exist.
func (db *DB) ToErase(ctx context.Context, limit int) (list []media.File, err error) {
	err = db.call(ctx, "read_deleted", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT `+fileColumns+` FROM files WHERE state = 'deleted' AND s3_upload_id IS NOT NULL LIMIT $1`, limit)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, pgx.RowToStructByPos[media.File])
		return err
	})
	return list, err
}

// Erased notes that the object of a deleted file is gone, and drops its links.
func (db *DB) Erased(ctx context.Context, id media.FileID) error {
	return db.InTx(ctx, "erased", func(ctx context.Context, tx *Tx) error {
		if _, err := tx.tx.Exec(ctx, `UPDATE files SET s3_upload_id = NULL WHERE id = $1 AND state = 'deleted'`, id); err != nil {
			return err
		}
		_, err := tx.tx.Exec(ctx, `DELETE FROM file_links WHERE file_id = $1`, id)
		return err
	})
}
