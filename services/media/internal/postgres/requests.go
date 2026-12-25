package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
)

// Reupload is one row of reupload_requests.
type Reupload struct {
	ID      media.RequestID
	User    media.UserID
	To      media.DeviceID
	File    media.FileID
	Message media.MessageID
	Answer  *media.FileID // nil: none yet; the zero id: the phone no longer has the file
}

const requestColumns = `id, user_id, to_device_id, file_id, message_id, new_file_id`

// AskAgain stores a request, or returns the same one that still waits.
func (db *DB) AskAgain(ctx context.Context, r Reupload, now time.Time) (stored Reupload, err error) {
	err = db.InTx(ctx, "ask_again", func(ctx context.Context, tx *Tx) error {
		stored, err = oneRequest(tx.tx.Query(ctx, `
			SELECT `+requestColumns+` FROM reupload_requests
			WHERE user_id = $1 AND to_device_id = $2 AND file_id = $3 AND message_id = $4 AND new_file_id IS NULL
			ORDER BY created_at LIMIT 1`, r.User, r.To, r.File, r.Message))
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		stored = r
		_, err = tx.tx.Exec(ctx, `
			INSERT INTO reupload_requests (`+requestColumns+`, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			r.ID, r.User, r.To, r.File, r.Message, r.Answer, now)
		return err
	})
	return stored, err
}

// Request reads a request of a user. ErrNotFound if there is none.
func (db *DB) Request(ctx context.Context, u media.UserID, id media.RequestID) (r Reupload, err error) {
	err = db.call(ctx, "read_request", func(ctx context.Context) error {
		r, err = oneRequest(db.pool.Query(ctx, `SELECT `+requestColumns+` FROM reupload_requests WHERE id = $1 AND user_id = $2`, id, u))
		return err
	})
	return r, err
}

func oneRequest(rows pgx.Rows, err error) (Reupload, error) {
	if err != nil {
		return Reupload{}, err
	}
	r, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Reupload])
	return r, notFound(err)
}

// AnswerRequest stores the phone's answer. The first answer stays. file is nil
// if the phone no longer has it.
func (db *DB) AnswerRequest(ctx context.Context, id media.RequestID, file *media.FileID) error {
	answer := uuid.Nil
	if file != nil {
		answer = file.UUID
	}
	_, err := db.changesOne(ctx, "answer_request", `
		UPDATE reupload_requests SET new_file_id = $2 WHERE id = $1 AND new_file_id IS NULL`, id, answer)
	return err
}

// DeleteRequests forgets old requests.
func (db *DB) DeleteRequests(ctx context.Context, before time.Time) error {
	return db.call(ctx, "delete_requests", func(ctx context.Context) error {
		_, err := db.pool.Exec(ctx, `DELETE FROM reupload_requests WHERE created_at < $1`, before)
		return err
	})
}
