package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

// Purpose says what a code sent by SMS allows.
type Purpose string

const (
	Login         Purpose = "login"
	DeleteAccount Purpose = "delete_account"
)

// Challenge is one code that was sent by SMS.
type Challenge struct {
	ID         user.ChallengeID
	Number     user.Number
	Install    user.InstallID
	Purpose    Purpose
	CodeHash   []byte // nil while only the SMS provider knows the code
	WrongTries int
	CreatedAt  time.Time
	ExpiresAt  time.Time
	UsedAt     *time.Time
}

// LockInstall makes other transactions about the same installed app wait.
func (t *Tx) LockInstall(ctx context.Context, id user.InstallID) error {
	return t.lockText(ctx, 1, id.String())
}

// InstallWait tells how often this install guessed wrong three times, and until
// when it must wait. Both are zero if it never did.
func (t *Tx) InstallWait(ctx context.Context, id user.InstallID) (rounds int, until time.Time, err error) {
	err = t.tx.QueryRow(ctx, `SELECT failed_rounds, wait_until FROM install_waits WHERE install_id = $1`, id).Scan(&rounds, &until)
	if err != nil && !isNotFound(notFound(err)) {
		return 0, time.Time{}, fmt.Errorf("read wait: %w", err)
	}
	return rounds, until, nil
}

// SetInstallWait stores the wait of a locked install.
func (t *Tx) SetInstallWait(ctx context.Context, id user.InstallID, rounds int, until time.Time) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO install_waits (install_id, failed_rounds, wait_until) VALUES ($1, $2, $3)
		ON CONFLICT (install_id) DO UPDATE SET failed_rounds = $2, wait_until = $3`, id, rounds, until)
	if err != nil {
		return fmt.Errorf("set wait: %w", err)
	}
	return nil
}

// ClearInstallWait forgets the wrong guesses.
func (t *Tx) ClearInstallWait(ctx context.Context, id user.InstallID) error {
	if _, err := t.tx.Exec(ctx, `DELETE FROM install_waits WHERE install_id = $1`, id); err != nil {
		return fmt.Errorf("clear wait: %w", err)
	}
	return nil
}

// CodesSince counts the codes sent to a number after a time, for any purpose.
func (t *Tx) CodesSince(ctx context.Context, n user.Number, after time.Time) (count int, oldest time.Time, err error) {
	var first *time.Time
	err = t.tx.QueryRow(ctx, `
		SELECT count(*), min(created_at) FROM otp_challenges WHERE phone = $1 AND created_at > $2`, n.Reveal(), after).
		Scan(&count, &first)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("count codes: %w", err)
	}
	if first != nil {
		oldest = *first
	}
	return count, oldest, nil
}

// ReplaceChallenge stores a new code and ends the unused ones of the same
// number and install.
func (t *Tx) ReplaceChallenge(ctx context.Context, c Challenge) error {
	_, err := t.tx.Exec(ctx, `
		UPDATE otp_challenges SET expires_at = $3::timestamptz - interval '1 second'
		WHERE phone = $1 AND install_id = $2 AND used_at IS NULL AND expires_at >= $3`,
		c.Number.Reveal(), c.Install, c.CreatedAt)
	if err != nil {
		return fmt.Errorf("end old codes: %w", err)
	}
	_, err = t.tx.Exec(ctx, `
		INSERT INTO otp_challenges (id, phone, install_id, purpose, code_hash, created_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		c.ID, c.Number.Reveal(), c.Install, string(c.Purpose), c.CodeHash, c.CreatedAt, c.ExpiresAt)
	if err != nil {
		return fmt.Errorf("store code: %w", err)
	}
	return nil
}

// LockChallenge reads the code that was sent to this install for this purpose.
func (t *Tx) LockChallenge(ctx context.Context, id user.ChallengeID, install user.InstallID, p Purpose) (Challenge, error) {
	c := Challenge{ID: id, Install: install, Purpose: p}
	var phone string
	err := t.tx.QueryRow(ctx, `
		SELECT phone, code_hash, wrong_tries, created_at, expires_at, used_at FROM otp_challenges
		WHERE id = $1 AND install_id = $2 AND purpose = $3 FOR UPDATE`, id, install, string(p)).
		Scan(&phone, &c.CodeHash, &c.WrongTries, &c.CreatedAt, &c.ExpiresAt, &c.UsedAt)
	if err != nil {
		return Challenge{}, fmt.Errorf("read code: %w", notFound(err))
	}
	c.Number = user.StoredNumber(phone)
	return c, nil
}

// SetCodeHash stores the hash of a code that the SMS provider called right.
func (t *Tx) SetCodeHash(ctx context.Context, id user.ChallengeID, hash []byte) error {
	if _, err := t.tx.Exec(ctx, `UPDATE otp_challenges SET code_hash = $2 WHERE id = $1 AND code_hash IS NULL`, id, hash); err != nil {
		return fmt.Errorf("store code hash: %w", err)
	}
	return nil
}

// CountWrongTry stores one more wrong guess.
func (t *Tx) CountWrongTry(ctx context.Context, id user.ChallengeID) error {
	if _, err := t.tx.Exec(ctx, `UPDATE otp_challenges SET wrong_tries = wrong_tries + 1 WHERE id = $1`, id); err != nil {
		return fmt.Errorf("count wrong try: %w", err)
	}
	return nil
}

// MarkUsed records when the right code came. The first time stays.
func (t *Tx) MarkUsed(ctx context.Context, id user.ChallengeID, now time.Time) error {
	if _, err := t.tx.Exec(ctx, `UPDATE otp_challenges SET used_at = $2 WHERE id = $1 AND used_at IS NULL`, id, now); err != nil {
		return fmt.Errorf("mark code used: %w", err)
	}
	return nil
}

// Session is the login of one device.
type Session struct {
	Device     user.DeviceID
	Salt       []byte
	Generation int64
	RotatedAt  time.Time
	ExpiresAt  *time.Time // nil for phones
}

const sessionQuery = `SELECT device_id, salt, generation, rotated_at, expires_at FROM sessions WHERE device_id = $1`

// Session reads and locks the login of a device.
func (t *Tx) Session(ctx context.Context, d user.DeviceID) (Session, error) {
	rows, err := t.tx.Query(ctx, sessionQuery+` FOR UPDATE`, d)
	if err != nil {
		return Session{}, fmt.Errorf("read session: %w", err)
	}
	s, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Session])
	if err != nil {
		return Session{}, fmt.Errorf("read session: %w", notFound(err))
	}
	return s, nil
}

// SaveSession creates a login or stores its new generation.
func (t *Tx) SaveSession(ctx context.Context, s Session) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO sessions (device_id, salt, generation, rotated_at, expires_at) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (device_id) DO UPDATE SET salt = $2, generation = $3, rotated_at = $4, expires_at = $5`,
		s.Device, s.Salt, s.Generation, s.RotatedAt, s.ExpiresAt)
	if err != nil {
		return fmt.Errorf("save session: %w", err)
	}
	return nil
}

// TouchDevice records that a device was used.
func (t *Tx) TouchDevice(ctx context.Context, d user.DeviceID, now time.Time) error {
	if _, err := t.tx.Exec(ctx, `UPDATE devices SET last_active_at = $2 WHERE id = $1`, d, now); err != nil {
		return fmt.Errorf("touch device: %w", err)
	}
	return nil
}

// DeviceOwner tells whose device this is and its state, without a lock.
func (t *Tx) DeviceOwner(ctx context.Context, d user.DeviceID) (user.Device, error) {
	return t.device(ctx, `id = $1`, d)
}

// Cleanup deletes codes, waits and contact counts that nobody needs any more.
func (db *DB) Cleanup(ctx context.Context, codesBefore, waitsBefore, day time.Time) error {
	const batch = 5000
	for _, job := range []struct {
		query  string
		before time.Time
	}{
		{`DELETE FROM otp_challenges WHERE id IN (SELECT id FROM otp_challenges WHERE created_at < $1 LIMIT $2)`, codesBefore},
		{`DELETE FROM install_waits WHERE install_id IN (SELECT install_id FROM install_waits WHERE wait_until < $1 LIMIT $2)`, waitsBefore},
		{`DELETE FROM contact_checks WHERE (user_id, day) IN (SELECT user_id, day FROM contact_checks WHERE day < $1 LIMIT $2)`, day},
	} {
		for deleted := int64(batch); deleted == batch; {
			err := db.call(ctx, "cleanup", func(ctx context.Context) error {
				tag, err := db.pool.Exec(ctx, job.query, job.before, batch)
				deleted = tag.RowsAffected()
				return err
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}
