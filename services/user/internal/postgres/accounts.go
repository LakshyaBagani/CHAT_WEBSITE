package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

// LockNumber makes other transactions about the same phone number wait.
func (t *Tx) LockNumber(ctx context.Context, n user.Number) error {
	return t.lockText(ctx, 2, n.Reveal())
}

// lockText waits for an advisory lock that ends with the transaction. Two texts
// with the same hash only wait for each other without need.
func (t *Tx) lockText(ctx context.Context, class int32, text string) error {
	if _, err := t.tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`, class, text); err != nil {
		return fmt.Errorf("advisory lock: %w", err)
	}
	return nil
}

// UserByNumber finds the account of a number. ErrNotFound if it has none.
func (t *Tx) UserByNumber(ctx context.Context, n user.Number) (user.ID, error) {
	var id user.ID
	err := t.tx.QueryRow(ctx, `SELECT user_id FROM phone_numbers WHERE phone = $1`, n.Reveal()).Scan(&id)
	if err != nil {
		return id, fmt.Errorf("user by number: %w", notFound(err))
	}
	return id, nil
}

// CreateUser makes an account for a number. The number must be locked and free.
func (t *Tx) CreateUser(ctx context.Context, id user.ID, n user.Number, now time.Time) error {
	if _, err := t.tx.Exec(ctx, `INSERT INTO users (id, state, created_at) VALUES ($1, 'active', $2)`, id, now); err != nil {
		return fmt.Errorf("create user: %w", err)
	}
	if _, err := t.tx.Exec(ctx, `INSERT INTO phone_numbers (phone, user_id) VALUES ($1, $2)`, n.Reveal(), id); err != nil {
		return fmt.Errorf("create user: %w", err)
	}
	return nil
}

const accountColumns = `id, state, display_name, about, avatar_file_id, acl_version, created_at`

// LockUser reads an active account and makes other changes to it wait.
// ErrNotFound if there is none or it is deleted.
func (t *Tx) LockUser(ctx context.Context, id user.ID) (user.Account, error) {
	rows, err := t.tx.Query(ctx, `SELECT `+accountColumns+`
		FROM users WHERE id = $1 AND state = 'active' FOR NO KEY UPDATE`, id)
	if err != nil {
		return user.Account{}, fmt.Errorf("lock user: %w", err)
	}
	a, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[user.Account])
	if err != nil {
		return user.Account{}, fmt.Errorf("lock user: %w", notFound(err))
	}
	return a, nil
}

// Account reads an active account and its number.
func (db *DB) Account(ctx context.Context, id user.ID) (a user.Account, n user.Number, err error) {
	err = db.call(ctx, "read_account", func(ctx context.Context) error {
		var phone string
		err := db.pool.QueryRow(ctx, `
			SELECT u.id, u.state, u.display_name, u.about, u.avatar_file_id, u.acl_version, u.created_at, p.phone
			FROM users u JOIN phone_numbers p ON p.user_id = u.id
			WHERE u.id = $1 AND u.state = 'active'`, id).
			Scan(&a.ID, &a.State, &a.DisplayName, &a.About, &a.Avatar, &a.AclVersion, &a.CreatedAt, &phone)
		if err != nil {
			return notFound(err)
		}
		n = user.StoredNumber(phone)
		return nil
	})
	return a, n, err
}

// SaveProfile stores a locked account's new profile and tells the others.
// before is the profile that it replaces.
func (t *Tx) SaveProfile(ctx context.Context, before, after user.Profile, now time.Time) error {
	_, err := t.tx.Exec(ctx, `UPDATE users SET display_name = $2, about = $3, avatar_file_id = $4 WHERE id = $1`,
		after.ID, after.DisplayName, after.About, after.Avatar)
	if err != nil {
		return fmt.Errorf("save profile: %w", err)
	}
	change := &userv1.ProfileChanged{DisplayName: after.DisplayName, About: after.About, AvatarFileId: text(after.Avatar)}
	// Media unpins the previous photo, so name it only if it was replaced.
	if old := text(before.Avatar); old != change.AvatarFileId {
		change.PreviousAvatarFileId = old
	}
	return t.addEvent(ctx, after.ID, now, &userv1.UserEvent{Change: &userv1.UserEvent_ProfileChanged{ProfileChanged: change}})
}

func text(f *user.FileID) string {
	if f == nil {
		return ""
	}
	return f.String()
}

// Profiles reads the profiles of active users. Others are left out.
func (db *DB) Profiles(ctx context.Context, ids []user.ID) (list []user.Profile, err error) {
	err = db.call(ctx, "read_profiles", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT id, display_name, about, avatar_file_id FROM users WHERE id = ANY($1) AND state = 'active'`, ids)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, pgx.RowToStructByPos[user.Profile])
		return err
	})
	return list, err
}

// States reads the state of each user that exists.
func (db *DB) States(ctx context.Context, ids []user.ID) (states map[user.ID]user.State, err error) {
	err = db.call(ctx, "read_states", func(ctx context.Context) error {
		states = make(map[user.ID]user.State, len(ids))
		rows, err := db.pool.Query(ctx, `SELECT id, state FROM users WHERE id = ANY($1)`, ids)
		if err != nil {
			return err
		}
		var id user.ID
		var state user.State
		_, err = pgx.ForEachRow(rows, []any{&id, &state}, func() error {
			states[id] = state
			return nil
		})
		return err
	})
	return states, err
}

// SetBlocked adds or removes a block of a locked user. changed is false if it
// was so already.
func (t *Tx) SetBlocked(ctx context.Context, u, other user.ID, blocked bool, now time.Time) (changed bool, err error) {
	var affected int64
	if blocked {
		tag, err := t.tx.Exec(ctx, `
			INSERT INTO blocks (user_id, blocked_id, created_at) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, u, other, now)
		if err != nil {
			return false, fmt.Errorf("block: %w", err)
		}
		affected = tag.RowsAffected()
	} else {
		tag, err := t.tx.Exec(ctx, `DELETE FROM blocks WHERE user_id = $1 AND blocked_id = $2`, u, other)
		if err != nil {
			return false, fmt.Errorf("unblock: %w", err)
		}
		affected = tag.RowsAffected()
	}
	if affected == 0 {
		return false, nil
	}
	if _, err := t.tx.Exec(ctx, `UPDATE users SET acl_version = acl_version + 1 WHERE id = $1`, u); err != nil {
		return false, fmt.Errorf("raise acl version: %w", err)
	}
	return true, t.addEvent(ctx, u, now, &userv1.UserEvent{Change: &userv1.UserEvent_BlocksChanged{BlocksChanged: &userv1.BlocksChanged{}}})
}

// aclQuery is one statement, so state, version and list belong together.
const aclQuery = `
	SELECT id, acl_version, state,
	       ARRAY(SELECT blocked_id FROM blocks WHERE user_id = users.id ORDER BY created_at, blocked_id)
	FROM users`

// Acl reads a user's state and block list, also of a deleted user.
func (db *DB) Acl(ctx context.Context, id user.ID) (acl user.Acl, err error) {
	err = db.call(ctx, "read_acl", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, aclQuery+` WHERE id = $1`, id)
		if err != nil {
			return err
		}
		acl, err = pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[user.Acl])
		return notFound(err)
	})
	return acl, err
}

// ActiveAcls reads the lists of active users with an id after the given one, in
// order of id.
func (db *DB) ActiveAcls(ctx context.Context, after user.ID, limit int) (list []user.Acl, err error) {
	err = db.call(ctx, "read_acls", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, aclQuery+` WHERE state = 'active' AND id > $1 ORDER BY id LIMIT $2`, after, limit)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, pgx.RowToStructByPos[user.Acl])
		return err
	})
	return list, err
}

// AclVersion reads the newest version of a user's list.
func (db *DB) AclVersion(ctx context.Context, id user.ID) (version int64, err error) {
	err = db.call(ctx, "read_acl_version", func(ctx context.Context) error {
		return notFound(db.pool.QueryRow(ctx, `SELECT acl_version FROM users WHERE id = $1`, id).Scan(&version))
	})
	return version, err
}

// AclSynced records that Redis has this version. It never goes back.
func (db *DB) AclSynced(ctx context.Context, id user.ID, version int64) error {
	return db.call(ctx, "acl_synced", func(ctx context.Context) error {
		_, err := db.pool.Exec(ctx, `
			UPDATE users SET acl_synced_version = $2 WHERE id = $1 AND acl_synced_version < $2`, id, version)
		return err
	})
}

// AclUnsynced makes the repair job write the list again.
func (db *DB) AclUnsynced(ctx context.Context, id user.ID) error {
	return db.call(ctx, "acl_unsynced", func(ctx context.Context) error {
		_, err := db.pool.Exec(ctx, `
			UPDATE users SET acl_synced_version = 0 WHERE id = $1 AND acl_synced_version >= acl_version`, id)
		return err
	})
}

// RaiseAclVersion gives the list a version above the one that Redis has, so
// that a wrong copy there can be replaced.
func (db *DB) RaiseAclVersion(ctx context.Context, id user.ID, above int64) error {
	return db.call(ctx, "raise_acl_version", func(ctx context.Context) error {
		_, err := db.pool.Exec(ctx, `
			UPDATE users SET acl_version = GREATEST(acl_version, $2) + 1 WHERE id = $1`, id, above)
		return err
	})
}

// UnsyncedUsers lists users with a change that Redis does not have, in order of
// id, after the given one.
func (db *DB) UnsyncedUsers(ctx context.Context, after user.ID, limit int) ([]user.ID, error) {
	return ids[user.ID](ctx, db, "read_unsynced", `
		SELECT id FROM users WHERE acl_synced_version < acl_version AND id > $1 ORDER BY id LIMIT $2`, after, limit)
}

// ids runs a query that returns one column of ids.
func ids[T user.AnyID](ctx context.Context, db *DB, operation, query string, args ...any) (list []T, err error) {
	err = db.call(ctx, operation, func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, pgx.RowTo[T])
		return err
	})
	return list, err
}

// DeleteUser empties a locked account and frees its number. The empty row stays.
func (t *Tx) DeleteUser(ctx context.Context, u user.ID, now time.Time) error {
	for _, query := range []string{
		`DELETE FROM phone_numbers WHERE user_id = $1`,
		`DELETE FROM devices WHERE user_id = $1`, // and their sessions
		`DELETE FROM blocks WHERE user_id = $1`,
		`DELETE FROM contact_checks WHERE user_id = $1`,
	} {
		if _, err := t.tx.Exec(ctx, query, u); err != nil {
			return fmt.Errorf("delete user: %w", err)
		}
	}
	_, err := t.tx.Exec(ctx, `
		UPDATE users SET state = 'deleted', display_name = '', about = '', avatar_file_id = NULL,
		                 acl_version = acl_version + 1, deleted_at = $2
		WHERE id = $1`, u, now)
	if err != nil {
		return fmt.Errorf("delete user: %w", err)
	}
	return t.addEvent(ctx, u, now, &userv1.UserEvent{Change: &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}})
}

// CountContactChecks adds n lookups to the user's day, unless that would exceed
// max. It returns the new sum; ok is false if nothing was added.
func (db *DB) CountContactChecks(ctx context.Context, u user.ID, day time.Time, n, max int) (sum int, ok bool, err error) {
	if n > max {
		return 0, false, nil // the first INSERT of a day has no WHERE
	}
	err = db.call(ctx, "count_contact_checks", func(ctx context.Context) error {
		return notFound(db.pool.QueryRow(ctx, `
			INSERT INTO contact_checks AS c (user_id, day, checked) VALUES ($1, $2, $3)
			ON CONFLICT (user_id, day) DO UPDATE SET checked = c.checked + $3 WHERE c.checked + $3 <= $4
			RETURNING checked`, u, day, n, max).Scan(&sum))
	})
	if isNotFound(err) {
		return 0, false, nil
	}
	return sum, err == nil, err
}

// Match is a phone number that has an account.
type Match struct {
	Number string // E.164
	User   user.ID
	Avatar *user.FileID
}

// MatchNumbers finds the accounts of phone numbers.
func (db *DB) MatchNumbers(ctx context.Context, numbers []user.Number) (list []Match, err error) {
	phones := make([]string, len(numbers))
	for i, n := range numbers {
		phones[i] = n.Reveal()
	}
	err = db.call(ctx, "match_numbers", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT p.phone, u.id, u.avatar_file_id
			FROM phone_numbers p JOIN users u ON u.id = p.user_id
			WHERE p.phone = ANY($1) AND u.state = 'active'`, phones)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Match])
		return err
	})
	return list, err
}
