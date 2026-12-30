package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// oneMoment makes all reads of a transaction see the same data.
var oneMoment = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

const readGroups = `SELECT id, name, description, send_policy, edit_info_policy, add_members_policy, version, created_at,
	deleted_at IS NOT NULL FROM groups `

// keepFormer is how long former members are remembered: longer than any message.
const keepFormer = 31 * 24 * time.Hour

// snapshots reads the groups that a query beginning with readGroups finds, and
// their members.
func snapshots(ctx context.Context, tx pgx.Tx, query string, args ...any) ([]group.Snapshot, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read groups: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (s group.Snapshot, err error) {
		var name, description string
		err = row.Scan(&s.ID, &name, &description, &s.SendPolicy, &s.EditInfoPolicy, &s.AddMembersPolicy, &s.Version, &s.CreatedAt, &s.Deleted)
		s.Name, s.Description = logging.NewSecret(name), logging.NewSecret(description)
		return s, err
	})
	if err != nil {
		return nil, fmt.Errorf("read groups: %w", err)
	}
	ids := make([]group.ID, len(list))
	at := make(map[group.ID]*group.Snapshot, len(list))
	for i := range list {
		ids[i] = list[i].ID
		at[ids[i]] = &list[i]
	}
	rows, err = tx.Query(ctx, `
		SELECT group_id, user_id, role, joined_at, joined_version FROM members WHERE group_id = ANY($1) ORDER BY group_id, joined_at, user_id`, ids)
	if err != nil {
		return nil, fmt.Errorf("read members: %w", err)
	}
	var id group.ID
	var m group.Member
	if _, err := pgx.ForEachRow(rows, []any{&id, &m.User, &m.Role, &m.JoinedAt, &m.JoinedVersion}, func() error {
		at[id].Members = append(at[id].Members, m)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read members: %w", err)
	}
	return list, nil
}

func snapshot(ctx context.Context, tx pgx.Tx, condition string, args ...any) (group.Snapshot, error) {
	list, err := snapshots(ctx, tx, readGroups+condition, args...)
	if err != nil {
		return group.Snapshot{}, err
	}
	if len(list) == 0 {
		return group.Snapshot{}, group.ErrNotFound
	}
	return list[0], nil
}

// Snapshot reads a group and its members at one moment.
func (db *DB) Snapshot(ctx context.Context, id group.ID) (s group.Snapshot, err error) {
	err = db.inTx(ctx, "read_group", oneMoment, func(ctx context.Context, tx pgx.Tx) (err error) {
		s, err = snapshot(ctx, tx, `WHERE id = $1`, id)
		return err
	})
	return s, err
}

const sameRequest = `WHERE created_by = $1 AND request_id = $2`

// Created finds the group that an earlier request made.
func (db *DB) Created(ctx context.Context, creator group.UserID, request group.RequestID) (s group.Snapshot, err error) {
	err = db.inTx(ctx, "read_created", oneMoment, func(ctx context.Context, tx pgx.Tx) (err error) {
		s, err = snapshot(ctx, tx, sameRequest, creator, request)
		return err
	})
	return s, err
}

// Page reads groups in the order of their ids.
func (db *DB) Page(ctx context.Context, after group.ID, limit int) (list []group.Snapshot, err error) {
	err = db.inTx(ctx, "read_page", oneMoment, func(ctx context.Context, tx pgx.Tx) (err error) {
		list, err = snapshots(ctx, tx, readGroups+`WHERE id > $1 ORDER BY id LIMIT $2`, after, limit)
		return err
	})
	return list, err
}

// Create saves a new group, or returns the one that the same request made.
func (db *DB) Create(ctx context.Context, g group.NewGroup) (s group.Snapshot, err error) {
	created := false
	err = db.inTx(ctx, "create_group", pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
		first, event := g.Start()
		// Of two equal requests at once, the second waits here for the first.
		tag, err := tx.Exec(ctx, `
			INSERT INTO groups (id, name, description, send_policy, edit_info_policy, add_members_policy, version, member_count,
				created_by, request_id, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			ON CONFLICT (created_by, request_id) DO NOTHING`,
			first.ID, first.Name.Reveal(), first.Description.Reveal(), first.SendPolicy, first.EditInfoPolicy, first.AddMembersPolicy,
			first.Version, len(first.Members), g.Creator, g.Request, g.CreatedAt)
		if err != nil {
			return fmt.Errorf("create group: %w", err)
		}
		if created = tag.RowsAffected() == 1; !created {
			// Locked, because the group and its members are read in two steps.
			s, err = snapshot(ctx, tx, sameRequest+` FOR UPDATE`, g.Creator, g.Request)
			return err
		}
		if err := saveMembers(ctx, tx, first.ID, nil, first.Members, first.Version, g.CreatedAt); err != nil {
			return err
		}
		s = first
		return db.addEvents(ctx, tx, first.ID, first.Version, g.CreatedAt, []*group.Event{event})
	})
	if err == nil && created {
		db.onEvents()
	}
	return s, err
}

// Change locks a group, lets fn change it and saves the result with its events.
func (db *DB) Change(ctx context.Context, id group.ID, now time.Time, fn func(*group.Snapshot) ([]*group.Event, error)) (s group.Snapshot, err error) {
	changed := false
	err = db.inTx(ctx, "change_group", pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
		before, err := snapshot(ctx, tx, `WHERE id = $1 FOR UPDATE`, id)
		if err != nil {
			return err
		}
		after := before.Clone()
		events, err := fn(&after)
		if err != nil {
			return err
		}
		if changed = len(events) > 0; !changed {
			s = before
			return nil
		}
		after.Version++
		var deletedAt *time.Time
		if after.Deleted {
			deletedAt = &now
		}
		if _, err := tx.Exec(ctx, `
			UPDATE groups SET name = $2, description = $3, send_policy = $4, edit_info_policy = $5, add_members_policy = $6,
				version = $7, member_count = $8, deleted_at = $9
			WHERE id = $1`,
			id, after.Name.Reveal(), after.Description.Reveal(), after.SendPolicy, after.EditInfoPolicy, after.AddMembersPolicy,
			after.Version, len(after.Members), deletedAt); err != nil {
			return fmt.Errorf("save group: %w", err)
		}
		if err := saveMembers(ctx, tx, id, before.Members, after.Members, after.Version, now); err != nil {
			return err
		}
		s = after
		return db.addEvents(ctx, tx, id, after.Version, now, events)
	})
	if err != nil {
		return group.Snapshot{}, err
	}
	if changed {
		db.onEvents()
	}
	return s, nil
}

// saveMembers writes only the rows that differ. version is the new one of the group.
func saveMembers(ctx context.Context, tx pgx.Tx, id group.ID, before, after []group.Member, version int64, now time.Time) error {
	gone := make(map[group.UserID]group.Role, len(before))
	for _, m := range before {
		gone[m.User] = m.Role
	}
	var users []group.UserID
	var roles []string
	var joined []time.Time
	var versions []int64
	for _, m := range after {
		role, was := gone[m.User]
		delete(gone, m.User)
		if !was || role != m.Role {
			users, roles, joined = append(users, m.User), append(roles, string(m.Role)), append(joined, m.JoinedAt)
			versions = append(versions, m.JoinedVersion)
		}
	}
	if len(gone) > 0 {
		removed := make([]group.UserID, 0, len(gone))
		for u := range gone {
			removed = append(removed, u)
		}
		if _, err := tx.Exec(ctx, `
			WITH gone AS (DELETE FROM members WHERE group_id = $1 AND user_id = ANY($2) RETURNING *)
			INSERT INTO former_members (group_id, user_id, joined_version, joined_at, left_version, left_at)
			SELECT group_id, user_id, joined_version, joined_at, $3, $4 FROM gone`, id, removed, version, now); err != nil {
			return fmt.Errorf("remove members: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM former_members WHERE group_id = $1 AND left_at < $2`, id, now.Add(-keepFormer)); err != nil {
			return fmt.Errorf("forget former members: %w", err)
		}
	}
	if len(users) > 0 {
		if _, err := tx.Exec(ctx, `
			INSERT INTO members (group_id, user_id, role, joined_at, joined_version)
			SELECT $1::uuid, * FROM unnest($2::uuid[], $3::text[], $4::timestamptz[], $5::bigint[])
			ON CONFLICT (group_id, user_id) DO UPDATE SET role = EXCLUDED.role`, id, users, roles, joined, versions); err != nil {
			return fmt.Errorf("save members: %w", err)
		}
	}
	return nil
}

// Stays implements group.Store.
func (db *DB) Stays(ctx context.Context, id group.ID, u group.UserID) (stays []group.Stay, version int64, err error) {
	err = db.inTx(ctx, "read_stays", oneMoment, func(ctx context.Context, tx pgx.Tx) error {
		if err := notFound(tx.QueryRow(ctx, `SELECT version FROM groups WHERE id = $1`, id).Scan(&version)); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT joined_version, joined_at, left_version, left_at FROM former_members WHERE group_id = $1 AND user_id = $2
			UNION ALL
			SELECT joined_version, joined_at, 0, NULL FROM members WHERE group_id = $1 AND user_id = $2
			ORDER BY joined_at, joined_version`, id, u)
		if err != nil {
			return fmt.Errorf("read stays: %w", err)
		}
		stays, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (s group.Stay, err error) {
			var left *time.Time
			err = row.Scan(&s.JoinedVersion, &s.JoinedAt, &s.LeftVersion, &left)
			if left != nil {
				s.LeftAt = *left
			}
			return s, err
		})
		return err
	})
	return stays, version, err
}

// Version reads the version of a group.
func (db *DB) Version(ctx context.Context, id group.ID) (version int64, err error) {
	err = db.call(ctx, "read_version", func(ctx context.Context) error {
		return notFound(db.pool.QueryRow(ctx, `SELECT version FROM groups WHERE id = $1`, id).Scan(&version))
	})
	return version, err
}

// ListFor returns the groups of a user in the order of their ids.
func (db *DB) ListFor(ctx context.Context, u group.UserID, after group.ID, limit int) (list []group.Summary, err error) {
	err = db.call(ctx, "list_groups", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT g.id, g.name, g.version, g.member_count, m.role
			FROM members m JOIN groups g ON g.id = m.group_id
			WHERE m.user_id = $1 AND m.group_id > $2 ORDER BY m.group_id LIMIT $3`, u, after, limit)
		if err != nil {
			return err
		}
		list, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (s group.Summary, err error) {
			var name string
			err = row.Scan(&s.ID, &name, &s.Version, &s.MemberCount, &s.Role)
			s.Name = logging.NewSecret(name)
			return s, err
		})
		return err
	})
	return list, err
}

// Names returns the names of the groups that exist.
func (db *DB) Names(ctx context.Context, ids []group.ID) (names map[group.ID]logging.Content, err error) {
	err = db.call(ctx, "read_names", func(ctx context.Context) error {
		names = make(map[group.ID]logging.Content, len(ids))
		rows, err := db.pool.Query(ctx, `SELECT id, name FROM groups WHERE id = ANY($1) AND deleted_at IS NULL`, ids)
		if err != nil {
			return err
		}
		var id group.ID
		var name string
		_, err = pgx.ForEachRow(rows, []any{&id, &name}, func() error {
			names[id] = logging.NewSecret(name)
			return nil
		})
		return err
	})
	return names, err
}

// MarkSynced notes that Redis has this version. It never goes back.
func (db *DB) MarkSynced(ctx context.Context, id group.ID, version int64) error {
	return db.call(ctx, "acl_synced", func(ctx context.Context) error {
		_, err := db.pool.Exec(ctx, `
			UPDATE groups SET acl_synced_version = $2 WHERE id = $1 AND acl_synced_version < $2`, id, version)
		return err
	})
}

// MarkUnsynced makes the repair job write the group again.
func (db *DB) MarkUnsynced(ctx context.Context, id group.ID) error {
	return db.call(ctx, "acl_unsync", func(ctx context.Context) error {
		_, err := db.pool.Exec(ctx, `
			UPDATE groups SET acl_synced_version = 0 WHERE id = $1 AND acl_synced_version >= version`, id)
		return err
	})
}

// Unsynced returns the groups whose last change may be missing in Redis.
func (db *DB) Unsynced(ctx context.Context, after group.ID, limit int) (ids []group.ID, err error) {
	err = db.call(ctx, "acl_unsynced", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT id FROM groups WHERE acl_synced_version < version AND id > $1 ORDER BY id LIMIT $2`, after, limit)
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[group.ID])
		return err
	})
	return ids, err
}

// RaiseVersion sets a higher version if the group still has version from.
func (db *DB) RaiseVersion(ctx context.Context, id group.ID, from, to int64) (raised bool, err error) {
	err = db.call(ctx, "raise_version", func(ctx context.Context) error {
		tag, err := db.pool.Exec(ctx, `UPDATE groups SET version = $3 WHERE id = $1 AND version = $2`, id, from, to)
		raised = tag.RowsAffected() == 1
		return err
	})
	return raised, err
}

// MemberIDs returns everyone who is in a group, each once, in order.
func (db *DB) MemberIDs(ctx context.Context, after group.UserID, limit int) (ids []group.UserID, err error) {
	err = db.call(ctx, "read_member_ids", func(ctx context.Context) error {
		rows, err := db.pool.Query(ctx, `
			SELECT DISTINCT user_id FROM members WHERE user_id > $1 ORDER BY user_id LIMIT $2`, after, limit)
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[group.UserID])
		return err
	})
	return ids, err
}
