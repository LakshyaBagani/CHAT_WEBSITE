package cassandra

import (
	"context"
	"errors"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

func slotOf(u userlog.UserID) int { return int(shardroute.SlotOf(uuid.UUID(u))) }

// PutHint implements actor.HintStore.
func (s *Store) PutHint(ctx context.Context, u userlog.UserID, epoch int64) error {
	return s.read(ctx, "put_hint", func(ctx context.Context) error { // repeating it is harmless
		return s.session.Query(`INSERT INTO task_hints (slot, user_id, epoch) VALUES (?, ?, ?)`, slotOf(u), gocql.UUID(u), epoch).ExecContext(ctx)
	})
}

// DeleteHints implements actor.HintStore.
func (s *Store) DeleteHints(ctx context.Context, u userlog.UserID, epoch int64) error {
	return s.once(ctx, "delete_hints", readTry, func(ctx context.Context) error {
		return s.session.Query(`DELETE FROM task_hints WHERE slot = ? AND user_id = ? AND epoch <= ?`, slotOf(u), gocql.UUID(u), epoch).ExecContext(ctx)
	})
}

// HasHint implements actor.HintReader.
func (s *Store) HasHint(ctx context.Context, u userlog.UserID) (found bool, err error) {
	err = s.read(ctx, "has_hint", func(ctx context.Context) error {
		var epoch int64
		err := s.session.Query(`SELECT epoch FROM task_hints WHERE slot = ? AND user_id = ? LIMIT 1`, slotOf(u), gocql.UUID(u)).ScanContext(ctx, &epoch)
		if found = err == nil; errors.Is(err, gocql.ErrNotFound) {
			return nil
		}
		return err
	})
	return found, err
}

// Hinted calls f for each user of a slot that may have unfinished tasks.
func (s *Store) Hinted(ctx context.Context, slot shardroute.Slot, f func(userlog.UserID)) error {
	var users []userlog.UserID
	err := s.read(ctx, "hints", func(ctx context.Context) error {
		users = nil
		iter := s.session.Query(`SELECT user_id FROM task_hints WHERE slot = ?`, int(slot)).IterContext(ctx)
		var id gocql.UUID
		for iter.Scan(&id) {
			u := userlog.UserID(id)
			if n := len(users); n == 0 || users[n-1] != u { // one row for each epoch
				users = append(users, u)
			}
		}
		return iter.Close()
	})
	for _, u := range users {
		f(u)
	}
	return err
}
