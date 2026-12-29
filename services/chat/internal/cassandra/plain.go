package cassandra

import (
	"context"
	"fmt"
	"slices"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// LoadPlain implements actor.PlainStore.
func (s *Store) LoadPlain(ctx context.Context, u userlog.UserID) (userlog.PlainRows, error) {
	var rows userlog.PlainRows
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return s.read(ctx, "load_receipts", func(ctx context.Context) (err error) {
			rows.Receipts, rows.ReceiptsFrom, err = s.newestTicks(ctx, u)
			return err
		})
	})
	g.Go(func() error {
		return s.read(ctx, "load_finished", func(ctx context.Context) (err error) {
			rows.Finished, err = scanNumbers[userlog.Work](ctx, s, `SELECT work, up_to FROM finished_tasks WHERE user_id = ?`, u)
			return err
		})
	})
	g.Go(func() error {
		return s.read(ctx, "load_progress", func(ctx context.Context) (err error) {
			rows.Confirmed, err = scanNumbers[string](ctx, s, `SELECT device_id, up_to FROM receipt_progress WHERE user_id = ?`, u)
			return err
		})
	})
	err := g.Wait()
	return rows, err
}

func (s *Store) newestTicks(ctx context.Context, u userlog.UserID) (list []userlog.Message, from int64, err error) {
	iter := s.session.Query(`SELECT body, TTL(body) FROM user_receipts WHERE user_id = ? ORDER BY seq DESC LIMIT ?`,
		gocql.UUID(u), loadMessages).PageSize(loadMessages).IterContext(ctx)
	var body []byte
	var ttl int
	for iter.Scan(&body, &ttl) {
		e := &chatv1.LogEntry{}
		if proto.Unmarshal(body, e) != nil {
			_ = iter.Close()
			return nil, 0, errBadRow
		}
		list = append(list, userlog.Message{Entry: e, TTL: time.Duration(ttl) * time.Second})
		body = nil
	}
	if err := iter.Close(); err != nil {
		return nil, 0, err
	}
	if n := len(list); n == loadMessages {
		from = list[n-1].Entry.Seq - 1
	}
	slices.Reverse(list)
	return list, from, nil
}

func scanNumbers[K ~string](ctx context.Context, s *Store, query string, u userlog.UserID) (map[K]int64, error) {
	numbers := map[K]int64{}
	iter := s.session.Query(query, gocql.UUID(u)).IterContext(ctx)
	var key string
	var n int64
	for iter.Scan(&key, &n) {
		numbers[K(key)] = n
	}
	return numbers, iter.Close()
}

// Ticks implements actor.PlainStore.
func (s *Store) Ticks(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	return s.entries(ctx, "ticks", `SELECT body FROM user_receipts WHERE user_id = ? AND seq > ? AND seq <= ? LIMIT ?`,
		gocql.UUID(u), after, upTo, limit)
}

// WritePlain implements actor.PlainStore. All rows belong to one user, and the
// tables have the same key, so Cassandra makes one write of them. The timestamps
// are the numbers themselves; see the migration.
func (s *Store) WritePlain(ctx context.Context, u userlog.UserID, w userlog.PlainWrite) error {
	id := gocql.UUID(u)
	batch := s.session.Batch(gocql.UnloggedBatch).DefaultTimestamp(false)
	for _, e := range w.Receipts {
		body, err := proto.Marshal(e)
		if err != nil {
			return fmt.Errorf("cassandra: encode ticks: %w", err)
		}
		batch.Query(`INSERT INTO user_receipts (user_id, seq, body) VALUES (?, ?, ?) USING TTL ? AND TIMESTAMP ?`,
			id, e.Seq, body, int(userlog.TickTTL/time.Second), e.Seq)
	}
	for work, seq := range w.Finished {
		batch.Query(`INSERT INTO finished_tasks (user_id, work, up_to) VALUES (?, ?, ?) USING TIMESTAMP ?`, id, string(work), seq, seq)
	}
	for device, seq := range w.Confirmed {
		batch.Query(`INSERT INTO receipt_progress (user_id, device_id, up_to) VALUES (?, ?, ?) USING TTL ? AND TIMESTAMP ?`,
			id, device, seq, int(userlog.ProgressTTL/time.Second), seq)
	}
	if upTo := w.DeleteReceiptsTo; upTo > 0 {
		batch.Query(`DELETE FROM user_receipts USING TIMESTAMP ? WHERE user_id = ? AND seq <= ?`, upTo, id, upTo)
	}
	return s.repeatable(ctx, "write_plain", batch)
}

// DropPlain implements actor.PlainStore. The timestamp is the time, which is
// higher than any number, so it also hides what an old master writes later.
func (s *Store) DropPlain(ctx context.Context, u userlog.UserID) error {
	batch := s.session.Batch(gocql.UnloggedBatch).DefaultTimestamp(false)
	at := s.now().UnixMicro()
	for _, table := range []string{"user_receipts", "finished_tasks", "receipt_progress"} {
		batch.Query(`DELETE FROM `+table+` USING TIMESTAMP ? WHERE user_id = ?`, at, gocql.UUID(u))
	}
	return s.repeatable(ctx, "drop_plain", batch)
}

// repeatable writes a batch that can be written twice without harm.
func (s *Store) repeatable(ctx context.Context, operation string, batch *gocql.Batch) error {
	return s.read(ctx, operation, batch.ExecContext)
}
