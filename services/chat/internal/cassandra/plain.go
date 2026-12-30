package cassandra

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	entryPage = 200 // rows of user_entries that one query of a load reads
	aboveIDs  = 500 // the same above the number of ids, which is about 100 behind
	idPage    = 100 // ids that one query looks for
)

// LoadPlain implements actor.PlainStore.
func (s *Store) LoadPlain(ctx context.Context, u userlog.UserID) (userlog.PlainRows, error) {
	return s.loadPlain(ctx, u, s.newestEntries)
}

// entriesAbove reads the newest entries of a log, and at least all that a load needs
// when the ids up to finishedIDs are saved. from is as in PlainRows.
type entriesAbove func(ctx context.Context, u userlog.UserID, finishedIDs int64) (list []userlog.Message, from int64, err error)

func (s *Store) loadPlain(ctx context.Context, u userlog.UserID, entries entriesAbove) (userlog.PlainRows, error) {
	rows := userlog.PlainRows{Tasks: map[string]*chatv1.TaskRow{}}
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return s.read(ctx, "load_plain_tasks", func(ctx context.Context) error {
			clear(rows.Tasks)
			return scanBodies(s.session.Query(`SELECT task_key, body FROM plain_tasks WHERE user_id = ?`, gocql.UUID(u)).IterContext(ctx),
				func() *chatv1.TaskRow { return &chatv1.TaskRow{} }, rows.Tasks)
		})
	})
	g.Go(func() error {
		return s.read(ctx, "load_progress", func(ctx context.Context) (err error) {
			rows.Confirmed, err = scanNumbers[string](ctx, s, `SELECT device_id, up_to FROM receipt_progress WHERE user_id = ?`, u)
			return err
		})
	})
	if s.GroupProgress {
		g.Go(func() error {
			return s.read(ctx, "load_group_progress", func(ctx context.Context) (err error) {
				rows.Groups, err = scanNumbers[string](ctx, s, `SELECT key, up_to FROM group_progress WHERE user_id = ?`, u)
				return err
			})
		})
	}
	g.Go(func() error {
		// The numbers first: an old master can still say that nothing of a failed
		// write is left up to a seq, and delete it in the same write. Entries that were
		// read before that would still have it.
		err := s.read(ctx, "load_finished", func(ctx context.Context) (err error) {
			rows.Finished, err = scanNumbers[userlog.Work](ctx, s, `SELECT work, up_to FROM finished_tasks WHERE user_id = ?`, u)
			return err
		})
		if err != nil {
			return err
		}
		rows.Entries, rows.EntriesFrom, err = entries(ctx, u, rows.Finished[userlog.WorkIDs])
		return err
	})
	return rows, g.Wait()
}

// newestEntries reads from the highest seq down until there are enough rows and
// the next one is not needed. from is the seq of that one, or 0.
//
// The rows above finishedIDs come first, in one query. Only one replica may have a
// write without an answer: a second query, answered by others, could miss a row of
// it that the first one names.
func (s *Store) newestEntries(ctx context.Context, u userlog.UserID, finishedIDs int64) (list []userlog.Message, from int64, err error) {
	size, before := 0, int64(math.MaxInt64)
	after, limit := finishedIDs, aboveIDs
	for from == 0 {
		page, sizes, err := s.entriesDown(ctx, u, after, before, limit)
		if err != nil {
			return nil, 0, err
		}
		if len(list) == 0 && len(page) == limit && userlog.MustLoad(page[limit-1].Entry, finishedIDs) {
			limit *= 4 // there are more of them, which happens after many failed writes
			continue
		}
		for i, m := range page {
			if (len(list) >= loadMessages || size >= loadBytes) && !userlog.MustLoad(m.Entry, finishedIDs) {
				from = m.Entry.Seq
				break
			}
			list, size, before = append(list, m), size+sizes[i], m.Entry.Seq
		}
		if len(page) == limit {
			continue
		}
		if after == 0 {
			break
		}
		before = after + 1
		after, limit = 0, entryPage
	}
	slices.Reverse(list)
	return list, from, nil
}

// entriesDown reads one page between two seqs, the highest one first, and the size
// of each row.
func (s *Store) entriesDown(ctx context.Context, u userlog.UserID, after, before int64, limit int) (page []userlog.Message, sizes []int, err error) {
	err = s.read(ctx, "load_entries", func(ctx context.Context) error {
		page, sizes = nil, nil
		iter := s.session.Query(`SELECT body, TTL(body) FROM user_entries WHERE user_id = ? AND seq > ? AND seq < ? ORDER BY seq DESC LIMIT ?`,
			gocql.UUID(u), after, before, limit).PageSize(limit).IterContext(ctx)
		var body []byte
		var ttl int
		for iter.Scan(&body, &ttl) {
			e := &chatv1.LogEntry{}
			if proto.Unmarshal(body, e) != nil {
				_ = iter.Close()
				return errBadRow
			}
			page = append(page, userlog.Message{Entry: e, TTL: time.Duration(ttl) * time.Second})
			sizes = append(sizes, len(body))
			body = nil
		}
		return iter.Close()
	})
	return page, sizes, err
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

// scanBodies reads rows of a key and a body.
func scanBodies[M proto.Message](iter *gocql.Iter, empty func() M, into map[string]M) error {
	var key string
	var data []byte
	for iter.Scan(&key, &data) {
		body := empty()
		if proto.Unmarshal(data, body) != nil {
			_ = iter.Close()
			return errBadRow
		}
		into[key] = body
		data = nil
	}
	return iter.Close()
}

// Entries implements actor.PlainStore.
func (s *Store) Entries(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	return s.entries(ctx, "plain_entries", `SELECT body FROM user_entries WHERE user_id = ? AND seq > ? AND seq <= ? LIMIT ?`,
		gocql.UUID(u), after, upTo, limit)
}

// IDs implements actor.PlainStore.
func (s *Store) IDs(ctx context.Context, u userlog.UserID, ids []string) (map[string]*chatv1.IdRow, error) {
	g, ctx := errgroup.WithContext(ctx)
	var parts []map[string]*chatv1.IdRow
	look := func(operation, query string) {
		for page := range slices.Chunk(ids, idPage) {
			part := map[string]*chatv1.IdRow{}
			parts = append(parts, part)
			g.Go(func() error {
				return s.read(ctx, operation, func(ctx context.Context) error {
					clear(part)
					return scanBodies(s.session.Query(query, gocql.UUID(u), page).IterContext(ctx),
						func() *chatv1.IdRow { return &chatv1.IdRow{} }, part)
				})
			})
		}
	}
	look("ids", `SELECT entry_id, body FROM entry_ids WHERE user_id = ? AND entry_id IN ?`)
	look("ids_in_log", `SELECT sort_key, body FROM user_log WHERE user_id = ? AND kind = 'id' AND sort_key IN ?`)
	if err := g.Wait(); err != nil {
		return nil, err
	}
	found := map[string]*chatv1.IdRow{}
	for _, part := range parts { // if both tables have an id, user_log counts
		maps.Copy(found, part)
	}
	return found, nil
}

// WritePlain implements actor.PlainStore. All rows belong to one user, and the
// tables have the same key, so Cassandra makes one write of them. The migration
// explains the timestamps. They are the same if the write is repeated.
func (s *Store) WritePlain(ctx context.Context, u userlog.UserID, w userlog.PlainWrite) error {
	batch, err := s.plainBatch(u, w)
	if err != nil || batch.Size() == 0 {
		return err
	}
	return s.repeatable(ctx, "write_plain", batch)
}

// plainBatch makes the statements of a plain write.
func (s *Store) plainBatch(u userlog.UserID, w userlog.PlainWrite) (*gocql.Batch, error) {
	id, now := gocql.UUID(u), s.now()
	at, ahead := now.UnixMicro(), now.Add(userlog.DeleteAhead).UnixMicro()
	batch := s.session.Batch(gocql.UnloggedBatch).DefaultTimestamp(false)
	var failed error
	encoded := func(row proto.Message) []byte {
		body, err := proto.Marshal(row)
		if err != nil {
			failed = errors.Join(failed, fmt.Errorf("cassandra: encode a plain row: %w", err))
		}
		return body
	}
	for _, e := range w.Entries {
		ttl := userlog.EntryTTL(e, now)
		if ttl <= 0 { // to Cassandra, 0 means for ever
			return nil, fmt.Errorf("cassandra: write_plain: entry %d: %w", e.Seq, actor.ErrExpired)
		}
		batch.Query(`INSERT INTO user_entries (user_id, seq, body) VALUES (?, ?, ?) USING TTL ? AND TIMESTAMP ?`,
			id, e.Seq, encoded(e), int(ttl/time.Second), at)
	}
	for _, t := range w.Tasks {
		batch.Query(`INSERT INTO plain_tasks (user_id, task_key, body) VALUES (?, ?, ?) USING TIMESTAMP ?`, id, t.Key, encoded(t.Row), at)
	}
	for _, i := range w.IDs {
		batch.Query(`INSERT INTO entry_ids (user_id, entry_id, body) VALUES (?, ?, ?) USING TTL ? AND TIMESTAMP ?`,
			id, i.ID, encoded(i.Row), int(userlog.IDTTL/time.Second), at)
	}
	for work, n := range w.Finished {
		batch.Query(`INSERT INTO finished_tasks (user_id, work, up_to) VALUES (?, ?, ?) USING TIMESTAMP ?`, id, string(work), n, n)
	}
	for device, seq := range w.Confirmed {
		batch.Query(`INSERT INTO receipt_progress (user_id, device_id, up_to) VALUES (?, ?, ?) USING TTL ? AND TIMESTAMP ?`,
			id, device, seq, int(userlog.ProgressTTL/time.Second), seq)
	}
	for key, n := range w.Groups {
		batch.Query(`INSERT INTO group_progress (user_id, key, up_to) VALUES (?, ?, ?) USING TIMESTAMP ?`, id, key, n, n+1)
	}
	for _, g := range w.Burnt {
		batch.Query(`DELETE FROM user_entries USING TIMESTAMP ? WHERE user_id = ? AND seq > ? AND seq < ?`, ahead, id, g.After, g.Before)
	}
	if last := w.DeleteEntriesTo; last > 0 {
		batch.Query(`DELETE FROM user_entries USING TIMESTAMP ? WHERE user_id = ? AND seq <= ?`, ahead, id, last)
	}
	if last := w.DeleteTasksTo; last != "" {
		batch.Query(`DELETE FROM plain_tasks USING TIMESTAMP ? WHERE user_id = ? AND task_key <= ?`, ahead, id, last)
	}
	if last := w.DeleteMessagesTo; last > 0 {
		batch.Query(`DELETE FROM user_log USING TIMESTAMP ? WHERE user_id = ? AND kind = 'msg' AND sort_key <= ?`, ahead, id, userlog.SeqKey(last))
	}
	if last := w.DeleteLogTasksTo; last != "" {
		batch.Query(`DELETE FROM user_log USING TIMESTAMP ? WHERE user_id = ? AND kind = 'task' AND sort_key <= ?`, ahead, id, last)
	}
	return batch, failed
}

// DropPlain implements actor.PlainStore. The timestamp is higher than all others,
// so it also hides what an old master writes later.
func (s *Store) DropPlain(ctx context.Context, u userlog.UserID) error {
	batch := s.session.Batch(gocql.UnloggedBatch).DefaultTimestamp(false)
	ahead := s.now().Add(userlog.DeleteAhead).UnixMicro()
	tables := []string{"user_entries", "entry_ids", "plain_tasks", "finished_tasks", "receipt_progress"}
	if s.GroupProgress {
		tables = append(tables, "group_progress")
	}
	for _, table := range tables {
		batch.Query(`DELETE FROM `+table+` USING TIMESTAMP ? WHERE user_id = ?`, ahead, gocql.UUID(u))
	}
	return s.repeatable(ctx, "drop_plain", batch)
}

// repeatable writes a batch that can be written twice without harm.
func (s *Store) repeatable(ctx context.Context, operation string, batch *gocql.Batch) error {
	s.countRows(operation, batch)
	return s.read(ctx, operation, batch.ExecContext)
}
