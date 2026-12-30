package cassandra

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// bucketBits: a partition of group_messages has at most 4,096 seqs. The number is a
// part of the stored data: it can never change.
const bucketBits = 12

func bucketOf(seq int64) int64 { return seq >> bucketBits }

// Groups has the logs of groups. The entries are in group_messages, and everything
// else is where a user has it, under the id of the group.
type Groups struct{ *Store }

// LoadPlain implements actor.PlainStore. It reads only the messages that a load needs:
// nobody but the readers, who have their own way, needs older ones.
func (g Groups) LoadPlain(ctx context.Context, group userlog.UserID) (userlog.PlainRows, error) {
	return g.loadPlain(ctx, group, func(ctx context.Context, group userlog.UserID, finishedIDs int64) ([]userlog.Message, int64, error) {
		last, err := g.lastSeq(ctx, group)
		if err != nil {
			return nil, 0, err
		}
		list, err := g.above(ctx, group, finishedIDs, last)
		return list, finishedIDs, err
	})
}

// lastSeq is the highest seq that the log can have. The claim before the load was
// saved by a majority, so a normal read finds it.
func (g Groups) lastSeq(ctx context.Context, group userlog.UserID) (last int64, err error) {
	err = g.read(ctx, "load_group_seq", func(ctx context.Context) error {
		var seq *int64
		err := g.session.Query(`SELECT log_seq FROM user_log WHERE user_id = ? LIMIT 1`, gocql.UUID(group)).ScanContext(ctx, &seq)
		last = value(seq)
		return err
	})
	return last, err
}

// above reads the messages with after < seq <= upTo, in order.
func (g Groups) above(ctx context.Context, group userlog.UserID, after, upTo int64) (list []userlog.Message, err error) {
	for bucket := bucketOf(after + 1); bucket <= bucketOf(upTo); bucket++ {
		var page []userlog.Message
		err := g.read(ctx, "load_group", func(ctx context.Context) error {
			page = nil
			iter := g.session.Query(`SELECT body, TTL(body) FROM group_messages WHERE group_id = ? AND bucket = ? AND seq > ? AND seq <= ?`,
				gocql.UUID(group), bucket, after, upTo).IterContext(ctx)
			var body []byte
			var ttl int
			for iter.Scan(&body, &ttl) {
				e := &chatv1.LogEntry{}
				if proto.Unmarshal(body, e) != nil {
					_ = iter.Close()
					return errBadRow
				}
				if e.GetMessage() != nil { // links are in user_log too, and are read there
					page = append(page, userlog.Message{Entry: e, TTL: time.Duration(ttl) * time.Second})
				}
				body = nil
			}
			return iter.Close()
		})
		if err != nil {
			return nil, err
		}
		slices.Reverse(page) // the table has the newest first
		list = append(list, page...)
	}
	return list, nil
}

// Entries implements actor.PlainStore.
func (g Groups) Entries(ctx context.Context, group userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	found, err := g.above(ctx, group, after, upTo)
	if err != nil {
		return nil, err
	}
	list := make([]*chatv1.LogEntry, min(limit, len(found)))
	for i := range list {
		list[i] = found[i].Entry
	}
	return list, nil
}

// WritePlain implements actor.PlainStore. The messages are in other partitions than the
// rest, so this is one write for each partition, and some can be saved without the
// others. That does no harm: the rest names only what earlier writes have saved, and
// after an error all of it comes again.
func (g Groups) WritePlain(ctx context.Context, group userlog.UserID, w userlog.PlainWrite) error {
	id, now := gocql.UUID(group), g.now()
	at, ahead := now.UnixMicro(), now.Add(userlog.DeleteAhead).UnixMicro()
	buckets := map[int64]*gocql.Batch{}
	add := func(bucket int64, query string, values ...any) {
		if buckets[bucket] == nil {
			buckets[bucket] = g.session.Batch(gocql.UnloggedBatch).DefaultTimestamp(false)
		}
		buckets[bucket].Query(query, values...)
	}
	for _, e := range slices.Concat(w.Links, w.Entries) {
		ttl := userlog.EntryTTL(e, now)
		if ttl <= 0 {
			return fmt.Errorf("cassandra: write_group: entry %d: %w", e.Seq, actor.ErrExpired)
		}
		body, err := proto.Marshal(e)
		if err != nil {
			return fmt.Errorf("cassandra: encode a message: %w", err)
		}
		add(bucketOf(e.Seq), `INSERT INTO group_messages (group_id, bucket, seq, body) VALUES (?, ?, ?, ?) USING TTL ? AND TIMESTAMP ?`,
			id, bucketOf(e.Seq), e.Seq, body, int(ttl/time.Second), at)
	}
	for _, gap := range w.Burnt {
		for bucket := bucketOf(gap.After + 1); bucket <= bucketOf(gap.Before-1); bucket++ {
			add(bucket, `DELETE FROM group_messages USING TIMESTAMP ? WHERE group_id = ? AND bucket = ? AND seq > ? AND seq < ?`,
				ahead, id, bucket, gap.After, gap.Before)
		}
	}
	w.Links, w.Entries, w.Burnt = nil, nil, nil
	rest, err := g.plainBatch(group, w)
	if err != nil {
		return err
	}
	writes, ctx := errgroup.WithContext(ctx)
	if rest.Size() > 0 {
		writes.Go(func() error { return g.repeatable(ctx, "write_plain", rest) })
	}
	// The highest row that a load finds counts as real. So a row must not exist before
	// the one below it is saved.
	writes.Go(func() error {
		for _, bucket := range slices.Sorted(maps.Keys(buckets)) {
			if err := g.repeatable(ctx, "write_group", buckets[bucket]); err != nil {
				return err
			}
		}
		return nil
	})
	return writes.Wait()
}

// MessagesAfter implements actor.GroupRows.
func (g Groups) MessagesAfter(ctx context.Context, group string, after int64, limit int) (rows []userlog.GroupRow, more bool, err error) {
	id, last, err := g.find(ctx, group)
	if err != nil {
		return nil, false, err
	}
	for bucket := bucketOf(after + 1); bucket <= bucketOf(last); bucket++ {
		page, err := g.rows(ctx, "group_after", `SELECT body, TTL(body), WRITETIME(body) FROM group_messages
			WHERE group_id = ? AND bucket = ? AND seq > ? ORDER BY seq ASC LIMIT ?`, gocql.UUID(id), bucket, after, limit-len(rows))
		if err != nil {
			return nil, false, err
		}
		if rows = append(rows, page...); len(rows) == limit {
			return rows, true, nil
		}
	}
	return rows, false, nil
}

// MessagesBefore implements actor.GroupRows.
func (g Groups) MessagesBefore(ctx context.Context, group string, before int64, limit int) (rows []userlog.GroupRow, err error) {
	id, last, err := g.find(ctx, group)
	if err != nil {
		return nil, err
	}
	if before == 0 || before > last {
		before = last + 1
	}
	for bucket := bucketOf(before - 1); bucket >= 0 && before > 1; bucket-- {
		page, err := g.rows(ctx, "group_before", `SELECT body, TTL(body), WRITETIME(body) FROM group_messages
			WHERE group_id = ? AND bucket = ? AND seq < ? LIMIT ?`, gocql.UUID(id), bucket, before, limit-len(rows))
		if err != nil {
			return nil, err
		}
		if rows = append(rows, page...); len(rows) == limit {
			break
		}
	}
	return rows, nil
}

func (g Groups) find(ctx context.Context, group string) (id userlog.UserID, last int64, err error) {
	if id, err = userlog.ParseID[userlog.UserID](group); err != nil {
		return id, 0, fmt.Errorf("cassandra: the id of a group: %w", err)
	}
	last, err = g.lastSeq(ctx, id)
	if errors.Is(err, gocql.ErrNotFound) { // nobody has written to it
		return id, 0, nil
	}
	return id, last, err
}

func (g Groups) rows(ctx context.Context, operation, query string, values ...any) (page []userlog.GroupRow, err error) {
	err = g.read(ctx, operation, func(ctx context.Context) error {
		page = nil
		iter := g.session.Query(query, values...).IterContext(ctx)
		var body []byte
		var ttl int
		var written int64
		for iter.Scan(&body, &ttl, &written) {
			e := &chatv1.LogEntry{}
			if proto.Unmarshal(body, e) != nil {
				_ = iter.Close()
				return errBadRow
			}
			page = append(page, userlog.GroupRow{Entry: e, TTL: time.Duration(ttl) * time.Second, WrittenAt: time.UnixMicro(written)})
			body = nil
		}
		return iter.Close()
	})
	return page, err
}

var (
	_ actor.PlainStore = Groups{}
	_ actor.GroupRows  = Groups{}
	_ actor.HintReader = (*Store)(nil)
)
