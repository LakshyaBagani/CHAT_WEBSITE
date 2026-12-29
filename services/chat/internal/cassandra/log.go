package cassandra

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	// The newest messages are loaded into memory, up to one of these limits.
	loadMessages = 1000
	loadBytes    = 1 << 20

	claimTries = 3
)

// errBadRow is a row that cannot be decoded. Reading it again does not help.
var errBadRow = errors.New("row is damaged")

const selectStatic = `SELECT owner_epoch, rev, log_seq, last_saved_at_ms, delivered_seq, deleted, devices_checked_at_ms
	FROM user_log WHERE user_id = ? LIMIT 1`

// static reads the columns that a user has once. The read at LOCAL_SERIAL first
// completes or cancels a write that was left half-done.
func (s *Store) static(ctx context.Context, u userlog.UserID) (st userlog.Static, owned bool, err error) {
	err = s.read(ctx, "static", func(ctx context.Context) error {
		var epoch, rev, seq, saved, delivered, checked *int64
		var deleted *bool
		err := s.session.Query(selectStatic, gocql.UUID(u)).Consistency(gocql.LocalSerial).
			ScanContext(ctx, &epoch, &rev, &seq, &saved, &delivered, &deleted, &checked)
		if errors.Is(err, gocql.ErrNotFound) {
			st, owned = userlog.Static{}, false
			return nil
		}
		if err != nil {
			return err
		}
		st = userlog.Static{
			OwnerEpoch: value(epoch), Rev: value(rev), LogSeq: value(seq), LastSavedAtMs: value(saved),
			DeliveredSeq: value(delivered), Deleted: value(deleted), DevicesCheckedAtMs: value(checked),
		}
		owned = epoch != nil
		return nil
	})
	return st, owned, err
}

// savedSeq is log_seq as it is in the database: null until a user has a number or
// a batch.
func savedSeq(rev, logSeq int64) any {
	if rev == 0 && logSeq == 0 {
		return nil
	}
	return logSeq
}

func value[T any](p *T) (v T) {
	if p != nil {
		v = *p
	}
	return v
}

// Claim implements actor.LogStore.
func (s *Store) Claim(ctx context.Context, u userlog.UserID, epoch int64, o actor.ClaimOptions) (userlog.Claimed, error) {
	for range claimTries {
		st, owned, err := s.static(ctx, u)
		if err != nil {
			return userlog.Claimed{}, err
		}
		if st.OwnerEpoch > epoch {
			return userlog.Claimed{Static: st, LastSeq: st.LogSeq}, actor.ErrNewerMaster
		}
		if owned && st.OwnerEpoch == epoch && o.Reserve == 0 {
			return userlog.Claimed{Static: st, LastSeq: st.LogSeq}, nil
		}
		var oldOwner, oldRev any // null for a new user
		if owned {
			oldOwner, oldRev = st.OwnerEpoch, st.Rev
		}
		query := s.session.Query(`UPDATE user_log SET owner_epoch = ?, rev = ? WHERE user_id = ? IF owner_epoch = ? AND rev = ?`,
			epoch, st.Rev, gocql.UUID(u), oldOwner, oldRev)
		if o.Reserve > 0 {
			// A claim can raise log_seq without a new rev. Then the seqs that this one
			// returns would be wrong, or it would set a lower one, and seqs would be given
			// out twice.
			query = s.session.Query(`UPDATE user_log SET owner_epoch = ?, rev = ?, log_seq = ? WHERE user_id = ? IF owner_epoch = ? AND rev = ? AND log_seq = ?`,
				epoch, st.Rev, st.LogSeq+o.Reserve, gocql.UUID(u), oldOwner, oldRev, savedSeq(st.Rev, st.LogSeq))
		}
		var applied bool
		err = s.once(ctx, "claim", writeLimit, func(ctx context.Context) (err error) {
			applied, err = query.MapScanCASContext(ctx, map[string]any{})
			return err
		})
		c := userlog.Claimed{Static: st, LastSeq: st.LogSeq}
		if err != nil {
			return c, fmt.Errorf("cassandra: claim: %w: %w", actor.ErrUnknown, err)
		}
		if applied {
			c.OwnerEpoch = epoch
			c.LogSeq += o.Reserve
			return c, nil
		}
		// Another master, or a late write of the old one, was faster. Look again.
	}
	return userlog.Claimed{}, fmt.Errorf("cassandra: claim: %w", actor.ErrConflict)
}

// Load implements actor.LogStore.
func (s *Store) Load(ctx context.Context, u userlog.UserID) (userlog.Loaded, error) {
	l := userlog.Loaded{Devices: map[string]*chatv1.DeviceRow{}, Hidden: map[string]*chatv1.HiddenRow{}, Tasks: map[string]*chatv1.TaskRow{}}
	err := s.read(ctx, "load_devices", func(ctx context.Context) error {
		clear(l.Devices)
		clear(l.Hidden)
		if s.Hidden {
			return scanDevices(ctx, s, u, l)
		}
		return scanKind(ctx, s, u, userlog.KindDevice, l.Devices)
	})
	if err != nil {
		return l, err
	}
	err = s.read(ctx, "load_tasks", func(ctx context.Context) error {
		clear(l.Tasks)
		return scanKind(ctx, s, u, userlog.KindTask, l.Tasks)
	})
	if err != nil {
		return l, err
	}
	// Everything up to the lowest cursor is deleted. Reading behind it skips the
	// delete markers.
	l.MessagesFrom = 0
	first := true
	for _, d := range l.Devices {
		if d.State != chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED && (first || d.AckedSeq < l.MessagesFrom) {
			l.MessagesFrom, first = d.AckedSeq, false
		}
	}
	lowest := l.MessagesFrom
	err = s.read(ctx, "load_messages", func(ctx context.Context) error {
		l.Messages, l.MessagesFrom = nil, lowest
		iter := s.session.Query(`SELECT sort_key, body, TTL(body) FROM user_log WHERE user_id = ? AND kind = 'msg' AND sort_key > ?
			ORDER BY kind DESC, sort_key DESC LIMIT ?`, gocql.UUID(u), userlog.SeqKey(lowest), loadMessages).IterContext(ctx)
		var key string
		var body []byte
		var ttl int
		size := 0
		for iter.Scan(&key, &body, &ttl) {
			if size += len(body); size > loadBytes && len(l.Messages) > 0 {
				break
			}
			e := &chatv1.LogEntry{}
			if err := proto.Unmarshal(body, e); err != nil {
				_ = iter.Close()
				return errBadRow
			}
			l.Messages = append(l.Messages, userlog.Message{Entry: e, TTL: time.Duration(ttl) * time.Second})
			body = nil
		}
		if err := iter.Close(); err != nil {
			return err
		}
		if n := len(l.Messages); n == loadMessages || size > loadBytes {
			l.MessagesFrom = l.Messages[n-1].Entry.Seq - 1
		}
		slices.Reverse(l.Messages)
		return nil
	})
	return l, err
}

// scanKind reads all rows of one kind.
func scanKind[M proto.Message](ctx context.Context, s *Store, u userlog.UserID, kind userlog.Kind, into map[string]M) error {
	iter := s.session.Query(`SELECT sort_key, body FROM user_log WHERE user_id = ? AND kind = ?`, gocql.UUID(u), string(kind)).IterContext(ctx)
	var key string
	var data []byte
	for iter.Scan(&key, &data) {
		body, err := userlog.NewBody(kind)
		if err == nil {
			err = proto.Unmarshal(data, body)
		}
		if err != nil {
			_ = iter.Close()
			return errBadRow
		}
		into[key] = body.(M)
		data = nil
	}
	return iter.Close()
}

// scanDevices reads the devices, and in the same query when senders were blocked.
func scanDevices(ctx context.Context, s *Store, u userlog.UserID, into userlog.Loaded) error {
	iter := s.session.Query(`SELECT kind, sort_key, body FROM user_log WHERE user_id = ? AND kind IN ('dev', 'hid')`, gocql.UUID(u)).IterContext(ctx)
	var kind, key string
	var data []byte
	for iter.Scan(&kind, &key, &data) {
		body, err := userlog.NewBody(userlog.Kind(kind))
		if err == nil {
			err = proto.Unmarshal(data, body)
		}
		if err != nil {
			_ = iter.Close()
			return errBadRow
		}
		switch body := body.(type) {
		case *chatv1.DeviceRow:
			into.Devices[key] = body
		case *chatv1.HiddenRow:
			into.Hidden[key] = body
		}
		data = nil
	}
	return iter.Close()
}

// Row implements actor.LogStore.
func (s *Store) Row(ctx context.Context, u userlog.UserID, key userlog.RowKey) (proto.Message, error) {
	var row proto.Message
	err := s.read(ctx, "row", func(ctx context.Context) error {
		row = nil
		var data []byte
		err := s.session.Query(`SELECT body FROM user_log WHERE user_id = ? AND kind = ? AND sort_key = ?`,
			gocql.UUID(u), string(key.Kind), key.Sort).ScanContext(ctx, &data)
		if errors.Is(err, gocql.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if row, err = userlog.NewBody(key.Kind); err != nil {
			return err
		}
		if proto.Unmarshal(data, row) != nil {
			return errBadRow
		}
		return nil
	})
	return row, err
}

// Messages implements actor.LogStore.
func (s *Store) Messages(ctx context.Context, u userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	return s.entries(ctx, "messages", `SELECT body FROM user_log WHERE user_id = ? AND kind = 'msg' AND sort_key > ? AND sort_key <= ? LIMIT ?`,
		gocql.UUID(u), userlog.SeqKey(after), userlog.SeqKey(upTo), limit)
}

// entries reads the bodies that a query selects.
func (s *Store) entries(ctx context.Context, operation, query string, values ...any) ([]*chatv1.LogEntry, error) {
	var list []*chatv1.LogEntry
	err := s.read(ctx, operation, func(ctx context.Context) error {
		list = nil
		iter := s.session.Query(query, values...).IterContext(ctx)
		var body []byte
		for iter.Scan(&body) {
			e := &chatv1.LogEntry{}
			if proto.Unmarshal(body, e) != nil {
				_ = iter.Close()
				return errBadRow
			}
			list = append(list, e)
			body = nil
		}
		return iter.Close()
	})
	return list, err
}

// Write implements actor.LogStore.
func (s *Store) Write(ctx context.Context, u userlog.UserID, epoch int64, b *userlog.Batch) error {
	id := gocql.UUID(u)
	batch := s.session.Batch(gocql.LoggedBatch).DefaultTimestamp(false)
	st := b.Static
	change := `UPDATE user_log SET rev = ?, log_seq = ?, last_saved_at_ms = ?, delivered_seq = ?, deleted = ?, devices_checked_at_ms = ?
		WHERE user_id = ? IF owner_epoch = ? AND rev = ?`
	values := []any{b.ToRev, st.LogSeq, st.LastSavedAtMs, st.DeliveredSeq, st.Deleted, st.DevicesCheckedAtMs, id, epoch, b.FromRev}
	if b.FromLogSeq > 0 {
		// A claim that sets seqs aside keeps rev. Plain entries get these seqs, so it
		// must keep out a batch from before it that comes late.
		change += ` AND log_seq = ?`
		values = append(values, b.FromLogSeq)
	}
	batch.Query(change, values...)
	if st.Deleted {
		for _, kind := range userlog.Kinds {
			if kind == userlog.KindHidden && !s.Hidden {
				continue
			}
			batch.Query(`DELETE FROM user_log WHERE user_id = ? AND kind = ?`, id, string(kind))
		}
		return s.execute(ctx, batch)
	}
	for _, r := range b.Puts {
		body, err := proto.Marshal(r.Body)
		if err != nil {
			return fmt.Errorf("cassandra: encode row %s: %w", r.Kind, err)
		}
		ttl := int(r.TTL / time.Second)
		switch {
		case r.OnlyIfNew:
			batch.Query(`INSERT INTO user_log (user_id, kind, sort_key, body) VALUES (?, ?, ?, ?) IF NOT EXISTS USING TTL ?`,
				id, string(r.Kind), r.Sort, body, ttl)
		case ttl > 0:
			batch.Query(`INSERT INTO user_log (user_id, kind, sort_key, body) VALUES (?, ?, ?, ?) USING TTL ?`,
				id, string(r.Kind), r.Sort, body, ttl)
		default:
			batch.Query(`INSERT INTO user_log (user_id, kind, sort_key, body) VALUES (?, ?, ?, ?)`, id, string(r.Kind), r.Sort, body)
		}
	}
	for _, key := range b.Deletes {
		batch.Query(`DELETE FROM user_log WHERE user_id = ? AND kind = ? AND sort_key = ?`, id, string(key.Kind), key.Sort)
	}
	if b.DeleteMessagesUpTo > 0 {
		batch.Query(`DELETE FROM user_log WHERE user_id = ? AND kind = 'msg' AND sort_key <= ?`, id, userlog.SeqKey(b.DeleteMessagesUpTo))
	}
	return s.execute(ctx, batch)
}

// countRows counts what a batch changes, for every try. The deletion of a range is
// one change: Cassandra writes one marker for it.
func (s *Store) countRows(operation string, batch *gocql.Batch) {
	for _, e := range batch.Entries {
		change := "put"
		if strings.HasPrefix(e.Stmt, "DELETE") {
			change = "delete"
		}
		s.metrics.Rows.WithLabelValues(operation, change).Inc()
	}
}

// execute runs a conditional batch once. Every error counts as unknown: the
// batch may have been saved, or may still be.
func (s *Store) execute(ctx context.Context, batch *gocql.Batch) error {
	s.countRows("write", batch)
	var applied bool
	err := s.once(ctx, "write", writeLimit, func(ctx context.Context) (err error) {
		var iter *gocql.Iter
		applied, iter, err = batch.MapExecCASContext(ctx, map[string]any{})
		if iter != nil {
			err = errors.Join(err, iter.Close())
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("cassandra: write: %w: %w", actor.ErrUnknown, err)
	}
	if !applied {
		return actor.ErrConflict
	}
	return nil
}
