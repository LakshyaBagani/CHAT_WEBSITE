package storetest

import (
	"context"
	"errors"
	"slices"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// Groups behaves like cassandra.Groups.
type Groups struct{ *Memory }

// LoadPlain implements actor.PlainStore.
func (g Groups) LoadPlain(_ context.Context, group userlog.UserID) (rows userlog.PlainRows, err error) {
	err = g.call("load_plain", func(now time.Time) (err error) {
		rows, err = g.loadNumbers(group, now)
		return err
	}, func(now time.Time) error {
		rows.EntriesFrom = rows.Finished[userlog.WorkIDs]
		p := g.plainOf(group)
		for _, seq := range p.entries.keys(now) {
			c, _ := p.entries.get(seq, now)
			e, err := c.entry()
			if err != nil {
				return err
			}
			if seq > rows.EntriesFrom && e.GetMessage() != nil {
				rows.Entries = append(rows.Entries, userlog.Message{Entry: e, TTL: c.expires.Sub(now)})
			}
		}
		return nil
	})
	return rows, err
}

// Entries implements actor.PlainStore.
func (g Groups) Entries(ctx context.Context, group userlog.UserID, after, upTo int64, limit int) (list []*chatv1.LogEntry, err error) {
	found, err := g.Memory.Entries(ctx, group, after, upTo, 1<<30)
	for _, e := range found {
		if e.GetMessage() != nil && len(list) < limit {
			list = append(list, e)
		}
	}
	return list, err
}

// WritePlain implements actor.PlainStore. The messages can be saved without the rest,
// and the rest without them.
func (g Groups) WritePlain(ctx context.Context, group userlog.UserID, w userlog.PlainWrite) error {
	entries := userlog.PlainWrite{Entries: append(append([]*chatv1.LogEntry(nil), w.Links...), w.Entries...), Burnt: w.Burnt}
	w.Links, w.Entries, w.Burnt = nil, nil, nil
	var errs []error
	for _, part := range []userlog.PlainWrite{entries, w} {
		if !part.Empty() {
			errs = append(errs, g.Memory.WritePlain(ctx, group, part))
		}
	}
	return errors.Join(errs...)
}

// GroupLog returns all rows of a group, also those that do not count, without calling
// Around.
func (m *Memory) GroupLog(group userlog.UserID) (list []*chatv1.LogEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.plainOf(group)
	for _, seq := range p.entries.keys(m.now()) {
		c, _ := p.entries.get(seq, m.now())
		if e, err := c.entry(); err == nil {
			list = append(list, e)
		}
	}
	return list
}

// MessagesAfter implements actor.GroupRows.
func (g Groups) MessagesAfter(_ context.Context, group string, after int64, limit int) (rows []userlog.GroupRow, more bool, err error) {
	rows, err = g.rows("group_after", group, func(seq int64) bool { return seq > after })
	if len(rows) >= limit {
		return rows[:limit], true, err
	}
	return rows, false, err
}

// MessagesBefore implements actor.GroupRows.
func (g Groups) MessagesBefore(_ context.Context, group string, before int64, limit int) ([]userlog.GroupRow, error) {
	rows, err := g.rows("group_before", group, func(seq int64) bool { return before == 0 || seq < before })
	slices.Reverse(rows)
	return rows[:min(limit, len(rows))], err
}

func (g Groups) rows(operation, group string, wanted func(seq int64) bool) (rows []userlog.GroupRow, err error) {
	id, err := userlog.ParseID[userlog.UserID](group)
	if err != nil {
		return nil, err
	}
	err = g.call(operation, func(now time.Time) error {
		rows = nil
		p := g.plainOf(id)
		for _, seq := range p.entries.keys(now) {
			if !wanted(seq) {
				continue
			}
			c, _ := p.entries.get(seq, now)
			e, err := c.entry()
			if err != nil {
				return err
			}
			rows = append(rows, userlog.GroupRow{Entry: e, TTL: c.expires.Sub(now), WrittenAt: time.UnixMicro(c.at)})
		}
		return nil
	})
	return rows, err
}

var (
	_ actor.PlainStore = Groups{}
	_ actor.GroupRows  = Groups{}
	_ actor.HintReader = (*Memory)(nil)
)
