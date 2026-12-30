package storetest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// cells is one user's part of a table that is written without a condition. As in
// Cassandra, the order in which writes arrive means nothing. Of two writes of a
// value the one with the higher timestamp stays, and a delete hides all values
// whose timestamp is not higher than its own, even if they come later.
type cells[K cmp.Ordered] struct {
	values  map[K]cell
	deletes []deletion[K]
}

type cell struct {
	value   []byte
	at      int64     // the timestamp of the write
	expires time.Time // zero: never
}

type deletion[K cmp.Ordered] struct {
	covers func(K) bool
	at     int64
}

func everything[K cmp.Ordered](K) bool { return true }

func upTo[K cmp.Ordered](last K) func(K) bool { return func(key K) bool { return key <= last } }

func between(g userlog.Gap) func(int64) bool {
	return func(seq int64) bool { return seq > g.After && seq < g.Before }
}

// hidden reports whether a delete covers a value that was written at a time.
func hidden[K cmp.Ordered](deletes []deletion[K], key K, at int64) bool {
	return slices.ContainsFunc(deletes, func(d deletion[K]) bool { return d.at >= at && d.covers(key) })
}

func (t *cells[K]) put(key K, c cell) {
	if t.values == nil {
		t.values = map[K]cell{}
	}
	if old, exists := t.values[key]; !exists || wins(c, old) {
		t.values[key] = c
	}
}

// wins follows Cells.reconcile of Cassandra 5.0 for two values.
func wins(a, b cell) bool {
	switch {
	case a.at != b.at:
		return a.at > b.at
	case a.expires.IsZero() != b.expires.IsZero():
		return !a.expires.IsZero() // one that expires wins over one that does not
	case !a.expires.Equal(b.expires):
		return a.expires.After(b.expires)
	}
	return bytes.Compare(a.value, b.value) > 0
}

func (t *cells[K]) delete(d deletion[K]) { t.deletes = append(t.deletes, d) }

// get returns a value that is visible at a time. One that has expired hides
// older ones like a delete, so it is not removed.
func (t *cells[K]) get(key K, now time.Time) (cell, bool) {
	c, exists := t.values[key]
	if !exists || !c.expires.IsZero() && !now.Before(c.expires) || hidden(t.deletes, key, c.at) {
		return cell{}, false
	}
	return c, true
}

// keys returns the visible keys in order.
func (t *cells[K]) keys(now time.Time) []K {
	var keys []K
	for key := range t.values {
		if _, ok := t.get(key, now); ok {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
}

// plain is what one user has in the tables.
type plain struct {
	entries  cells[int64]
	ids      cells[string]
	tasks    cells[string]
	finished cells[string]
	progress cells[string]
	groups   cells[string]
}

func (m *Memory) plainOf(u userlog.UserID) *plain {
	if m.plain[u] == nil {
		m.plain[u] = &plain{}
	}
	return m.plain[u]
}

func number(n int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }

func (c cell) number() int64 { return int64(binary.BigEndian.Uint64(c.value)) }

func (c cell) entry() (*chatv1.LogEntry, error) {
	e := &chatv1.LogEntry{}
	return e, proto.Unmarshal(c.value, e)
}

// LoadPlain implements actor.PlainStore. As in Cassandra, the entries are read
// after the numbers.
func (m *Memory) LoadPlain(_ context.Context, u userlog.UserID) (rows userlog.PlainRows, err error) {
	err = m.call("load_plain", func(now time.Time) (err error) {
		rows, err = m.loadNumbers(u, now)
		return err
	}, func(now time.Time) error { return m.loadEntries(u, now, &rows) })
	return rows, err
}

// loadNumbers reads everything but the entries.
func (m *Memory) loadNumbers(u userlog.UserID, now time.Time) (userlog.PlainRows, error) {
	rows := userlog.PlainRows{Tasks: map[string]*chatv1.TaskRow{}, Finished: map[userlog.Work]int64{}, Confirmed: map[string]int64{}, Groups: map[string]int64{}}
	p := m.plainOf(u)
	for _, work := range p.finished.keys(now) {
		c, _ := p.finished.get(work, now)
		rows.Finished[userlog.Work(work)] = c.number()
	}
	for _, device := range p.progress.keys(now) {
		c, _ := p.progress.get(device, now)
		rows.Confirmed[device] = c.number()
	}
	for _, key := range p.groups.keys(now) {
		c, _ := p.groups.get(key, now)
		rows.Groups[key] = c.number()
	}
	for _, key := range p.tasks.keys(now) {
		c, _ := p.tasks.get(key, now)
		t := &chatv1.TaskRow{}
		if err := proto.Unmarshal(c.value, t); err != nil {
			return rows, err
		}
		rows.Tasks[key] = t
	}
	return rows, nil
}

func (m *Memory) loadEntries(u userlog.UserID, now time.Time, rows *userlog.PlainRows) error {
	rows.Entries, rows.EntriesFrom = nil, 0
	p, size := m.plainOf(u), 0
	for _, seq := range slices.Backward(p.entries.keys(now)) {
		c, _ := p.entries.get(seq, now)
		e, err := c.entry()
		if err != nil {
			return err
		}
		if enough := len(rows.Entries) >= loadMessages || size >= loadBytes; enough && !userlog.MustLoad(e, rows.Finished[userlog.WorkIDs]) {
			rows.EntriesFrom = seq
			break
		}
		rows.Entries = append(rows.Entries, userlog.Message{Entry: e, TTL: c.expires.Sub(now)})
		size += len(c.value)
	}
	slices.Reverse(rows.Entries)
	return nil
}

// Entries implements actor.PlainStore.
func (m *Memory) Entries(_ context.Context, u userlog.UserID, after, upTo int64, limit int) (list []*chatv1.LogEntry, err error) {
	err = m.call("entries", func(now time.Time) error {
		list = nil
		p := m.plainOf(u)
		for _, seq := range p.entries.keys(now) {
			if seq <= after || seq > upTo || len(list) == limit {
				continue
			}
			c, _ := p.entries.get(seq, now)
			e, err := c.entry()
			if err != nil {
				return err
			}
			list = append(list, e)
		}
		return nil
	})
	return list, err
}

// IDs implements actor.PlainStore.
func (m *Memory) IDs(_ context.Context, u userlog.UserID, ids []string) (map[string]*chatv1.IdRow, error) {
	var found map[string]*chatv1.IdRow
	err := m.call("ids", func(now time.Time) error {
		found = map[string]*chatv1.IdRow{}
		for _, id := range ids {
			var body []byte
			if r, ok := m.user(u).get(userlog.RowKey{Kind: userlog.KindID, Sort: id}, now); ok {
				body = r.body
			} else if c, ok := m.plainOf(u).ids.get(id, now); ok {
				body = c.value
			} else {
				continue
			}
			found[id] = &chatv1.IdRow{}
			if err := proto.Unmarshal(body, found[id]); err != nil {
				return err
			}
		}
		return nil
	})
	return found, err
}

// WritePlain implements actor.PlainStore. The timestamps, and the time until a
// value expires, count from the call, also if a test lets it arrive later.
func (m *Memory) WritePlain(_ context.Context, u userlog.UserID, w userlog.PlainWrite) error {
	called := m.now()
	at, ahead := called.UnixMicro(), called.Add(userlog.DeleteAhead).UnixMicro()
	for _, e := range w.Entries {
		if userlog.EntryTTL(e, called) <= 0 {
			return fmt.Errorf("entry %d: %w", e.Seq, actor.ErrExpired)
		}
	}
	return m.call("write_plain", func(time.Time) error {
		p := m.plainOf(u)
		for _, e := range w.Entries {
			body, err := proto.Marshal(e)
			if err != nil {
				return fmt.Errorf("encode: %w", err)
			}
			p.entries.put(e.Seq, cell{body, at, called.Add(userlog.EntryTTL(e, called))})
		}
		for _, t := range w.Tasks {
			body, err := proto.Marshal(t.Row)
			if err != nil {
				return fmt.Errorf("encode: %w", err)
			}
			p.tasks.put(t.Key, cell{body, at, time.Time{}})
		}
		for _, id := range w.IDs {
			body, err := proto.Marshal(id.Row)
			if err != nil {
				return fmt.Errorf("encode: %w", err)
			}
			p.ids.put(id.ID, cell{body, at, called.Add(userlog.IDTTL)})
		}
		for work, n := range w.Finished {
			p.finished.put(string(work), cell{number(n), n, time.Time{}})
		}
		for device, seq := range w.Confirmed {
			p.progress.put(device, cell{number(seq), seq, called.Add(userlog.ProgressTTL)})
		}
		for key, n := range w.Groups {
			p.groups.put(key, cell{number(n), n + 1, time.Time{}})
		}
		for _, g := range w.Burnt {
			p.entries.delete(deletion[int64]{between(g), ahead})
		}
		if last := w.DeleteEntriesTo; last > 0 {
			p.entries.delete(deletion[int64]{upTo(last), ahead})
		}
		if last := w.DeleteTasksTo; last != "" {
			p.tasks.delete(deletion[string]{upTo(last), ahead})
		}
		log := m.user(u).deletes
		if last := w.DeleteMessagesTo; last > 0 {
			log[userlog.KindMessage] = append(log[userlog.KindMessage], deletion[string]{upTo(userlog.SeqKey(last)), ahead})
		}
		if last := w.DeleteLogTasksTo; last != "" {
			log[userlog.KindTask] = append(log[userlog.KindTask], deletion[string]{upTo(last), ahead})
		}
		return nil
	})
}

// DropPlain implements actor.PlainStore.
func (m *Memory) DropPlain(_ context.Context, u userlog.UserID) error {
	ahead := m.now().Add(userlog.DeleteAhead).UnixMicro()
	return m.call("drop_plain", func(time.Time) error {
		p := m.plainOf(u)
		p.entries.delete(deletion[int64]{everything, ahead})
		for _, t := range []*cells[string]{&p.ids, &p.tasks, &p.finished, &p.progress, &p.groups} {
			t.delete(deletion[string]{everything, ahead})
		}
		return nil
	})
}

// Ticking returns the ticks that wait for a user's devices, in both tables,
// without calling Around.
func (m *Memory) Ticking(u userlog.UserID) (list []*chatv1.LogEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.entries(u) {
		if e.GetReceipts() != nil {
			list = append(list, e)
		}
	}
	p := m.plainOf(u)
	for _, seq := range p.entries.keys(m.now()) {
		c, _ := p.entries.get(seq, m.now())
		if e, err := c.entry(); err == nil {
			list = append(list, e)
		}
	}
	return list
}

// Plain returns what a user has in the tables of plain writes, without calling
// Around.
func (m *Memory) Plain(u userlog.UserID) userlog.PlainRows {
	m.mu.Lock()
	defer m.mu.Unlock()
	rows, err := m.loadNumbers(u, m.now())
	if err == nil {
		err = m.loadEntries(u, m.now(), &rows)
	}
	if err != nil {
		panic(err)
	}
	return rows
}

// Knows reports whether a user has a row for an id in any table, without calling
// Around.
func (m *Memory) Knows(u userlog.UserID, id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, inLog := m.user(u).get(userlog.RowKey{Kind: userlog.KindID, Sort: id}, m.now())
	_, plain := m.plainOf(u).ids.get(id, m.now())
	return inLog || plain
}

// Unfinished returns the number of tasks that a new master would send, without
// calling Around.
func (m *Memory) Unfinished(u userlog.UserID) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	loaded, err := m.load(u, now)
	if err != nil {
		panic(err)
	}
	rows, err := m.loadNumbers(u, now)
	if err == nil {
		err = m.loadEntries(u, now, &rows)
	}
	if err != nil {
		panic(err)
	}
	s := userlog.NewState(u, userlog.Limits{}, m.user(u).static, loaded, now)
	s.AddPlain(rows, now)
	return s.TaskCount()
}

var _ actor.PlainStore = (*Memory)(nil)
