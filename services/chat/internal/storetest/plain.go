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
	upTo K
	all  bool // the whole partition
	at   int64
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
	if !exists || !c.expires.IsZero() && !now.Before(c.expires) {
		return cell{}, false
	}
	for _, d := range t.deletes {
		if (d.all || key <= d.upTo) && d.at >= c.at {
			return cell{}, false
		}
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
	receipts cells[int64]
	finished cells[string]
	progress cells[string]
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

// LoadPlain implements actor.PlainStore.
func (m *Memory) LoadPlain(_ context.Context, u userlog.UserID) (rows userlog.PlainRows, err error) {
	err = m.call("load_plain", func(now time.Time) (err error) {
		rows, err = m.loadPlain(u, now)
		return err
	})
	return rows, err
}

func (m *Memory) loadPlain(u userlog.UserID, now time.Time) (userlog.PlainRows, error) {
	rows := userlog.PlainRows{Finished: map[userlog.Work]int64{}, Confirmed: map[string]int64{}}
	p := m.plainOf(u)
	seqs := p.receipts.keys(now)
	if n := len(seqs); n > loadMessages {
		seqs = seqs[n-loadMessages:]
		rows.ReceiptsFrom = seqs[0] - 1
	}
	for _, seq := range seqs {
		c, _ := p.receipts.get(seq, now)
		e, err := c.entry()
		if err != nil {
			return rows, err
		}
		rows.Receipts = append(rows.Receipts, userlog.Message{Entry: e, TTL: c.expires.Sub(now)})
	}
	for _, work := range p.finished.keys(now) {
		c, _ := p.finished.get(work, now)
		rows.Finished[userlog.Work(work)] = c.number()
	}
	for _, device := range p.progress.keys(now) {
		c, _ := p.progress.get(device, now)
		rows.Confirmed[device] = c.number()
	}
	return rows, nil
}

// Ticks implements actor.PlainStore.
func (m *Memory) Ticks(_ context.Context, u userlog.UserID, after, upTo int64, limit int) (list []*chatv1.LogEntry, err error) {
	err = m.call("ticks", func(now time.Time) error {
		list = nil
		p := m.plainOf(u)
		for _, seq := range p.receipts.keys(now) {
			if seq <= after || seq > upTo || len(list) == limit {
				continue
			}
			c, _ := p.receipts.get(seq, now)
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

// WritePlain implements actor.PlainStore. The time until a value expires counts
// from the call, also if a test lets it arrive later.
func (m *Memory) WritePlain(_ context.Context, u userlog.UserID, w userlog.PlainWrite) error {
	called := m.now()
	return m.call("write_plain", func(time.Time) error {
		p := m.plainOf(u)
		for _, e := range w.Receipts {
			body, err := proto.Marshal(e)
			if err != nil {
				return fmt.Errorf("encode: %w", err)
			}
			p.receipts.put(e.Seq, cell{body, e.Seq, called.Add(userlog.TickTTL)})
		}
		for work, seq := range w.Finished {
			p.finished.put(string(work), cell{number(seq), seq, time.Time{}})
		}
		for device, seq := range w.Confirmed {
			p.progress.put(device, cell{number(seq), seq, called.Add(userlog.ProgressTTL)})
		}
		if upTo := w.DeleteReceiptsTo; upTo > 0 {
			p.receipts.delete(deletion[int64]{upTo: upTo, at: upTo})
		}
		return nil
	})
}

// DropPlain implements actor.PlainStore.
func (m *Memory) DropPlain(_ context.Context, u userlog.UserID) error {
	return m.call("drop_plain", func(now time.Time) error {
		p, at := m.plainOf(u), now.UnixMicro()
		p.receipts.delete(deletion[int64]{all: true, at: at})
		p.finished.delete(deletion[string]{all: true, at: at})
		p.progress.delete(deletion[string]{all: true, at: at})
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
	for _, seq := range p.receipts.keys(m.now()) {
		c, _ := p.receipts.get(seq, m.now())
		if e, err := c.entry(); err == nil {
			list = append(list, e)
		}
	}
	return list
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
	rows, err := m.loadPlain(u, now)
	if err != nil {
		panic(err)
	}
	s := userlog.NewState(u, userlog.Limits{}, m.user(u).static, loaded, now)
	s.AddPlain(rows, now)
	return s.TaskCount()
}

var _ actor.PlainStore = (*Memory)(nil)
