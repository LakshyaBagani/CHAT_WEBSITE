// Package storetest has a store in memory for tests, and the tests that it and
// the real store must both pass.
package storetest

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const loadMessages = 1000

// Memory behaves like the tables in Cassandra.
type Memory struct {
	now func() time.Time

	// Around, if set before use, runs instead of each call. do is the call
	// itself: a test can skip it, run it later, or hide its result.
	Around func(operation string, do func() error) error

	mu    sync.Mutex
	users map[userlog.UserID]*partition
	plain map[userlog.UserID]*plain
	hints map[hint]bool
}

type partition struct {
	owned  bool
	static userlog.Static
	rows   map[userlog.RowKey]row
}

type row struct {
	body    []byte
	expires time.Time // zero: never
}

type hint struct {
	user  userlog.UserID
	epoch int64
}

// NewMemory makes an empty store.
func NewMemory(now func() time.Time) *Memory {
	return &Memory{now: now, users: map[userlog.UserID]*partition{}, plain: map[userlog.UserID]*plain{}, hints: map[hint]bool{}}
}

func (m *Memory) call(operation string, do func(now time.Time) error) error {
	locked := func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		return do(m.now())
	}
	if m.Around != nil {
		return m.Around(operation, locked)
	}
	return locked()
}

func (m *Memory) user(u userlog.UserID) *partition {
	if m.users[u] == nil {
		m.users[u] = &partition{rows: map[userlog.RowKey]row{}}
	}
	return m.users[u]
}

func (p *partition) get(key userlog.RowKey, now time.Time) (row, bool) {
	r, ok := p.rows[key]
	return r, ok && (r.expires.IsZero() || now.Before(r.expires))
}

// Claim implements actor.LogStore.
func (m *Memory) Claim(_ context.Context, u userlog.UserID, epoch int64) (userlog.Static, error) {
	var st userlog.Static
	err := m.call("claim", func(time.Time) error {
		p := m.user(u)
		if p.static.OwnerEpoch > epoch {
			return actor.ErrNewerMaster
		}
		p.owned, p.static.OwnerEpoch = true, epoch
		st = p.static
		return nil
	})
	m.mu.Lock() // a test can run the call later
	defer m.mu.Unlock()
	return st, err
}

func decode(key userlog.RowKey, r row) (proto.Message, error) {
	body, err := userlog.NewBody(key.Kind)
	if err != nil {
		return nil, err
	}
	return body, proto.Unmarshal(r.body, body)
}

// Load implements actor.LogStore.
func (m *Memory) Load(_ context.Context, u userlog.UserID) (l userlog.Loaded, err error) {
	err = m.call("load", func(now time.Time) (err error) {
		l, err = m.load(u, now)
		return err
	})
	return l, err
}

func (m *Memory) load(u userlog.UserID, now time.Time) (userlog.Loaded, error) {
	l := userlog.Loaded{Devices: map[string]*chatv1.DeviceRow{}, Hidden: map[string]*chatv1.HiddenRow{}, Tasks: map[string]*chatv1.TaskRow{}}
	p := m.user(u)
	for key := range p.rows {
		r, ok := p.get(key, now)
		if !ok {
			continue
		}
		body, err := decode(key, r)
		if err != nil {
			return l, err
		}
		switch body := body.(type) {
		case *chatv1.DeviceRow:
			l.Devices[key.Sort] = body
		case *chatv1.HiddenRow:
			l.Hidden[key.Sort] = body
		case *chatv1.TaskRow:
			l.Tasks[key.Sort] = body
		case *chatv1.LogEntry:
			l.Messages = append(l.Messages, userlog.Message{Entry: body, TTL: r.expires.Sub(now)})
		}
	}
	first := true
	for _, d := range l.Devices {
		if d.State != chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED && (first || d.AckedSeq < l.MessagesFrom) {
			l.MessagesFrom, first = d.AckedSeq, false
		}
	}
	slices.SortFunc(l.Messages, func(a, b userlog.Message) int { return int(a.Entry.Seq - b.Entry.Seq) })
	l.Messages = slices.DeleteFunc(l.Messages, func(x userlog.Message) bool { return x.Entry.Seq <= l.MessagesFrom })
	if n := len(l.Messages); n > loadMessages {
		l.Messages = l.Messages[n-loadMessages:]
		l.MessagesFrom = l.Messages[0].Entry.Seq - 1
	}
	return l, nil
}

// Row implements actor.LogStore.
func (m *Memory) Row(_ context.Context, u userlog.UserID, key userlog.RowKey) (body proto.Message, err error) {
	err = m.call("row", func(now time.Time) (err error) {
		if r, ok := m.user(u).get(key, now); ok {
			body, err = decode(key, r)
		}
		return err
	})
	return body, err
}

// Messages implements actor.LogStore.
func (m *Memory) Messages(_ context.Context, u userlog.UserID, after, upTo int64, limit int) (list []*chatv1.LogEntry, err error) {
	err = m.call("messages", func(time.Time) error {
		for _, e := range m.entries(u) {
			if e.Seq > after && e.Seq <= upTo && len(list) < limit {
				list = append(list, e)
			}
		}
		return nil
	})
	return list, err
}

func (m *Memory) entries(u userlog.UserID) (list []*chatv1.LogEntry) {
	p := m.user(u)
	keys := slices.SortedFunc(maps.Keys(p.rows), func(a, b userlog.RowKey) int { return strings.Compare(a.Sort, b.Sort) })
	for _, key := range keys {
		if r, ok := p.get(key, m.now()); ok && key.Kind == userlog.KindMessage {
			body, err := decode(key, r)
			if err != nil {
				panic(err)
			}
			list = append(list, body.(*chatv1.LogEntry))
		}
	}
	return list
}

// Write implements actor.LogStore.
func (m *Memory) Write(_ context.Context, u userlog.UserID, epoch int64, b *userlog.Batch) error {
	return m.call("write", func(now time.Time) error {
		p := m.user(u)
		if !p.owned || p.static.OwnerEpoch != epoch || p.static.Rev != b.FromRev {
			return actor.ErrConflict
		}
		for _, r := range b.Puts {
			if _, exists := p.get(r.RowKey, now); r.OnlyIfNew && exists {
				return actor.ErrConflict
			}
		}
		p.static = b.Static
		p.static.OwnerEpoch, p.static.Rev = epoch, b.ToRev
		if b.Static.Deleted {
			clear(p.rows)
			return nil
		}
		for _, r := range b.Puts {
			body, err := proto.Marshal(r.Body)
			if err != nil {
				return fmt.Errorf("encode: %w", err)
			}
			saved := row{body: body}
			if r.TTL > 0 {
				saved.expires = now.Add(r.TTL)
			}
			p.rows[r.RowKey] = saved
		}
		for _, key := range b.Deletes {
			delete(p.rows, key)
		}
		if b.DeleteMessagesUpTo > 0 {
			last := userlog.SeqKey(b.DeleteMessagesUpTo)
			maps.DeleteFunc(p.rows, func(k userlog.RowKey, _ row) bool { return k.Kind == userlog.KindMessage && k.Sort <= last })
		}
		return nil
	})
}

// PutHint implements actor.HintStore.
func (m *Memory) PutHint(_ context.Context, u userlog.UserID, epoch int64) error {
	return m.call("put_hint", func(time.Time) error { m.hints[hint{u, epoch}] = true; return nil })
}

// DeleteHints implements actor.HintStore.
func (m *Memory) DeleteHints(_ context.Context, u userlog.UserID, epoch int64) error {
	return m.call("delete_hints", func(time.Time) error {
		maps.DeleteFunc(m.hints, func(h hint, _ bool) bool { return h.user == u && h.epoch <= epoch })
		return nil
	})
}

// Hinted implements shard.Hints.
func (m *Memory) Hinted(_ context.Context, slot shardroute.Slot, f func(userlog.UserID)) error {
	users := map[userlog.UserID]bool{}
	err := m.call("hints", func(time.Time) error {
		for h := range m.hints {
			if shardroute.SlotOf(uuid.UUID(h.user)) == slot {
				users[h.user] = true
			}
		}
		return nil
	})
	for u := range users {
		f(u)
	}
	return err
}

// Entries returns all messages of a user, without calling Around.
func (m *Memory) Entries(u userlog.UserID) []*chatv1.LogEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.entries(u)
}

// Rows returns the number of rows of a kind.
func (m *Memory) Rows(u userlog.UserID, kind userlog.Kind) (n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.user(u)
	for key := range p.rows {
		if _, ok := p.get(key, m.now()); ok && key.Kind == kind {
			n++
		}
	}
	return n
}

// Static returns the columns that a user has once.
func (m *Memory) Static(u userlog.UserID) userlog.Static {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.user(u).static
}

// Hints returns the number of hints for a user.
func (m *Memory) Hints(u userlog.UserID) (n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for h := range m.hints {
		if h.user == u {
			n++
		}
	}
	return n
}
