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

const (
	loadMessages = 1000
	loadBytes    = 1 << 20
)

// Memory behaves like the tables in Cassandra.
type Memory struct {
	now func() time.Time

	// Around, if set before use, runs instead of each call. do is the call
	// itself: a test can skip it, run it later, or hide its result.
	Around func(operation string, do func() error) error
	// Applied, if set before use, hears of each batch that is saved, also of one
	// that comes late. It must not use the store.
	Applied func(u userlog.UserID, b *userlog.Batch)
	// Between, if set before use, runs in the middle of a call that reads twice in
	// Cassandra (load_plain): something can be written there.
	Between func(operation string)

	mu    sync.Mutex
	users map[userlog.UserID]*partition
	plain map[userlog.UserID]*plain
	hints map[hint]int64 // the number of the last call that wrote it
	ends  map[hint]int64 // and of the last one that deleted it and those with a lower epoch
	calls int64          // to write or delete hints
}

// partition is one user's part of user_log.
type partition struct {
	owned   bool
	static  userlog.Static
	rows    map[userlog.RowKey]row
	deletes map[userlog.Kind][]deletion[string] // those without a condition
}

type row struct {
	body    []byte
	at      int64     // the timestamp of the write
	expires time.Time // zero: never
}

type hint struct {
	user  userlog.UserID
	epoch int64
}

// NewMemory makes an empty store.
func NewMemory(now func() time.Time) *Memory {
	return &Memory{now: now, users: map[userlog.UserID]*partition{}, plain: map[userlog.UserID]*plain{}, hints: map[hint]int64{}, ends: map[hint]int64{}}
}

// call does the steps one after the other. Nothing can happen during a step.
func (m *Memory) call(operation string, steps ...func(now time.Time) error) error {
	do := func() error {
		for i, step := range steps {
			if i > 0 && m.Between != nil {
				m.Between(operation)
			}
			if err := m.locked(step); err != nil {
				return err
			}
		}
		return nil
	}
	if m.Around != nil {
		return m.Around(operation, do)
	}
	return do()
}

func (m *Memory) locked(do func(now time.Time) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return do(m.now())
}

func (m *Memory) user(u userlog.UserID) *partition {
	if m.users[u] == nil {
		m.users[u] = &partition{rows: map[userlog.RowKey]row{}, deletes: map[userlog.Kind][]deletion[string]{}}
	}
	return m.users[u]
}

func (p *partition) get(key userlog.RowKey, now time.Time) (row, bool) {
	r, ok := p.rows[key]
	return r, ok && (r.expires.IsZero() || now.Before(r.expires)) && !hidden(p.deletes[key.Kind], key.Sort, r.at)
}

// Claim implements actor.LogStore.
func (m *Memory) Claim(_ context.Context, u userlog.UserID, epoch int64, o actor.ClaimOptions) (userlog.Claimed, error) {
	var c userlog.Claimed
	err := m.call("claim", func(time.Time) error {
		p := m.user(u)
		if p.static.OwnerEpoch > epoch {
			return actor.ErrNewerMaster
		}
		last := p.static.LogSeq
		p.owned, p.static.OwnerEpoch = true, epoch
		p.static.LogSeq += o.Reserve
		c = userlog.Claimed{Static: p.static, LastSeq: last}
		return nil
	})
	m.mu.Lock() // a test can run the call later
	defer m.mu.Unlock()
	return c, err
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
	from := len(l.Messages)
	for size := 0; from > 0 && len(l.Messages)-from < loadMessages; from-- {
		size += len(p.rows[userlog.RowKey{Kind: userlog.KindMessage, Sort: userlog.SeqKey(l.Messages[from-1].Entry.Seq)}].body)
		if size > loadBytes && from < len(l.Messages) {
			break
		}
	}
	if from > 0 {
		l.Messages = l.Messages[from:]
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
		if b.FromLogSeq > 0 && p.static.LogSeq != b.FromLogSeq {
			return actor.ErrConflict
		}
		for _, r := range b.Puts {
			if _, exists := p.get(r.RowKey, now); r.OnlyIfNew && exists {
				return actor.ErrConflict
			}
		}
		if m.Applied != nil {
			m.Applied(u, b)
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
			saved := row{body: body, at: now.UnixMicro()}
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

// Hints have the time of the call as their timestamp. So a call that arrives late
// changes nothing that a later one has done. Here a number stands for the time.
func (m *Memory) hintCall() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	return m.calls
}

func (m *Memory) hinted(h hint) bool {
	for end, call := range m.ends {
		if end.user == h.user && end.epoch >= h.epoch && call > m.hints[h] {
			return false
		}
	}
	return m.hints[h] > 0
}

// PutHint implements actor.HintStore.
func (m *Memory) PutHint(_ context.Context, u userlog.UserID, epoch int64) error {
	n, h := m.hintCall(), hint{u, epoch}
	return m.call("put_hint", func(time.Time) error { m.hints[h] = max(m.hints[h], n); return nil })
}

// DeleteHints implements actor.HintStore.
func (m *Memory) DeleteHints(_ context.Context, u userlog.UserID, epoch int64) error {
	n, h := m.hintCall(), hint{u, epoch}
	return m.call("delete_hints", func(time.Time) error { m.ends[h] = max(m.ends[h], n); return nil })
}

// HasHint implements actor.HintReader.
func (m *Memory) HasHint(_ context.Context, u userlog.UserID) (found bool, err error) {
	err = m.call("has_hint", func(time.Time) error {
		found = false
		for h := range m.hints {
			found = found || h.user == u && m.hinted(h)
		}
		return nil
	})
	return found, err
}

// Hinted implements shard.Hints.
func (m *Memory) Hinted(_ context.Context, slot shardroute.Slot, f func(userlog.UserID)) error {
	users := map[userlog.UserID]bool{}
	err := m.call("hints", func(time.Time) error {
		for h := range m.hints {
			if shardroute.SlotOf(uuid.UUID(h.user)) == slot && m.hinted(h) {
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

// InLog returns all messages in user_log, without calling Around.
func (m *Memory) InLog(u userlog.UserID) []*chatv1.LogEntry {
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
		if h.user == u && m.hinted(h) {
			n++
		}
	}
	return n
}
