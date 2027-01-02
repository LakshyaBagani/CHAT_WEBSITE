package bkstore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore/bkpb"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const (
	// The newest messages are loaded into memory, up to one of these limits.
	loadMessages = 1000
	loadBytes    = 1 << 20

	fetchTries = 4  // one of them is the wait for the turn
	fetchMost  = 32 // entries in one call
)

var (
	_ actor.LogStore   = (*Range)(nil)
	_ actor.PlainStore = (*Range)(nil)
	_ actor.HintStore  = (*Range)(nil)
)

func (p *planned) row(kind userlog.Kind, key string, body proto.Message) (*bkpb.Row, error) {
	data, name, own, err := encode(body)
	if err != nil {
		return nil, err
	}
	row := &bkpb.Row{Kind: string(kind), Key: key, Body: data}
	if own != nil {
		if p.mine == nil {
			p.mine = map[contentKey][]byte{}
		}
		p.mine[name], row.Content = own, name[:]
	}
	return row, nil
}

// expires returns when a row goes. A message never stays longer than the
// retention after it was accepted, however often it is written again.
func (r *Range) expires(now int64, ttl time.Duration, body proto.Message) int64 {
	at := int64(0)
	if ttl > 0 {
		at = now + ttl.Milliseconds()
	}
	if m := messageOf(body); m != nil && r.o.Retention > 0 {
		last := now + r.o.Retention.Milliseconds()
		if m.SavedAtMs > 0 {
			last = min(last, m.SavedAtMs+r.o.Retention.Milliseconds())
		}
		if at == 0 || last < at {
			at = max(last, 1) // 0 would mean never
		}
	}
	return at
}

// ---- actor.LogStore

// Claim implements actor.LogStore. It always writes: that proves that nobody else
// has taken over.
func (r *Range) Claim(ctx context.Context, id userlog.UserID, epoch int64, o actor.ClaimOptions) (userlog.Claimed, error) {
	var c userlog.Claimed
	err := r.change(ctx, epoch, id, "claim", func(s *state, u *user) (*planned, error) {
		c = userlog.Claimed{Static: u.static, LastSeq: u.static.LogSeq}
		if u.owned && u.static.OwnerEpoch > epoch {
			return nil, actor.ErrNewerMaster
		}
		c.OwnerEpoch = epoch
		c.LogSeq += o.Reserve
		return &planned{proto: &bkpb.Change{Kind: &bkpb.Change_Claim{Claim: &bkpb.Claim{Epoch: epoch, Reserve: o.Reserve}}}}, nil
	})
	return c, err
}

// Write implements actor.LogStore.
func (r *Range) Write(ctx context.Context, id userlog.UserID, epoch int64, b *userlog.Batch) error {
	st := b.Static
	st.OwnerEpoch, st.Rev = epoch, b.ToRev
	w := &bkpb.Write{Static: toStatic(st), DeleteMessagesTo: b.DeleteMessagesUpTo}
	p := &planned{proto: &bkpb.Change{Kind: &bkpb.Change_Write{Write: w}}}
	if !st.Deleted {
		for _, put := range b.Puts {
			row, err := p.row(put.Kind, put.Sort, put.Body)
			if err != nil {
				return err
			}
			w.Puts = append(w.Puts, row)
		}
		for _, key := range b.Deletes {
			w.Deletes = append(w.Deletes, &bkpb.Row{Kind: string(key.Kind), Key: key.Sort})
		}
	}
	accept := func(there map[userlog.RowKey]*row, at moment) error {
		return r.change(ctx, epoch, id, "write", func(s *state, u *user) (*planned, error) {
			if at.term != nil && (r.term != at.term || u.version != at.version) {
				return nil, errMoved
			}
			if !u.owned || u.static.OwnerEpoch != epoch || u.static.Rev != b.FromRev || b.FromLogSeq > 0 && u.static.LogSeq != b.FromLogSeq {
				return nil, actor.ErrConflict
			}
			for i, row := range w.Puts {
				if b.Puts[i].OnlyIfNew {
					old := there[b.Puts[i].RowKey]
					if s.disk == nil {
						old = s.get(u, b.Puts[i].Kind, row.Key)
					}
					if old != nil && !s.over(old.expires) {
						return nil, actor.ErrConflict
					}
				}
				row.ExpiresMs = r.expires(s.clock, b.Puts[i].TTL, b.Puts[i].Body)
			}
			return p, nil
		})
	}
	err := errMoved
	for errors.Is(err, errMoved) {
		there, at, lookErr := r.known(ctx, epoch, id, b)
		if err = lookErr; err == nil {
			err = accept(there, at)
		}
	}
	switch {
	case err == nil || errors.Is(err, actor.ErrConflict) && !errors.Is(err, actor.ErrUnknown):
		return err
	case errors.Is(err, actor.ErrNewerMaster):
		return actor.ErrConflict // of another server, which leads all users now
	case errors.Is(err, actor.ErrUnknown):
		return err
	}
	return fmt.Errorf("bookkeeper: write: %w: %w", actor.ErrUnknown, err)
}

// found is a row that a read has found, with its content if that is in memory.
type found struct {
	kind    userlog.Kind
	key     string
	row     *row
	data    []byte
	expires time.Duration // from now
}

// fetch gets the contents that are not in memory from BookKeeper. Only a few calls
// do so at a time: after a restart all users come at once, and entries of 64 KB for
// each of them would fill the memory of the bridge.
func (r *Range) fetch(ctx context.Context, rows []*found) error {
	hits, misses, mayRead := 0, 0, false
	for try := 0; ; try++ {
		wanted := map[LedgerID]map[int64][]*found{}
		r.mu.Lock()
		for _, f := range rows {
			if x := f.row.content; x != nil && f.data == nil {
				if r.o.Index != nil && r.term != nil { // the row is a copy, so its content is another one
					if held := r.term.st.contents[x.key]; held != nil && held.data != nil {
						f.data = held.data
						r.term.st.cache.use(held, held.place != nil)
						hits++
						continue
					}
				}
				if f.data = x.data; f.data != nil {
					continue
				}
				if wanted[x.at.ledger] == nil {
					wanted[x.at.ledger] = map[int64][]*found{}
				}
				wanted[x.at.ledger][x.at.entry] = append(wanted[x.at.ledger][x.at.entry], f)
				misses++
			} else if x != nil {
				hits++
			}
		}
		r.mu.Unlock()
		if try == 0 {
			r.o.Metrics.cache.WithLabelValues("hit").Add(float64(hits))
			r.o.Metrics.cache.WithLabelValues("miss").Add(float64(misses))
		}
		if len(wanted) == 0 {
			return nil
		}
		if !mayRead {
			select {
			case r.reads <- struct{}{}:
			case <-ctx.Done():
				return fmt.Errorf("bookkeeper: wait to read: %w", ctx.Err())
			}
			defer func() { <-r.reads }()
			mayRead = true
			continue // others may have read the same meanwhile
		}
		for l, entries := range wanted {
			for part := range slices.Chunk(slices.Sorted(maps.Keys(entries)), fetchMost) {
				data, err := r.ledgers.Fetch(ctx, l, part)
				if errors.Is(err, ErrNotThere) && try < fetchTries {
					break // it has moved: look again where it is
				}
				if err != nil {
					return err
				}
				for i, e := range part {
					if err := r.unpack(data[i], entries[e]); err != nil {
						return fmt.Errorf("entry %d of ledger %d: %w", e, l, err)
					}
				}
			}
		}
		if try > fetchTries {
			return fmt.Errorf("bookkeeper: %d contents cannot be found", len(wanted))
		}
	}
}

var onlyKnown = proto.UnmarshalOptions{DiscardUnknown: true}

// unpack takes the contents that rows want out of an entry.
func (r *Range) unpack(entry []byte, rows []*found) error {
	list := &bkpb.Contents{}
	if err := onlyKnown.Unmarshal(entry, list); err != nil {
		return fmt.Errorf("%w: %w", errCorrupt, err)
	}
	byKey := make(map[contentKey][]byte, len(list.Contents))
	for _, c := range list.Contents {
		if len(c.Key) == len(contentKey{}) {
			byKey[contentKey(c.Key)] = c.Data
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, f := range rows {
		x := f.row.content
		data := byKey[x.key]
		if data == nil {
			return fmt.Errorf("%w: a content is not where it should be", errCorrupt)
		}
		f.data = slices.Clone(data) // without the rest of the entry
		if r.o.Index != nil {
			if r.term != nil && r.term.st.contents[x.key] == nil {
				held := *x
				held.data = f.data
				r.term.st.contents[x.key] = &held
				r.term.st.cache.use(&held, true)
			}
			continue
		}
		if x.refs > 0 && x.data == nil && r.term != nil && r.term.st.contents[x.key] == x {
			x.data = f.data
			r.term.st.cache.use(x, true)
		}
	}
	return nil
}

// Load implements actor.LogStore.
func (r *Range) Load(ctx context.Context, id userlog.UserID) (userlog.Loaded, error) {
	l := userlog.Loaded{Hidden: map[string]*chatv1.HiddenRow{}, Tasks: map[string]*chatv1.TaskRow{}}
	var messages, tasks []*found
	err := r.view(ctx, "load", id, func(p *person) (err error) {
		var everybodyHas int64
		if l.Devices, everybodyHas, err = p.devices(); err != nil {
			return err
		}
		err = p.each(userlog.KindHidden, "", "", false, func(key string, row *row) (_ bool, err error) {
			l.Hidden[key], err = decode[*chatv1.HiddenRow](userlog.KindHidden, row.body, nil)
			return true, err
		})
		if err != nil {
			return err
		}
		err = p.each(userlog.KindTask, "", "", false, func(key string, row *row) (bool, error) {
			tasks = append(tasks, p.find(userlog.KindTask, key, row))
			return true, nil
		})
		if err != nil {
			return err
		}
		first := true
		for _, d := range l.Devices {
			if d.State != chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED && (first || d.AckedSeq < l.MessagesFrom) {
				l.MessagesFrom, first = d.AckedSeq, false
			}
		}
		if r.o.Index != nil {
			l.MessagesFrom = max(l.MessagesFrom, everybodyHas)
		}
		size := 0
		err = p.each(userlog.KindMessage, userlog.SeqKey(max(l.MessagesFrom, 0)), "", true, func(key string, row *row) (bool, error) {
			if size += row.size(); len(messages) >= loadMessages || size > loadBytes && len(messages) > 0 {
				l.MessagesFrom = seqOf(messages[len(messages)-1].key) - 1
				return false, nil
			}
			messages = append(messages, p.find(userlog.KindMessage, key, row))
			return true, nil
		})
		slices.Reverse(messages)
		return err
	})
	if err != nil {
		return l, err
	}
	if err := r.fetch(ctx, slices.Concat(messages, tasks)); err != nil {
		return l, err
	}
	for _, f := range tasks {
		if l.Tasks[f.key], err = decode[*chatv1.TaskRow](f.kind, f.row.body, f.data); err != nil {
			return l, err
		}
	}
	l.Messages, err = entriesOf(messages)
	return l, err
}

func entriesOf(rows []*found) ([]userlog.Message, error) {
	var list []userlog.Message
	for _, f := range rows {
		e, err := decode[*chatv1.LogEntry](f.kind, f.row.body, f.data)
		if err != nil {
			return nil, err
		}
		list = append(list, userlog.Message{Entry: e, TTL: f.expires})
	}
	return list, nil
}

// Row implements actor.LogStore.
func (r *Range) Row(ctx context.Context, id userlog.UserID, key userlog.RowKey) (proto.Message, error) {
	var f *found
	err := r.view(ctx, "row", id, func(p *person) error {
		row, err := p.get(key.Kind, key.Sort)
		if row != nil {
			f = p.find(key.Kind, key.Sort, row)
		}
		return err
	})
	if err != nil || f == nil {
		return nil, err
	}
	if err := r.fetch(ctx, []*found{f}); err != nil {
		return nil, err
	}
	return decode[proto.Message](f.kind, f.row.body, f.data)
}

// Messages implements actor.LogStore.
func (r *Range) Messages(ctx context.Context, id userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	return r.list(ctx, "messages", id, userlog.KindMessage, after, upTo, limit)
}

func (r *Range) list(ctx context.Context, operation string, id userlog.UserID, kind userlog.Kind, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	var rows []*found
	if upTo <= after || limit <= 0 {
		return nil, nil
	}
	err := r.view(ctx, operation, id, func(p *person) error {
		return p.each(kind, userlog.SeqKey(max(after, 0)), userlog.SeqKey(upTo), false, func(key string, row *row) (bool, error) {
			rows = append(rows, p.find(kind, key, row))
			return len(rows) < limit, nil
		})
	})
	if err != nil {
		return nil, err
	}
	if err := r.fetch(ctx, rows); err != nil {
		return nil, err
	}
	messages, err := entriesOf(rows)
	var list []*chatv1.LogEntry
	for _, m := range messages {
		list = append(list, m.Entry)
	}
	return list, err
}

// ---- actor.PlainStore

// LoadPlain implements actor.PlainStore.
func (r *Range) LoadPlain(ctx context.Context, id userlog.UserID) (userlog.PlainRows, error) {
	rows := userlog.PlainRows{Tasks: map[string]*chatv1.TaskRow{}, Finished: map[userlog.Work]int64{}, Confirmed: map[string]int64{}}
	var entries, tasks []*found
	err := r.view(ctx, "load_plain", id, func(p *person) error {
		for work, n := range p.finished {
			rows.Finished[userlog.Work(work)] = n.value
		}
		for device, n := range p.confirmed {
			if n.expires == 0 || n.expires > p.clock {
				rows.Confirmed[device] = n.value
			}
		}
		err := p.each(kindPlainTask, "", "", false, func(key string, row *row) (bool, error) {
			tasks = append(tasks, p.find(kindPlainTask, key, row))
			return true, nil
		})
		if err != nil {
			return err
		}
		everybodyHas := int64(0)
		if r.o.Index != nil {
			if _, everybodyHas, err = p.devices(); err != nil {
				return err
			}
		}
		size := 0
		err = p.each(kindEntry, "", "", true, func(key string, row *row) (bool, error) {
			if seq := seqOf(key); seq <= everybodyHas { // every device has it, and it is settled
				rows.EntriesFrom = seq
				return false, nil
			}
			if len(entries) >= loadMessages || size >= loadBytes {
				e, err := decode[*chatv1.LogEntry](kindEntry, row.body, nil)
				if err != nil {
					return false, err
				}
				if !userlog.MustLoad(e, rows.Finished[userlog.WorkIDs]) {
					rows.EntriesFrom = e.Seq
					return false, nil
				}
			}
			entries = append(entries, p.find(kindEntry, key, row))
			size += row.size()
			return true, nil
		})
		slices.Reverse(entries)
		return err
	})
	if err != nil {
		return rows, err
	}
	if err := r.fetch(ctx, slices.Concat(entries, tasks)); err != nil {
		return rows, err
	}
	for _, f := range tasks {
		if rows.Tasks[f.key], err = decode[*chatv1.TaskRow](f.kind, f.row.body, f.data); err != nil {
			return rows, err
		}
	}
	rows.Entries, err = entriesOf(entries)
	return rows, err
}

// Entries implements actor.PlainStore.
func (r *Range) Entries(ctx context.Context, id userlog.UserID, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	return r.list(ctx, "entries", id, kindEntry, after, upTo, limit)
}

// IDs implements actor.PlainStore.
func (r *Range) IDs(ctx context.Context, id userlog.UserID, ids []string) (map[string]*chatv1.IdRow, error) {
	known := map[string]*chatv1.IdRow{}
	err := r.view(ctx, "ids", id, func(p *person) error {
		for _, name := range ids {
			row, err := p.get(userlog.KindID, name)
			if row == nil && err == nil {
				row, err = p.get(kindPlainID, name)
			}
			if err != nil {
				return err
			}
			if row == nil {
				continue
			}
			if known[name], err = decode[*chatv1.IdRow](userlog.KindID, row.body, nil); err != nil {
				return err
			}
		}
		return nil
	})
	return known, err
}

// WritePlain implements actor.PlainStore, with what actor.Deps.Proves asks for.
// Another server that takes over fences the ledgers first, so this one cannot save
// anything more; a new master on this server claims the user before it reads him.
func (r *Range) WritePlain(ctx context.Context, id userlog.UserID, w userlog.PlainWrite) error {
	now := r.o.Now()
	out := &bkpb.Plain{DeleteEntriesTo: w.DeleteEntriesTo, DeleteTasksTo: w.DeleteTasksTo, DeleteMessagesTo: w.DeleteMessagesTo, DeleteLogTasksTo: w.DeleteLogTasksTo}
	p := &planned{proto: &bkpb.Change{Kind: &bkpb.Change_Plain{Plain: out}}}
	put := func(kind userlog.Kind, key string, body proto.Message, ttl time.Duration) error {
		row, err := p.row(kind, key, body)
		if err == nil {
			row.ExpiresMs = r.expires(now.UnixMilli(), ttl, body)
			out.Puts = append(out.Puts, row)
		}
		return err
	}
	for _, e := range w.Entries {
		ttl := userlog.EntryTTL(e, now)
		if ttl <= 0 || r.o.Retention > 0 && r.expires(now.UnixMilli(), ttl, e) <= now.UnixMilli() {
			return fmt.Errorf("entry %d: %w", e.Seq, actor.ErrExpired)
		}
		if err := put(kindEntry, userlog.SeqKey(e.Seq), e, ttl); err != nil {
			return err
		}
	}
	for _, t := range w.Tasks {
		if err := put(kindPlainTask, t.Key, t.Row, 0); err != nil {
			return err
		}
	}
	for _, i := range w.IDs {
		if err := put(kindPlainID, i.ID, i.Row, userlog.IDTTL); err != nil {
			return err
		}
	}
	for work, n := range w.Finished {
		out.Finished = append(out.Finished, &bkpb.Plain_Number{Key: string(work), Value: n})
	}
	for device, seq := range w.Confirmed {
		out.Confirmed = append(out.Confirmed, &bkpb.Plain_Number{Key: device, Value: seq, ExpiresMs: now.Add(userlog.ProgressTTL).UnixMilli()})
	}
	for _, g := range w.Burnt {
		out.Burnt = append(out.Burnt, &bkpb.Plain_Gap{After: g.After, Before: g.Before})
	}
	return r.change(ctx, 0, id, "write_plain", func(_ *state, u *user) (*planned, error) {
		if u.owned && w.Owner != 0 && u.static.OwnerEpoch > w.Owner {
			return nil, actor.ErrNewerMaster
		}
		return p, nil
	})
}

// DropPlain implements actor.PlainStore.
func (r *Range) DropPlain(ctx context.Context, id userlog.UserID) error {
	return r.change(ctx, 0, id, "drop_plain", func(*state, *user) (*planned, error) {
		return &planned{proto: &bkpb.Change{Kind: &bkpb.Change_Drop{Drop: true}}}, nil
	})
}

// ---- actor.HintStore

// PutHint implements actor.HintStore.
func (r *Range) PutHint(ctx context.Context, id userlog.UserID, epoch int64) error {
	return r.change(ctx, 0, id, "put_hint", func(_ *state, u *user) (*planned, error) {
		if u.hints[epoch] {
			return nil, nil
		}
		return &planned{proto: &bkpb.Change{Kind: &bkpb.Change_Hint{Hint: epoch}}}, nil
	})
}

// DeleteHints implements actor.HintStore.
func (r *Range) DeleteHints(ctx context.Context, id userlog.UserID, epoch int64) error {
	return r.change(ctx, 0, id, "delete_hints", func(_ *state, u *user) (*planned, error) {
		for e := range u.hints {
			if e <= epoch {
				return &planned{proto: &bkpb.Change{Kind: &bkpb.Change_Unhint{Unhint: epoch}}}, nil
			}
		}
		return nil, nil
	})
}

// Hinted calls f for each user of a slot that may have unfinished tasks. epoch is the
// number of the master that asks. Nothing else tells an old state from the present one:
// unlike an actor, a sweep does not write before it reads.
func (r *Range) Hinted(ctx context.Context, slot shardroute.Slot, epoch int64, f func(userlog.UserID)) error {
	t, err := r.open(ctx, epoch)
	if err != nil {
		return err
	}
	r.mu.Lock()
	users, err := slices.Collect(maps.Keys(t.st.hinted[slot])), t.err
	r.mu.Unlock()
	if err != nil {
		return err
	}
	for _, u := range users {
		f(u)
	}
	return nil
}
