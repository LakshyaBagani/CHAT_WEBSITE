package bkstore

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// person is what a range has of one user at one moment.
type person struct {
	*user // without its rows, which only the source knows
	id    userlog.UserID
	clock int64
	rows  source
}

// source finds rows. Those whose time is over are still in it.
type source interface {
	get(id userlog.UserID, kind userlog.Kind, key string) (*row, error)
	// each calls f for the rows of a kind whose keys are above one and up to another
	// one, in order or from the end, until f does not want more. An empty key has no
	// meaning at the end, and at the start everything is above it.
	each(id userlog.UserID, kind userlog.Kind, above, upTo string, backward bool, f func(key string, r *row) (more bool, err error)) error
}

func (p *person) over(r *row) bool { return r.expires != 0 && r.expires <= p.clock }

// get returns a row whose time is not over, or nil.
func (p *person) get(kind userlog.Kind, key string) (*row, error) {
	r, err := p.rows.get(p.id, kind, key)
	if err != nil || r == nil || p.over(r) {
		return nil, err
	}
	return r, nil
}

func (p *person) each(kind userlog.Kind, above, upTo string, backward bool, f func(key string, r *row) (more bool, err error)) error {
	return p.rows.each(p.id, kind, above, upTo, backward, func(key string, r *row) (bool, error) {
		if p.over(r) {
			return true, nil
		}
		return f(key, r)
	})
}

// find notes a row that somebody wants, with its content if that is in memory.
func (p *person) find(kind userlog.Kind, key string, r *row) *found {
	f := &found{kind: kind, key: key, row: r}
	if memory, ok := p.rows.(inMemory); ok && r.content != nil {
		if f.data = r.content.data; f.data != nil {
			memory.cache.use(r.content, r.content.place != nil)
		}
	}
	if r.expires != 0 {
		f.expires = time.Duration(r.expires-p.clock) * time.Millisecond
	}
	return f
}

// devices returns what the devices of the user have confirmed, and the seq that all of
// them have, as far as it is saved: nothing up to it is needed for them.
func (p *person) devices() (rows map[string]*chatv1.DeviceRow, everybodyHas int64, err error) {
	rows, lowest := map[string]*chatv1.DeviceRow{}, int64(math.MaxInt64)
	err = p.each(userlog.KindDevice, "", "", false, func(key string, r *row) (bool, error) {
		d, err := decode[*chatv1.DeviceRow](userlog.KindDevice, r.body, nil)
		rows[key] = d
		if err == nil && d.State != chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED {
			has := d.AckedSeq
			if n, ok := p.confirmed[key]; ok && (n.expires == 0 || n.expires > p.clock) {
				has = max(has, n.value)
			}
			lowest = min(lowest, has)
		}
		return true, err
	})
	if lowest == math.MaxInt64 {
		lowest = 0
	}
	// Above this number only the reader can tell which entries count, so it needs all.
	return rows, min(lowest, p.finished[string(userlog.WorkIDs)].value), err
}

// view calls f with what a user has. Nothing in it can still get lost.
func (r *Range) view(ctx context.Context, operation string, id userlog.UserID, f func(*person) error) (err error) {
	if r.o.Index == nil {
		return r.change(ctx, 0, id, operation, func(s *state, u *user) (*planned, error) {
			return nil, f(&person{user: u, id: id, clock: s.clock, rows: inMemory{s}})
		})
	}
	started := time.Now()
	defer func() { r.o.Metrics.call(operation, time.Since(started), err) }()
	p, _, err := r.settled(ctx, 0, id)
	if err != nil {
		return err
	}
	defer p.rows.(*rowView).close()
	return f(p)
}

// moment says when something was seen: in which term, and after which change of the user.
type moment struct {
	term    *term
	version int64
}

// settled waits until nothing of a user is on its way, and returns what the user has
// then. The caller closes its rows.
func (r *Range) settled(ctx context.Context, epoch int64, id userlog.UserID) (*person, moment, error) {
	t, err := r.open(ctx, epoch)
	if err != nil {
		return nil, moment{}, err
	}
	for {
		p, at, wait, err := r.look1(t, id)
		if err != nil || wait == nil {
			return p, at, err
		}
		if err := t.wait(ctx, wait); err != nil {
			return nil, moment{}, err
		}
	}
}

// look1 returns what a user has now, or the change that must be saved before.
func (r *Range) look1(t *term, id userlog.UserID) (*person, moment, *change, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.err != nil {
		return nil, moment{}, nil, t.err
	}
	t.st.tick(r.now())
	u := t.st.users[id]
	if u == nil {
		u = &user{}
	}
	if u.last != nil {
		return nil, moment{}, u.last, nil
	}
	rows, err := t.st.disk.view()
	if err != nil {
		return nil, moment{}, nil, err
	}
	seen := &user{static: u.static, finished: maps.Clone(u.finished), confirmed: maps.Clone(u.confirmed)}
	return &person{user: seen, id: id, clock: t.st.clock, rows: rows}, moment{t, u.version}, nil, nil
}

// ---- rows in memory

// inMemory reads a state whose mutex the caller holds.
type inMemory struct{ *state }

func (m inMemory) get(id userlog.UserID, kind userlog.Kind, key string) (*row, error) {
	if u := m.users[id]; u != nil {
		return u.rows[kind][key], nil
	}
	return nil, nil
}

func (m inMemory) each(id userlog.UserID, kind userlog.Kind, above, upTo string, backward bool, f func(string, *row) (bool, error)) error {
	u := m.users[id]
	if u == nil {
		return nil
	}
	var keys []string
	for key := range u.rows[kind] {
		if key > above && (upTo == "" || key <= upTo) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	if backward {
		slices.Reverse(keys)
	}
	for _, key := range keys {
		if more, err := f(key, u.rows[kind][key]); err != nil || !more {
			return err
		}
	}
	return nil
}

// ---- rows on the disk

func (v *rowView) each(id userlog.UserID, kind userlog.Kind, above, upTo string, backward bool, f func(string, *row) (bool, error)) error {
	first, err := v.t.key(id, kind, "")
	if err != nil {
		return err
	}
	from, to := first, after(first)
	if above != "" {
		from = append(slices.Clone(first), above...)
		from = append(from, 0)
	}
	if upTo != "" {
		to = append(append(slices.Clone(first), upTo...), 0)
	}
	if strings.Compare(string(from), string(to)) >= 0 {
		return nil
	}
	return v.walk(from, to, backward, func(_ userlog.UserID, _ userlog.Kind, key string, r *row) (bool, error) { return f(key, r) })
}

// ---- a condition on rows

// errMoved means that the user has changed since the rows were looked up.
var errMoved = errors.New("bookkeeper: the user has changed meanwhile")

// known looks which of the new rows of a batch are there already. With rows in memory
// that is only possible while the change is accepted, so it returns nothing then.
func (r *Range) known(ctx context.Context, epoch int64, id userlog.UserID, b *userlog.Batch) (there map[userlog.RowKey]*row, at moment, err error) {
	if r.o.Index == nil || !slices.ContainsFunc(b.Puts, func(p userlog.Row) bool { return p.OnlyIfNew }) {
		return nil, moment{}, nil
	}
	p, at, err := r.settled(ctx, epoch, id)
	if err != nil {
		return nil, at, err
	}
	defer p.rows.(*rowView).close()
	there = map[userlog.RowKey]*row{}
	for _, put := range b.Puts {
		if put.OnlyIfNew {
			row, err := p.get(put.Kind, put.Sort)
			if err != nil {
				return nil, at, err
			}
			if row != nil {
				there[put.RowKey] = row
			}
		}
	}
	return there, at, nil
}
