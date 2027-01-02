package bkstore

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore/bkpb"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// View is a copy of a range as it is in BookKeeper. It is for tests: whoever
// makes it does not become the owner, and it does not trust the owner's memory.
type View struct{ st *state }

// Look reads a range from its ledgers without fencing anything. Of a ledger that is being
// written only the bridge of its writer knows what is saved, so it needs all bridges.
func Look(ctx context.Context, bridges []*Bridge, namespace, name string) (*View, error) {
	r := New(bridges[0], Options{Namespace: namespace, Name: name})
	defer r.Close()
	for try := 0; ; try++ {
		v, err := r.look(ctx, bridges)
		if !errors.Is(err, ErrNotThere) || try == 5 { // a checkpoint has replaced the ledgers meanwhile
			return v, err
		}
	}
}

func (r *Range) look(ctx context.Context, bridges []*Bridge) (*View, error) {
	m, version, err := r.anyManifest(ctx)
	if err != nil {
		return nil, err
	}
	v := &View{st: newState(r.o.CacheBytes, nil)}
	if version < 0 {
		return v, nil // nobody has opened it yet
	}
	last := map[int64]int64{}
	for _, b := range bridges {
		all, err := b.Details(ctx, map[string]string{"namespace": r.o.Namespace, "range": r.o.Name})
		if err != nil {
			return nil, err
		}
		for _, l := range all {
			if saved, ok := last[l.Id]; !ok || saved < l.LastEntry {
				last[l.Id] = l.LastEntry
			}
		}
	}
	if m.HasCheckpoint {
		if _, err := r.readCheckpoint(ctx, v.st, LedgerID(m.Checkpoint), func(int64, int64) {}); err != nil { // it is sealed
			return nil, err
		}
	}
	for _, l := range m.Logs {
		to, ok := last[l]
		if !ok {
			return nil, fmt.Errorf("ledger %d: %w", l, ErrNotThere)
		}
		err := r.ledgers.Read(ctx, LedgerID(l), to, func(entry int64, data []byte) error {
			rec := &bkpb.Record{}
			if err := proto.Unmarshal(data, rec); err != nil {
				return fmt.Errorf("%w: %w", errCorrupt, err)
			}
			return v.st.replay(rec, LedgerID(l), entry)
		})
		if err != nil {
			return nil, err
		}
	}
	v.st.tick(r.now())
	return v, nil
}

// UserView is what a user has. Rows are without what people wrote.
type UserView struct {
	Static              userlog.Static
	Rows                map[userlog.Kind]map[string][]byte
	Entries, PlainTasks map[string][]byte // of plain writes, by key
	Finished, Confirmed map[string]int64
	Hints               int
}

// Users names all users that the range knows.
func (v *View) Users() []userlog.UserID {
	list := make([]userlog.UserID, 0, len(v.st.users))
	for id := range v.st.users {
		list = append(list, id)
	}
	return list
}

// User returns a user; empty if the range does not know them.
func (v *View) User(id userlog.UserID) UserView {
	out := UserView{Rows: map[userlog.Kind]map[string][]byte{}, Finished: map[string]int64{}, Confirmed: map[string]int64{}}
	u := v.st.users[id]
	if u == nil {
		return out
	}
	rows := func(kind userlog.Kind) map[string][]byte {
		found := map[string][]byte{}
		for key, r := range u.rows[kind] {
			found[key] = r.body
		}
		return found
	}
	out.Static, out.Hints = u.static, len(u.hints)
	for _, kind := range userlog.Kinds {
		out.Rows[kind] = rows(kind)
	}
	out.Entries, out.PlainTasks = rows(kindEntry), rows(kindPlainTask)
	for work, n := range u.finished {
		out.Finished[work] = n.value
	}
	for device, n := range u.confirmed {
		out.Confirmed[device] = n.value
	}
	return out
}

// Contents returns how many contents rows need, their bytes, and in how many
// rows they are.
func (v *View) Contents() (n int, bytes, rows int64) {
	for _, c := range v.st.contents {
		n++
		bytes += int64(c.size)
		rows += int64(c.refs)
	}
	return n, bytes, rows
}
