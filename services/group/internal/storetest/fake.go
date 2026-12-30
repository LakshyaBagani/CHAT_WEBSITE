// Package storetest has an in-memory group.Store for tests, and the tests that
// it and the real store must both pass.
package storetest

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

type row struct {
	group.Snapshot
	creator group.UserID
	request group.RequestID
	synced  int64
	former  map[group.UserID][]group.Stay
}

// Fake keeps groups in memory.
type Fake struct {
	// Before runs before each call, without a lock. It gets the name of the
	// method, and its error becomes the answer. Set it before the first call.
	Before func(method string) error

	mu   sync.Mutex
	rows []*row // ordered by id
}

func (f *Fake) begin(method string) (unlock func(), err error) {
	if f.Before != nil {
		if err := f.Before(method); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	return f.mu.Unlock, nil
}

func (f *Fake) find(id group.ID) (*row, error) {
	for _, r := range f.rows {
		if r.ID == id {
			return r, nil
		}
	}
	return nil, group.ErrNotFound
}

func (f *Fake) created(creator group.UserID, request group.RequestID) (group.Snapshot, error) {
	for _, r := range f.rows {
		if r.creator == creator && r.request == request {
			return r.Clone(), nil
		}
	}
	return group.Snapshot{}, group.ErrNotFound
}

func compareIDs(a, b group.ID) int { return slices.Compare(a.UUID[:], b.UUID[:]) }

func (f *Fake) Create(_ context.Context, g group.NewGroup) (group.Snapshot, error) {
	unlock, err := f.begin("Create")
	if err != nil {
		return group.Snapshot{}, err
	}
	defer unlock()
	if s, err := f.created(g.Creator, g.Request); err == nil {
		return s, nil
	}
	s, _ := g.Start()
	f.rows = append(f.rows, &row{Snapshot: s.Clone(), creator: g.Creator, request: g.Request})
	slices.SortFunc(f.rows, func(a, b *row) int { return compareIDs(a.ID, b.ID) })
	return s, nil
}

func (f *Fake) Created(_ context.Context, creator group.UserID, request group.RequestID) (group.Snapshot, error) {
	unlock, err := f.begin("Created")
	if err != nil {
		return group.Snapshot{}, err
	}
	defer unlock()
	return f.created(creator, request)
}

func (f *Fake) Change(_ context.Context, id group.ID, now time.Time, fn func(*group.Snapshot) ([]*group.Event, error)) (group.Snapshot, error) {
	unlock, err := f.begin("Change")
	if err != nil {
		return group.Snapshot{}, err
	}
	defer unlock()
	r, err := f.find(id)
	if err != nil {
		return group.Snapshot{}, err
	}
	after := r.Clone()
	events, err := fn(&after)
	if err != nil {
		return group.Snapshot{}, err
	}
	if len(events) > 0 {
		after.Version++
		for _, m := range r.Members {
			if !slices.ContainsFunc(after.Members, func(x group.Member) bool { return x.User == m.User }) {
				if r.former == nil {
					r.former = map[group.UserID][]group.Stay{}
				}
				r.former[m.User] = append(r.former[m.User], group.Stay{
					JoinedAt: m.JoinedAt, JoinedVersion: m.JoinedVersion, LeftAt: now, LeftVersion: after.Version})
			}
		}
		r.Snapshot = after
	}
	return r.Clone(), nil
}

func (f *Fake) Snapshot(_ context.Context, id group.ID) (group.Snapshot, error) {
	unlock, err := f.begin("Snapshot")
	if err != nil {
		return group.Snapshot{}, err
	}
	defer unlock()
	r, err := f.find(id)
	if err != nil {
		return group.Snapshot{}, err
	}
	return r.Clone(), nil
}

func (f *Fake) Stays(_ context.Context, id group.ID, u group.UserID) ([]group.Stay, int64, error) {
	unlock, err := f.begin("Stays")
	if err != nil {
		return nil, 0, err
	}
	defer unlock()
	r, err := f.find(id)
	if err != nil {
		return nil, 0, err
	}
	stays := slices.Clone(r.former[u])
	for _, m := range r.Members {
		if m.User == u {
			stays = append(stays, group.Stay{JoinedAt: m.JoinedAt, JoinedVersion: m.JoinedVersion})
		}
	}
	return stays, r.Version, nil
}

func (f *Fake) Version(_ context.Context, id group.ID) (int64, error) {
	unlock, err := f.begin("Version")
	if err != nil {
		return 0, err
	}
	defer unlock()
	r, err := f.find(id)
	if err != nil {
		return 0, err
	}
	return r.Version, nil
}

func (f *Fake) ListFor(_ context.Context, u group.UserID, after group.ID, limit int) ([]group.Summary, error) {
	unlock, err := f.begin("ListFor")
	if err != nil {
		return nil, err
	}
	defer unlock()
	var list []group.Summary
	for _, r := range f.rows {
		role, err := r.RoleOf(u)
		if err == nil && compareIDs(r.ID, after) > 0 && len(list) < limit {
			list = append(list, group.Summary{ID: r.ID, Name: r.Name, Version: r.Version, MemberCount: len(r.Members), Role: role})
		}
	}
	return list, nil
}

func (f *Fake) Names(_ context.Context, ids []group.ID) (map[group.ID]logging.Content, error) {
	unlock, err := f.begin("Names")
	if err != nil {
		return nil, err
	}
	defer unlock()
	names := map[group.ID]logging.Content{}
	for _, r := range f.rows {
		if !r.Deleted && slices.Contains(ids, r.ID) {
			names[r.ID] = r.Name
		}
	}
	return names, nil
}

func (f *Fake) MarkSynced(_ context.Context, id group.ID, version int64) error {
	unlock, err := f.begin("MarkSynced")
	if err != nil {
		return err
	}
	defer unlock()
	if r, err := f.find(id); err == nil {
		r.synced = max(r.synced, version)
	}
	return nil
}

func (f *Fake) MarkUnsynced(_ context.Context, id group.ID) error {
	unlock, err := f.begin("MarkUnsynced")
	if err != nil {
		return err
	}
	defer unlock()
	if r, err := f.find(id); err == nil {
		r.synced = 0
	}
	return nil
}

func (f *Fake) Unsynced(_ context.Context, after group.ID, limit int) ([]group.ID, error) {
	unlock, err := f.begin("Unsynced")
	if err != nil {
		return nil, err
	}
	defer unlock()
	var ids []group.ID
	for _, r := range f.rows {
		if r.synced < r.Version && compareIDs(r.ID, after) > 0 && len(ids) < limit {
			ids = append(ids, r.ID)
		}
	}
	return ids, nil
}

func (f *Fake) Page(_ context.Context, after group.ID, limit int) ([]group.Snapshot, error) {
	unlock, err := f.begin("Page")
	if err != nil {
		return nil, err
	}
	defer unlock()
	var list []group.Snapshot
	for _, r := range f.rows {
		if compareIDs(r.ID, after) > 0 && len(list) < limit {
			list = append(list, r.Clone())
		}
	}
	return list, nil
}

func (f *Fake) RaiseVersion(_ context.Context, id group.ID, from, to int64) (bool, error) {
	unlock, err := f.begin("RaiseVersion")
	if err != nil {
		return false, err
	}
	defer unlock()
	r, err := f.find(id)
	if err != nil || r.Version != from {
		return false, nil
	}
	r.Version = to
	return true, nil
}

func (f *Fake) MemberIDs(_ context.Context, after group.UserID, limit int) ([]group.UserID, error) {
	unlock, err := f.begin("MemberIDs")
	if err != nil {
		return nil, err
	}
	defer unlock()
	var ids []group.UserID
	for _, r := range f.rows {
		for _, m := range r.Members {
			if slices.Compare(m.User.UUID[:], after.UUID[:]) > 0 {
				ids = append(ids, m.User)
			}
		}
	}
	slices.SortFunc(ids, func(a, b group.UserID) int { return slices.Compare(a.UUID[:], b.UUID[:]) })
	ids = slices.Compact(ids)
	return ids[:min(limit, len(ids))], nil
}
