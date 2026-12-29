package group_test

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

var errDown = errors.New("is down")

// memoryAcls behaves like the script in Redis.
type memoryAcls struct {
	before func() error // runs before each write

	mu    sync.Mutex
	lists map[group.ID]group.Acl
}

func (m *memoryAcls) PutAcl(_ context.Context, acl group.Acl) (bool, error) {
	if m.before != nil {
		if err := m.before(); err != nil {
			return false, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	have, ok := m.lists[acl.Group]
	if have.Version < acl.Version {
		m.lists[acl.Group] = acl
	}
	return !ok, nil
}

func (m *memoryAcls) Acls(_ context.Context, ids []group.ID) ([]group.Acl, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := make([]group.Acl, len(ids))
	for i, id := range ids {
		list[i] = m.lists[id]
	}
	return list, nil
}

func (m *memoryAcls) flush() {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.lists)
}

func (m *memoryAcls) get(id group.ID) group.Acl {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lists[id]
}

// accounts is a stand-in for the User service. Everyone is active unless told
// otherwise.
type accounts struct {
	down   bool
	states map[group.UserID]group.AccountState
}

func (a *accounts) CheckUsers(_ context.Context, ids []group.UserID) (map[group.UserID]group.AccountState, error) {
	if a.down {
		return nil, errDown
	}
	states := map[group.UserID]group.AccountState{}
	for _, id := range ids {
		states[id] = group.AccountActive
	}
	maps.Copy(states, a.states)
	return states, nil
}

// pause stops the first call that reaches it until the test lets it go on.
type pause struct {
	used    atomic.Bool
	reached chan struct{}
	goOn    chan struct{}
}

func newPause() *pause { return &pause{reached: make(chan struct{}), goOn: make(chan struct{})} }

func (p *pause) here() {
	if p.used.CompareAndSwap(false, true) { // sync.Once would stop later calls too
		close(p.reached)
		<-p.goOn
	}
}

type world struct {
	store   *storetest.Fake
	redis   *memoryAcls
	users   *accounts
	metrics *metrics.Metrics
	acl     *group.AclSync
	service *group.Service
	id      group.ID
}

// newWorld has one group with admin, second and member. It is in Redis.
func newWorld(t *testing.T) *world {
	t.Helper()
	w := &world{store: &storetest.Fake{}, redis: &memoryAcls{lists: map[group.ID]group.Acl{}}, users: &accounts{},
		metrics: metrics.New(prometheus.NewRegistry())}
	w.acl = group.NewAclSync(w.store, w.redis, w.metrics, slog.New(slog.DiscardHandler))
	w.service = group.NewService(group.Deps{Store: w.store, Acl: w.acl, Users: w.users, MaxMembers: 4, Metrics: w.metrics,
		Now: func() time.Time { return start }})
	s, err := w.service.Create(t.Context(), admin, group.CreateRequest{Request: group.RequestID{UUID: uuid.New()},
		Name: logging.NewSecret("Trip"), Members: []group.UserID{second, member}})
	if err != nil {
		t.Fatal(err)
	}
	w.id = s.ID
	return w
}

func (w *world) remove(t *testing.T, u group.UserID) {
	t.Helper()
	if err := w.service.Remove(t.Context(), admin, w.id, u); err != nil {
		t.Fatal(err)
	}
}

func (w *world) wantCopy(t *testing.T) {
	t.Helper()
	s, err := w.store.Snapshot(t.Context(), w.id)
	if err != nil {
		t.Fatal(err)
	}
	want, have := s.Acl(), w.redis.get(w.id)
	if have.Version != want.Version || !maps.Equal(have.Members, want.Members) {
		t.Errorf("Redis has version %d with %d members, want version %d with %d", have.Version, len(have.Members), want.Version, len(want.Members))
	}
}

func has(s group.Snapshot, u group.UserID) bool {
	_, err := s.RoleOf(u)
	return err == nil
}

// A reload has read the old list when a member is removed. Its write comes late.
func TestRemovalDuringReload(t *testing.T) {
	for name, tt := range map[string]struct{ flush, callerLeaves bool }{
		"late write":                                      {false, false},
		"late write into an empty Redis":                  {true, false},
		"late write into an empty Redis, the caller left": {true, true},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.redis.flush()
			p := newPause()
			w.redis.before = func() error { p.here(); return nil }
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			type result struct {
				s   group.Snapshot
				err error
			}
			loaded := make(chan result, 1)
			go func() {
				s, err := w.acl.Load(ctx, w.id)
				loaded <- result{s, err}
			}()
			<-p.reached
			w.remove(t, member) // confirmed
			if tt.flush {
				w.redis.flush()
			}
			if tt.callerLeaves {
				cancel()
				if r := <-loaded; !errors.Is(r.err, context.Canceled) {
					t.Fatalf("got %v", r.err)
				}
				close(p.goOn)
				// Joins the load that still runs, so it ends after it.
				if _, err := w.acl.Load(t.Context(), w.id); err != nil {
					t.Fatal(err)
				}
			} else {
				close(p.goOn)
				if r := <-loaded; r.err != nil || has(r.s, member) {
					t.Fatalf("Load returned the removed member, err %v", r.err)
				}
			}
			w.wantCopy(t)
		})
	}
}

// A load checked the version, then a member was removed. Someone who asks after
// that joins the same load, but must not get the old list.
func TestJoiningAnOldLoad(t *testing.T) {
	w := newWorld(t)
	p := newPause()
	w.store.Before = func(method string) error {
		if method == "MarkSynced" { // the last step of a load
			p.here()
		}
		return nil
	}
	first := make(chan error, 1)
	go func() { _, err := w.acl.Load(t.Context(), w.id); first <- err }()
	<-p.reached
	w.remove(t, member)
	late := make(chan group.Snapshot, 1)
	go func() {
		s, err := w.acl.Load(t.Context(), w.id)
		if err != nil {
			t.Error(err)
		}
		late <- s
	}()
	time.Sleep(20 * time.Millisecond) // most likely it has joined; the result must be right either way
	close(p.goOn)
	if s := <-late; has(s, member) || !has(s, second) {
		t.Error("a load after the removal returned the old list")
	}
	if err := <-first; err != nil {
		t.Error(err)
	}
}

func TestManyMissesCauseOneLoad(t *testing.T) {
	w := newWorld(t)
	w.redis.flush()
	p := newPause()
	w.redis.before = func() error { p.here(); return nil }
	var wg sync.WaitGroup
	load := func() {
		if _, err := w.acl.Load(t.Context(), w.id); err != nil {
			t.Error(err)
		}
	}
	wg.Go(load)
	<-p.reached
	for range 50 {
		wg.Go(load)
	}
	time.Sleep(50 * time.Millisecond) // let them join
	close(p.goOn)
	wg.Wait()
	if n := testutil.ToFloat64(w.metrics.AclLoads); n > 5 {
		t.Errorf("%v loads for 51 callers", n)
	}
}

// A removal is confirmed only after Redis has it, whatever fails on the way.
func TestConfirmation(t *testing.T) {
	for _, failing := range []string{"redis", "MarkSynced"} {
		t.Run(failing+" fails", func(t *testing.T) {
			w := newWorld(t)
			var down bool
			w.redis.before = func() error {
				if down && failing == "redis" {
					return errDown
				}
				return nil
			}
			w.store.Before = func(method string) error {
				if down && failing == method {
					return errDown
				}
				return nil
			}
			down = true
			for range 2 { // the repeat finds nothing to change, and is not confirmed either
				if err := w.service.Remove(t.Context(), admin, w.id, member); !errors.Is(err, errDown) {
					t.Fatalf("got %v", err)
				}
			}
			if s, _ := w.store.Snapshot(t.Context(), w.id); has(s, member) || s.Version != 2 {
				t.Errorf("not saved once: version %d", s.Version)
			}
			if w.acl.Repair(t.Context()) == nil {
				t.Error("the job says that it succeeded")
			}
			down = false
			if err := w.acl.Repair(t.Context()); err != nil {
				t.Fatal(err)
			}
			w.wantCopy(t)
			if left, _ := w.store.Unsynced(t.Context(), group.ID{}, 10); len(left) != 0 {
				t.Error("still marked as not synced")
			}
			w.remove(t, member)
			if n := testutil.ToFloat64(w.metrics.Changes.WithLabelValues("remove", "unconfirmed")); n != 2 {
				t.Errorf("%v unconfirmed removals counted", n)
			}
		})
	}
}

// An old list fills the gap after Redis lost a newer, confirmed one.
func TestOldListFillsAGap(t *testing.T) {
	w := newWorld(t)
	old, _ := w.store.Snapshot(t.Context(), w.id)
	w.remove(t, member)
	w.redis.flush()
	if err := w.acl.Confirm(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	w.wantCopy(t)
}

// The same, but the writer then gets an error. The repair job must correct it.
func TestOldListAndAnError(t *testing.T) {
	w := newWorld(t)
	old, _ := w.store.Snapshot(t.Context(), w.id)
	w.remove(t, member)
	w.redis.flush()
	w.store.Before = func(method string) error {
		if method == "Version" {
			return errDown
		}
		return nil
	}
	if err := w.acl.Confirm(t.Context(), old); !errors.Is(err, errDown) {
		t.Fatalf("got %v", err)
	}
	if err := w.acl.Repair(t.Context()); err != nil {
		t.Fatal(err)
	}
	w.wantCopy(t)
}

func TestUserServiceDown(t *testing.T) {
	w := newWorld(t)
	w.users.down = true
	if _, err := w.service.Add(t.Context(), admin, w.id, []group.UserID{outsider}); !errors.Is(err, errDown) {
		t.Errorf("add: %v", err)
	}
	if _, err := w.service.Add(t.Context(), member, w.id, []group.UserID{outsider}); !errors.Is(err, group.Refuse(group.Forbidden, "")) {
		t.Errorf("a member adds: %v", err) // refused before anyone is asked
	}
	w.remove(t, member)
	w.wantCopy(t)
}

func TestDeletedAccounts(t *testing.T) {
	w := newWorld(t)
	w.users.states = map[group.UserID]group.AccountState{admin: group.AccountDeleted, member: group.AccountUnknown}
	redisDown := true
	w.redis.before = func() error {
		if redisDown {
			return errDown
		}
		return nil
	}
	if err := w.service.RemoveDeleted(t.Context()); err != nil { // saving is enough
		t.Fatal(err)
	}
	redisDown = false
	if err := w.acl.Repair(t.Context()); err != nil {
		t.Fatal(err)
	}
	w.wantCopy(t)
	s, _ := w.store.Snapshot(t.Context(), w.id)
	if role, _ := s.RoleOf(second); has(s, admin) || !has(s, member) || role != group.RoleAdmin {
		t.Errorf("wrong members: %+v", s.Members)
	}
	// The app of the deleted account still has a token.
	_, err := w.service.Create(t.Context(), admin, group.CreateRequest{Request: group.RequestID{UUID: uuid.New()}, Members: []group.UserID{second}})
	if !errors.Is(err, group.Refuse(group.Unauthenticated, "")) {
		t.Errorf("a deleted account creates a group: %v", err)
	}
}

// With join times the copy says when each member joined, together with the role.
// Copies from before the switch are found by the daily comparison.
func TestJoinTimes(t *testing.T) {
	w := newWorld(t)
	if acl := w.redis.get(w.id); acl.JoinedMs != nil {
		t.Errorf("without the switch the copy has %v", acl.JoinedMs)
	}
	w.acl.JoinTimes = true
	if err := w.acl.Compare(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := map[group.UserID]int64{admin: start.UnixMilli(), second: start.UnixMilli(), member: start.UnixMilli()}
	acl := w.redis.get(w.id)
	if !maps.Equal(acl.JoinedMs, want) || acl.Version != 2 {
		t.Errorf("version %d, joined %v", acl.Version, acl.JoinedMs)
	}
	w.remove(t, member)
	delete(want, member)
	if acl = w.redis.get(w.id); !maps.Equal(acl.JoinedMs, want) || len(acl.Members) != 2 {
		t.Errorf("after a removal: %v, joined %v", acl.Members, acl.JoinedMs)
	}
	for _, on := range []bool{true, false} { // nothing to correct, also after the switch is off again
		w.acl.JoinTimes = on
		if err := w.acl.Compare(t.Context()); err != nil {
			t.Fatal(err)
		}
		if v := w.redis.get(w.id).Version; v != acl.Version {
			t.Errorf("join times %v: the comparison made version %d of %d", on, v, acl.Version)
		}
	}
}
