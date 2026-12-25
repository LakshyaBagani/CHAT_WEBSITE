// Package presencetest has a presence.Store in memory, and the tests that it
// and the real one must both pass.
package presencetest

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
)

// TTL is how long entries of the Store last.
const TTL = 90 * time.Second

type app struct {
	conn    presence.ConnID
	expires time.Time
	closed  bool
}

// Store is a presence.Store in memory. Late refreshes that a Redis key guards
// against by its time to live are guarded against for ever here.
type Store struct {
	mu       sync.Mutex
	err      error
	open     map[presence.UserID]map[presence.DeviceID]app
	seen     map[presence.UserID]time.Time
	watchers map[presence.Chat]map[presence.Device]time.Time
	watching map[presence.DeviceID]presence.Chat // the zero Chat: just closed
}

// NewStore makes an empty store.
func NewStore() *Store {
	s := &Store{}
	s.Empty()
	return s
}

// Empty loses all data, like a restart of Redis.
func (s *Store) Empty() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open = map[presence.UserID]map[presence.DeviceID]app{}
	s.seen = map[presence.UserID]time.Time{}
	s.watchers = map[presence.Chat]map[presence.Device]time.Time{}
	s.watching = map[presence.DeviceID]presence.Chat{}
}

// Fail makes every call fail with err, until it is nil.
func (s *Store) Fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *Store) onlineLocked(u presence.UserID, now time.Time) bool {
	for _, a := range s.open[u] {
		if a.expires.After(now) {
			return true
		}
	}
	return false
}

func (s *Store) openLocked(d presence.Device, c presence.ConnID, now time.Time) {
	if s.open[d.User] == nil {
		s.open[d.User] = map[presence.DeviceID]app{}
	}
	s.open[d.User][d.ID] = app{conn: c, expires: now.Add(TTL)}
	s.seen[d.User] = now
}

func (s *Store) Open(_ context.Context, d presence.Device, c presence.ConnID, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return false, s.err
	}
	before := s.onlineLocked(d.User, now)
	s.openLocked(d, c, now)
	return !before, nil
}

func (s *Store) Close(_ context.Context, d presence.Device, c presence.ConnID, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return false, s.err
	}
	a, ok := s.open[d.User][d.ID]
	if !ok || a.conn != c || !a.expires.After(now) {
		return false, nil
	}
	s.open[d.User][d.ID] = app{conn: c, expires: now, closed: true}
	if s.onlineLocked(d.User, now) {
		return false, nil
	}
	s.seen[d.User] = now
	return true, nil
}

func (s *Store) leaveLocked(d presence.Device) {
	delete(s.watchers[s.watching[d.ID]], d)
}

func (s *Store) watchLocked(d presence.Device, c presence.Chat, now time.Time) {
	if s.watchers[c] == nil {
		s.watchers[c] = map[presence.Device]time.Time{}
	}
	s.watchers[c][d] = now.Add(TTL)
	s.watching[d.ID] = c
}

func (s *Store) Watch(_ context.Context, d presence.Device, c presence.Chat, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.leaveLocked(d)
	s.watchLocked(d, c, now)
	return nil
}

func (s *Store) Unwatch(_ context.Context, d presence.Device) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.leaveLocked(d)
	s.watching[d.ID] = presence.Chat{}
	return nil
}

func (s *Store) Watchers(_ context.Context, c presence.Chat, now time.Time) ([]presence.Device, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ds []presence.Device
	for d, expires := range maps.All(s.watchers[c]) {
		if expires.After(now) {
			ds = append(ds, d)
		}
	}
	return ds, s.err
}

func (s *Store) Refresh(_ context.Context, ds []presence.DeviceState, now time.Time) ([]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	watching := make([]bool, len(ds))
	for i, d := range ds {
		if d.Open {
			a, ok := s.open[d.User][d.ID]
			other := ok && a.conn != d.Conn && a.expires.After(now)
			late := ok && a.conn == d.Conn && a.closed
			if !other && !late {
				s.openLocked(d.Device, d.Conn, now)
			}
		}
		if d.Watching.Kind != presence.NoChat {
			if c, ok := s.watching[d.ID]; !ok || c == d.Watching {
				s.watchLocked(d.Device, d.Watching, now)
				watching[i] = true
			}
		}
	}
	return watching, nil
}

func (s *Store) States(_ context.Context, us []presence.UserID, now time.Time) ([]presence.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	states := make([]presence.State, len(us))
	for i, u := range us {
		if s.onlineLocked(u, now) {
			states[i] = presence.State{Online: true}
		} else {
			states[i] = presence.State{LastSeen: s.seen[u]}
		}
	}
	return states, s.err
}

func (s *Store) Forget(_ context.Context, u presence.UserID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	delete(s.open, u)
	delete(s.seen, u)
	delete(s.watchers, presence.DirectWith(u))
	return nil
}
