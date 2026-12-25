// Package calltest has a store in memory, and the checks that it and the real
// one must both pass.
package calltest

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
)

// Store keeps calls in memory. It does not forget them after 12 hours.
type Store struct {
	mu      sync.Mutex
	err     error
	calls   map[call.ID]call.Call
	running map[call.GroupID]call.ID
	timers  map[call.ID]time.Time
}

// NewStore makes an empty store.
func NewStore() *Store {
	return &Store{calls: map[call.ID]call.Call{}, running: map[call.GroupID]call.ID{}, timers: map[call.ID]time.Time{}}
}

// Fail makes every method return err until it is called with nil.
func (s *Store) Fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *Store) Load(_ context.Context, id call.ID) (call.Call, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return call.Call{}, s.err
	}
	c, ok := s.calls[id]
	if !ok {
		return call.Call{}, call.ErrNotFound
	}
	c.People = maps.Clone(c.People)
	return c, nil
}

func (s *Store) Create(_ context.Context, c call.Call) (bool, *call.ID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return false, nil, s.err
	}
	if _, exists := s.calls[c.ID]; exists {
		return false, nil, nil
	}
	if c.Kind == call.Group {
		if id, taken := s.running[c.Group]; taken {
			if other, exists := s.calls[id]; exists && !other.IsOver() {
				return false, &id, nil
			}
		}
		s.running[c.Group] = c.ID
	}
	s.put(c)
	return true, nil, nil
}

func (s *Store) Save(_ context.Context, c call.Call) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return false, s.err
	}
	if old, exists := s.calls[c.ID]; !exists || old.Revision != c.Revision {
		return false, nil
	}
	if c.Kind == call.Group && c.IsOver() && s.running[c.Group] == c.ID {
		delete(s.running, c.Group)
	}
	s.put(c)
	return true, nil
}

func (s *Store) put(c call.Call) {
	c.Revision++
	c.People = maps.Clone(c.People)
	s.calls[c.ID] = c
	delete(s.timers, c.ID)
	if !c.LookAt.IsZero() {
		s.timers[c.ID] = c.LookAt
	}
}

func (s *Store) Running(_ context.Context, g call.GroupID) (*call.ID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id, ok := s.running[g]; ok && s.err == nil {
		return &id, nil
	}
	return nil, s.err
}

func (s *Store) Due(_ context.Context, now time.Time, limit int) ([]call.ID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	var ids []call.ID
	for id, at := range s.timers {
		if !at.After(now) {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b call.ID) int { return s.timers[a].Compare(s.timers[b]) })
	return ids[:min(limit, len(ids))], nil
}

func (s *Store) DropTimer(_ context.Context, id call.ID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.timers, id)
	return s.err
}

// Lose forgets a call but not its timer, as Redis does after 12 hours.
func (s *Store) Lose(id call.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.calls, id)
}

// NewCall returns a new call id, as the app makes it.
func NewCall() call.ID { return call.ID(uuid.Must(uuid.NewV7())) }

// NewUser returns a new user id.
func NewUser() call.UserID { return call.UserID(uuid.Must(uuid.NewV7())) }

// NewGroup returns a new group id.
func NewGroup() call.GroupID { return call.GroupID(uuid.Must(uuid.NewV7())) }

// NewDevice returns a new device of a user.
func NewDevice(u call.UserID) call.Device {
	return call.Device{User: u, ID: call.DeviceID(uuid.Must(uuid.NewV7()))}
}
