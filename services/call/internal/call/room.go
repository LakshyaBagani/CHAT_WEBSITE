package call

import (
	"context"
	"errors"
	"fmt"
)

// ParticipantJoined is told by the media server.
func (s *Service) ParticipantJoined(ctx context.Context, id ID, v Participant) error {
	c, err := s.change(ctx, id, func(c *Call) error {
		if c.Kind != Group {
			return ErrNotFound
		}
		if c.IsOver() {
			return errKeep
		}
		c.joined(v)
		return nil
	})
	if errors.Is(err, ErrNotFound) {
		return nil // Redis lost it; the people may go on talking
	}
	if err != nil && !errors.Is(err, errKeep) {
		return fmt.Errorf("participant joined: %w", err)
	}
	// A token lives longer than a call or a membership may last.
	allowed := !c.IsOver()
	if allowed {
		acl, err := s.group(ctx, c.Group, v.User)
		if err != nil {
			return fmt.Errorf("participant joined: %w", err)
		}
		allowed = acl.Members[v.User]
	}
	if !allowed {
		if err := s.Rooms.Remove(ctx, id, v.User); err != nil {
			return fmt.Errorf("participant joined: %w", err)
		}
	}
	return nil
}

// ParticipantLeft is told by the media server.
func (s *Service) ParticipantLeft(ctx context.Context, id ID, v Participant) error {
	_, err := s.change(ctx, id, func(c *Call) error {
		if c.Kind != Group || c.IsOver() {
			return errKeep
		}
		c.left(v)
		return nil
	})
	if err != nil && !errors.Is(err, errKeep) && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("participant left: %w", err)
	}
	return nil
}

// errChanged means that a call is not the same as when it was looked at.
var errChanged = errors.New("call has changed")

// RoomFinished ends the call, unless its room runs again: the message can be
// late, or about a room that was replaced.
func (s *Service) RoomFinished(ctx context.Context, id ID) error {
	for {
		err := s.roomFinished(ctx, id)
		if errors.Is(err, errChanged) {
			continue // somebody may have joined, so look into the room again
		}
		if err != nil {
			return fmt.Errorf("room finished: %w", err)
		}
		return nil
	}
}

func (s *Service) roomFinished(ctx context.Context, id ID) error {
	seen, err := s.Store.Load(ctx, id)
	if errors.Is(err, ErrNotFound) || err == nil && (seen.Kind != Group || seen.IsOver()) {
		return nil
	}
	if err != nil {
		return err
	}
	_, running, err := s.Rooms.People(ctx, id)
	if err != nil || running {
		return err
	}
	c, err := s.change(ctx, id, func(c *Call) error {
		if c.Revision != seen.Revision {
			return errChanged
		}
		c.stop(Finished, s.now())
		return nil
	})
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	s.finishLater(ctx, c)
	return nil
}

// MembersRemoved takes people out of the running call of their group. version
// is the one of the group after the change. No names means everybody.
func (s *Service) MembersRemoved(ctx context.Context, g GroupID, version int64, us []UserID) error {
	c, err := s.runningIn(ctx, g)
	if err != nil {
		return fmt.Errorf("members removed: %w", err)
	}
	if c == nil {
		return nil
	}
	if len(us) == 0 {
		for u := range c.People {
			us = append(us, u)
		}
	}
	// The event can be old, and the person a member again. But the copy can
	// be older than the event.
	acl, err := s.group(ctx, g)
	if err == nil && acl.Version < version {
		acl, err = s.Groups.LoadGroup(ctx, g)
	}
	if err != nil {
		return fmt.Errorf("members removed: %w", err)
	}
	for _, u := range us {
		if acl.Members[u] {
			continue
		}
		if err := s.expel(ctx, c.ID, u); err != nil {
			return fmt.Errorf("members removed: %w", err)
		}
	}
	return nil
}

func (s *Service) expel(ctx context.Context, id ID, u UserID) error {
	rang := false
	c, err := s.change(ctx, id, func(c *Call) error {
		p, in := c.People[u]
		if !in || c.IsOver() {
			return errKeep
		}
		rang = p.State == Rung
		delete(c.People, u)
		return nil
	})
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil && !errors.Is(err, errKeep) {
		return err
	}
	if rang {
		s.stopRingingFor(ctx, c, []UserID{u}, Finished, false)
	}
	return s.Rooms.Remove(ctx, id, u)
}
