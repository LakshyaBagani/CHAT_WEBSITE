package call

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	tickEvery  = time.Second
	dueAtOnce  = 100
	claimLimit = 16
)

// Run looks at the timers every second until ctx ends.
func (s *Service) Run(ctx context.Context) error {
	ticker := time.NewTicker(tickEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := s.Tick(ctx); err != nil && ctx.Err() == nil {
				s.log.WarnContext(ctx, "cannot look at the timers", "err", err)
			}
		}
	}
}

// Tick takes all timers that are due. Every server does this; for each timer,
// one of them wins. The work itself runs in the background.
func (s *Service) Tick(ctx context.Context) error {
	for {
		ids, err := s.Store.Due(ctx, s.now(), dueAtOnce)
		if err != nil {
			return fmt.Errorf("due timers: %w", err)
		}
		var g errgroup.Group
		g.SetLimit(claimLimit)
		for _, id := range ids {
			g.Go(func() error { return s.take(ctx, id) })
		}
		if err := g.Wait(); err != nil {
			return err
		}
		if len(ids) < dueAtOnce {
			return nil
		}
	}
}

func (s *Service) take(ctx context.Context, id ID) error {
	var todo job
	var late time.Duration
	c, err := s.change(ctx, id, func(c *Call) error {
		now := s.now()
		late = now.Sub(c.LookAt)
		if todo = c.due(now); todo == noJob && !c.LookAt.IsZero() {
			return errKeep // another server took it
		}
		return nil
	})
	switch {
	case errors.Is(err, errKeep):
		return nil
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrDamaged):
		if errors.Is(err, ErrDamaged) {
			s.log.ErrorContext(ctx, "gave up a call", "call_id", id, "err", err)
		}
		return s.Store.DropTimer(ctx, id)
	case err != nil:
		return fmt.Errorf("timer: %w", err)
	}
	if todo == noJob {
		return nil
	}
	s.metrics.timerLate.Observe(late.Seconds())
	s.tasks.start(ctx, endWait, func(ctx context.Context) {
		switch todo {
		case endCall:
			s.finish(ctx, c)
		case endRing:
			s.stopRingingFor(ctx, c, c.missed(), NoAnswer, false)
			s.noteMissed(ctx, c)
		case checkRoom:
			s.checkRoom(ctx, c)
		}
	})
	return nil
}

// finishLater is finish in the background. If it does not get to the end, the
// timer repeats it.
func (s *Service) finishLater(ctx context.Context, c Call) {
	s.tasks.start(ctx, endWait, func(ctx context.Context) { s.finish(ctx, c) })
}

// finish does what is left when a call stopped: tell everybody, write missed
// calls, and only then mark the call as ended. All of it can be repeated.
func (s *Service) finish(ctx context.Context, c Call) {
	if c.Reason != Cancelled && (c.Kind == Direct || c.Reason == NoAnswer) {
		s.tell(ctx, c, "call.stopped", []Target{{User: c.Caller.User, Device: c.Caller.ID}}, stoppedEvent(c, c.Reason))
	}
	if c.Kind == Group {
		s.stopRingingFor(ctx, c, c.missed(), c.Reason, false)
		s.announce(ctx, c, false)
		s.emptyRoom(ctx, c)
	} else if !c.Blocked {
		s.stopRingingFor(ctx, c, []UserID{c.Callee.User}, c.Reason, false)
	}
	s.noteMissed(ctx, c)
}

func (s *Service) noteMissed(ctx context.Context, c Call) {
	missed := c.missed()
	if len(missed) > 0 {
		if err := s.Missed.Append(ctx, c, missed); err != nil {
			s.log.WarnContext(ctx, "cannot write missed calls, trying again", "call_id", c.ID, "err", err)
			return
		}
	}
	if _, err := s.change(ctx, c.ID, func(c *Call) error { c.noted(missed, s.now()); return nil }); err != nil {
		s.log.WarnContext(ctx, "cannot finish a call, trying again", "call_id", c.ID, "err", err)
	}
}

// emptyRoom takes out whoever is still in the room of a call that ended.
func (s *Service) emptyRoom(ctx context.Context, c Call) {
	for _, u := range c.peopleIn(Answered, Inside) {
		if err := s.Rooms.Remove(ctx, c.ID, u); err != nil {
			s.log.WarnContext(ctx, "cannot empty a room", "call_id", c.ID, "err", err)
			return // the room closes when they leave
		}
	}
}

// checkRoom finds calls whose room is gone without a word: the media server
// was lost, or its message was. The people get a minute to come back.
func (s *Service) checkRoom(ctx context.Context, c Call) {
	asOf := s.now()
	people, running, err := s.Rooms.People(ctx, c.ID)
	if err != nil {
		s.log.WarnContext(ctx, "cannot look at a room", "call_id", c.ID, "err", err)
		return
	}
	c, err = s.change(ctx, c.ID, func(c *Call) error {
		switch {
		case c.State != Running:
			return errKeep
		case running:
			c.RoomLost = false
			c.compare(people, asOf)
		case c.RoomLost:
			c.stop(Finished, s.now())
		default:
			c.RoomLost = true
		}
		return nil
	})
	switch {
	case errors.Is(err, errKeep):
	case err != nil:
		s.log.WarnContext(ctx, "cannot save what is in a room", "call_id", c.ID, "err", err)
	case c.State == Ending:
		s.finish(ctx, c)
	}
}
