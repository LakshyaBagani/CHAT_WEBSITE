package call

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"golang.org/x/sync/errgroup"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
)

const (
	maxTasks = 256
	// tellWait limits telling people about one step of a call.
	tellWait = 5 * time.Second
	// endWait limits all work of one timer. It is less than retryAfter, so two
	// servers do not work on the same call.
	endWait = 8 * time.Second

	tokenLife = 10 * time.Minute // LiveKit
	// maxSignal is the largest payload of Signal.
	maxSignal = 32 << 10
)

// Deps are the parts that a Service uses.
type Deps struct {
	Store  Store
	ACLs   ACLs
	People People
	Groups Groups
	Sender Sender
	Pusher Pusher
	Missed Missed
	Rooms  Rooms
	Relay  Relay
}

// Limits are the settings of the rules.
type Limits struct {
	RingFor        time.Duration
	MaxPeople      int // in one group call
	MaxRingMembers int // a larger group does not ring
}

// Service has the rules of calls. Any server can handle any step of a call:
// all state is in the Store.
type Service struct {
	Deps
	limits  Limits
	now     func() time.Time
	tasks   *tasks
	metrics *Metrics
	log     *slog.Logger
}

// NewService makes a service. Call Wait after its last use.
func NewService(d Deps, l Limits, now func() time.Time, m *Metrics, log *slog.Logger) *Service {
	return &Service{Deps: d, limits: l, now: now, tasks: newTasks(maxTasks), metrics: m, log: log}
}

// Wait returns when the work behind all answered requests is done. That takes
// a few seconds at most.
func (s *Service) Wait() { s.tasks.wait() }

// errKeep stops a change without saving.
var errKeep = errors.New("nothing to save")

// change loads a call, lets f change it, and saves it. If somebody else changed
// the call in between, it starts again. Each time somebody has made progress,
// so this ends. f can return an error to save nothing.
func (s *Service) change(ctx context.Context, id ID, f func(*Call) error) (Call, error) {
	for {
		c, err := s.Store.Load(ctx, id)
		if err != nil {
			return Call{}, err
		}
		before := c.State
		if err := f(&c); err != nil {
			return c, err
		}
		saved, err := s.Store.Save(ctx, c)
		if err != nil {
			return Call{}, err
		}
		if saved {
			s.metrics.moved(before, c, s.now())
			return c, nil
		}
		if err := ctx.Err(); err != nil {
			return Call{}, err
		}
	}
}

// Start rings the other person or the group. A repeat with the same id gives
// the same answer, and rings again in case the first try stopped half-way.
func (s *Service) Start(ctx context.Context, caller Device, id ID, chat Chat, video bool) (Started, error) {
	for {
		c, err := s.Store.Load(ctx, id)
		if err == nil {
			return s.startAgain(ctx, c, caller, chat)
		}
		if !errors.Is(err, ErrNotFound) {
			return Started{}, fmt.Errorf("start: %w", err)
		}
		var refused *Started
		if chat.Kind == Group {
			c, refused, err = s.prepareGroup(ctx, caller, id, chat.Group, video)
		} else {
			c, refused, err = s.prepareDirect(ctx, caller, id, chat.Person, video)
		}
		if err != nil {
			return Started{}, fmt.Errorf("start: %w", err)
		}
		if refused != nil {
			return *refused, nil
		}
		created, running, err := s.Store.Create(ctx, c)
		switch {
		case err != nil:
			return Started{}, fmt.Errorf("start: %w", err)
		case running != nil:
			return Started{Result: AlreadyRunning, Call: *running}, nil
		case !created:
			continue // the same id was started just now
		}
		s.metrics.created(c)
		return s.started(ctx, c)
	}
}

// Chat is the other person or the group that is called.
type Chat struct {
	Kind   Kind
	Person UserID
	Group  GroupID
}

func (c *Call) isWith(chat Chat) bool {
	return c.Kind == chat.Kind && c.Group == chat.Group && c.Callee.User == chat.Person
}

func (s *Service) startAgain(ctx context.Context, c Call, caller Device, chat Chat) (Started, error) {
	switch {
	case c.Caller != caller || !c.isWith(chat):
		return Started{Result: NotAllowed, Call: c.ID}, nil
	case c.IsOver():
		return Started{Result: Ended, Call: c.ID}, nil
	}
	if c.Kind == Group {
		if err := s.Rooms.Ensure(ctx, c.ID, s.limits.MaxPeople); err != nil {
			return Started{}, fmt.Errorf("start: %w", err)
		}
	}
	return s.started(ctx, c)
}

// started tells the others in the background and answers the caller.
func (s *Service) started(ctx context.Context, c Call) (Started, error) {
	access, err := s.access(c, c.Caller.User)
	if err != nil {
		return Started{}, fmt.Errorf("start: %w", err)
	}
	s.tasks.start(ctx, tellWait, func(ctx context.Context) {
		switch {
		case c.Kind == Direct && c.State == Running:
			// The caller asks again, so it may have missed the answer.
			s.tellAccepted(ctx, c)
		case c.RingUntil.IsZero():
			s.announce(ctx, c, true)
		default:
			s.ring(ctx, c)
		}
	})
	return Started{Result: OK, Call: c.ID, Access: access, RingUntil: c.RingUntil}, nil
}

func (s *Service) prepareDirect(ctx context.Context, caller Device, id ID, callee UserID, video bool) (Call, *Started, error) {
	notAllowed := &Started{Result: NotAllowed, Call: id}
	if callee == caller.User {
		return Call{}, notAllowed, nil
	}
	acls, err := s.users(ctx, UserQuery{caller.User, callee}, UserQuery{callee, caller.User})
	if err != nil {
		return Call{}, nil, err
	}
	me, them := acls[0], acls[1]
	if !me.Active || !them.Active || me.Blocked {
		return Call{}, notAllowed, nil
	}
	return newDirect(id, caller, callee, video, them.Blocked, s.now(), s.limits.RingFor), nil, nil
}

func (s *Service) prepareGroup(ctx context.Context, caller Device, id ID, g GroupID, video bool) (Call, *Started, error) {
	var me []UserACL
	var acl GroupACL
	var both errgroup.Group
	both.Go(func() (err error) { me, err = s.users(ctx, UserQuery{User: caller.User}); return err })
	both.Go(func() (err error) { acl, err = s.group(ctx, g); return err })
	if err := both.Wait(); err != nil {
		return Call{}, nil, err
	}
	if !me[0].Active || !acl.Members[caller.User] {
		return Call{}, &Started{Result: NotAllowed, Call: id}, nil
	}
	// Create checks this again. Here it saves making a room for nothing.
	if running, err := s.runningIn(ctx, g); err != nil {
		return Call{}, nil, err
	} else if running != nil && running.ID != id {
		return Call{}, &Started{Result: AlreadyRunning, Call: running.ID}, nil
	}
	// Before the call is saved: a room without a call closes by itself.
	if err := s.Rooms.Ensure(ctx, id, s.limits.MaxPeople); err != nil {
		return Call{}, nil, err
	}
	var rung []UserID
	if len(acl.Members) <= s.limits.MaxRingMembers {
		rung = []UserID{}
		for u := range acl.Members {
			if u != caller.User {
				rung = append(rung, u)
			}
		}
	}
	return newGroup(id, caller, g, video, rung, s.now(), s.limits.RingFor), nil, nil
}

// runningIn returns the call of a group that people can join, or nil.
func (s *Service) runningIn(ctx context.Context, g GroupID) (*Call, error) {
	id, err := s.Store.Running(ctx, g)
	if err != nil || id == nil {
		return nil, err
	}
	c, err := s.Store.Load(ctx, *id)
	if errors.Is(err, ErrNotFound) || err == nil && c.IsOver() {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

// ReportRinging tells the caller that a device of the other person rings.
func (s *Service) ReportRinging(ctx context.Context, who Device, id ID) error {
	c, err := s.Store.Load(ctx, id)
	if err != nil {
		return fmt.Errorf("report ringing: %w", err)
	}
	for _, u := range c.ringing() {
		if u != who.User {
			continue
		}
		_, err := s.Sender.SendOnce(ctx, []Target{{User: c.Caller.User, Device: c.Caller.ID}}, ringingEvent(c, u))
		if err != nil {
			return fmt.Errorf("report ringing: %w", err)
		}
	}
	return nil
}

// Accept answers a call. Of several devices of one person, the first one wins.
func (s *Service) Accept(ctx context.Context, who Device, id ID) (Joined, error) {
	c, err := s.Store.Load(ctx, id)
	if err != nil {
		return Joined{}, fmt.Errorf("accept: %w", err)
	}
	if c.Kind == Group {
		return s.enter(ctx, c, who, false)
	}
	switch {
	case who.User == c.Caller.User:
		return Joined{Result: NotAllowed}, nil
	case who.User != c.Callee.User || c.Blocked:
		return Joined{}, fmt.Errorf("accept: %w", ErrNotFound)
	}
	var result Result
	c, err = s.change(ctx, id, func(c *Call) error {
		if result = c.answer(who); result != OK {
			return errKeep
		}
		return nil
	})
	if errors.Is(err, errKeep) {
		return Joined{Result: result}, nil
	}
	if err != nil {
		return Joined{}, fmt.Errorf("accept: %w", err)
	}
	access, err := s.access(c, who.User)
	if err != nil {
		return Joined{}, fmt.Errorf("accept: %w", err)
	}
	s.tasks.start(ctx, tellWait, func(ctx context.Context) {
		s.tellAccepted(ctx, c)
		s.stopRinging(ctx, c, []UserID{who.User}, false)
	})
	return Joined{Result: OK, Access: access, Peer: &c.Caller}, nil
}

// Join enters a running group call, also again after its media server was lost
// or from another device.
func (s *Service) Join(ctx context.Context, who Device, id ID) (Joined, error) {
	c, err := s.Store.Load(ctx, id)
	if err != nil {
		return Joined{}, fmt.Errorf("join: %w", err)
	}
	if c.Kind != Group {
		return Joined{Result: NotAllowed}, nil
	}
	return s.enter(ctx, c, who, true)
}

func (s *Service) enter(ctx context.Context, c Call, who Device, replace bool) (Joined, error) {
	acl, err := s.group(ctx, c.Group, who.User)
	if err != nil {
		return Joined{}, fmt.Errorf("join: %w", err)
	}
	if !acl.Members[who.User] {
		return Joined{Result: NotAllowed}, nil
	}
	if c.IsOver() {
		return Joined{Result: Ended}, nil
	}
	// Before the change: when the end of the old room is handled in between,
	// either the new room is seen, or the change below finds the call ended.
	if err := s.Rooms.Ensure(ctx, c.ID, s.limits.MaxPeople); err != nil {
		return Joined{}, fmt.Errorf("join: %w", err)
	}
	var result Result
	wasRung := false
	c, err = s.change(ctx, c.ID, func(c *Call) error {
		wasRung = c.People[who.User].State == Rung
		if result = c.enter(who, replace, s.limits.MaxPeople); result != OK {
			return errKeep
		}
		return nil
	})
	if errors.Is(err, errKeep) {
		return Joined{Result: result}, nil
	}
	if err != nil {
		return Joined{}, fmt.Errorf("join: %w", err)
	}
	access, err := s.access(c, who.User)
	if err != nil {
		return Joined{}, fmt.Errorf("join: %w", err)
	}
	// A repeated Accept does it again, in case the first one stopped half-way.
	if wasRung || !replace {
		s.tasks.start(ctx, tellWait, func(ctx context.Context) {
			s.stopRinging(ctx, c, []UserID{who.User}, false)
		})
	}
	return Joined{Result: OK, Access: access}, nil
}

// Decline stops the ringing on all devices of this person. It ends a direct
// call. Declining a call that no longer rings does nothing.
func (s *Service) Decline(ctx context.Context, who Device, id ID, busy bool) error {
	reason := Declined
	if busy {
		reason = Busy
	}
	c, err := s.change(ctx, id, func(c *Call) error {
		if c.Kind == Group {
			if _, in := c.People[who.User]; !in {
				return ErrNotAllowed
			}
			if c.People[who.User].State != Rung {
				return errKeep
			}
			c.refuse(who.User, reason)
			return nil
		}
		if who.User != c.Callee.User || c.Blocked {
			return ErrNotAllowed
		}
		if c.State != Ringing {
			return errKeep
		}
		c.stop(reason, s.now())
		return nil
	})
	switch {
	case errors.Is(err, errKeep):
		return nil
	case err != nil:
		return fmt.Errorf("decline: %w", err)
	case c.Kind == Direct:
		s.finishLater(ctx, c)
	default:
		s.tasks.start(ctx, tellWait, func(ctx context.Context) {
			s.stopRingingFor(ctx, c, []UserID{who.User}, reason, false)
		})
	}
	return nil
}

// Hangup ends a direct call, or takes one person out of a group call. The
// caller cancels a call that nobody has answered yet.
func (s *Service) Hangup(ctx context.Context, who Device, id ID) error {
	leaves := false
	c, err := s.change(ctx, id, func(c *Call) error {
		leaves = false
		if c.Kind == Group {
			if _, in := c.People[who.User]; !in {
				return ErrNotAllowed
			}
			// Another device of this person may have taken over the call.
			leaves = c.hangUp(who)
			if c.State == Ringing && who == c.Caller && c.People[who.User].Device == who.ID {
				// Also when the media server was faster to say that they left.
				leaves = true
				c.stop(Cancelled, s.now())
			}
			if !leaves {
				return errKeep
			}
			return nil
		}
		switch {
		case who == c.Caller:
			if c.IsOver() {
				return errKeep
			}
			if c.State == Ringing {
				c.stop(Cancelled, s.now())
				return nil
			}
		case who.User != c.Callee.User || c.Blocked:
			return ErrNotAllowed
		case c.IsOver():
			return errKeep
		case c.State == Ringing: // its Accept did not get through
			c.stop(Declined, s.now())
			return nil
		case who != c.Callee:
			return ErrNotAllowed
		}
		c.stop(Finished, s.now())
		return nil
	})
	if err != nil && !errors.Is(err, errKeep) {
		return fmt.Errorf("hang up: %w", err)
	}
	if c.Kind == Direct {
		if c.State == Ending && err == nil {
			s.finishLater(ctx, c)
		}
		if c.State == Over && c.Reason == Finished {
			// Also for a repeat: the first try may have stopped before this.
			s.tellHungUp(ctx, c, who)
		}
		return nil
	}
	if leaves {
		if c.IsOver() {
			s.finishLater(ctx, c)
		}
		if err := s.Rooms.Remove(ctx, id, who.User); err != nil {
			// The app leaves the room as well.
			s.log.WarnContext(ctx, "cannot take a person out of the room", "call_id", id, "err", err)
		}
	}
	return nil
}

func (s *Service) tellHungUp(ctx context.Context, c Call, who Device) {
	other := c.Caller
	if who == c.Caller {
		other = c.Callee
	}
	s.tasks.start(ctx, tellWait, func(ctx context.Context) {
		s.tell(ctx, c, "call.stopped", []Target{{User: other.User, Device: other.ID}}, stoppedEvent(c, Finished))
	})
}

// Signal passes WebRTC data between the two devices of an answered direct call.
func (s *Service) Signal(ctx context.Context, from Device, id ID, payload []byte) (Result, error) {
	if len(payload) > maxSignal {
		return NotAllowed, nil
	}
	c, err := s.Store.Load(ctx, id)
	if err != nil {
		return 0, fmt.Errorf("signal: %w", err)
	}
	if c.Kind != Direct || from != c.Caller && from != c.Callee {
		return NotAllowed, nil
	}
	switch {
	case c.IsOver():
		return Ended, nil
	case c.State != Running:
		return NotAllowed, nil
	}
	to := c.Caller
	if from == c.Caller {
		to = c.Callee
	}
	reached, err := s.Sender.SendOnce(ctx, []Target{{User: to.User, Device: to.ID}}, &connectionv1.ServerEvent{
		Event: &connectionv1.ServerEvent_CallSignal{CallSignal: &connectionv1.CallSignal{
			CallId: id.String(), FromUserId: from.User.String(), FromDeviceId: from.ID.String(), Payload: payload,
		}},
	})
	if err != nil {
		return 0, fmt.Errorf("signal: %w", err)
	}
	if len(reached) == 0 {
		return 0, fmt.Errorf("signal: %w", ErrNotReached) // it may be reconnecting
	}
	return OK, nil
}

// Active returns the running call of a group for one of its members, or nil.
func (s *Service) Active(ctx context.Context, u UserID, g GroupID) (*Active, error) {
	acl, err := s.group(ctx, g, u)
	if err != nil {
		return nil, fmt.Errorf("active call: %w", err)
	}
	if !acl.Members[u] {
		return nil, fmt.Errorf("active call: %w", ErrNotAllowed)
	}
	c, err := s.runningIn(ctx, g)
	if err != nil {
		return nil, fmt.Errorf("active call: %w", err)
	}
	if c == nil {
		return nil, nil
	}
	return &Active{Call: c.ID, Caller: c.Caller.User, Video: c.Video, Participants: c.peopleIn(Inside)}, nil
}

// Renew gives new access to a device that is in the call.
func (s *Service) Renew(ctx context.Context, who Device, id ID) (*Access, error) {
	c, err := s.Store.Load(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("renew access: %w", err)
	}
	if c.IsOver() || !c.has(who) {
		return nil, fmt.Errorf("renew access: %w", ErrNotFound)
	}
	if c.Kind == Group {
		acl, err := s.group(ctx, c.Group, who.User)
		if err != nil {
			return nil, fmt.Errorf("renew access: %w", err)
		}
		if !acl.Members[who.User] {
			return nil, fmt.Errorf("renew access: %w", ErrNotFound)
		}
	}
	return s.access(c, who.User)
}

// has reports whether the device takes part in the call now.
func (c *Call) has(d Device) bool {
	if c.Kind == Direct {
		return d == c.Caller || d == c.Callee
	}
	p := c.People[d.User]
	return p.Device == d.ID && (p.State == Answered || p.State == Inside)
}

func (s *Service) access(c Call, u UserID) (*Access, error) {
	if c.Kind == Direct {
		ice := s.Relay.Access(u, s.now())
		return &Access{ICE: &ice}, nil
	}
	pass, err := s.Rooms.Token(c.ID, u, tokenLife)
	if err != nil {
		return nil, err
	}
	return &Access{LiveKit: &pass}, nil
}

// users reads blocks from the copy, and asks the owner for what is missing.
func (s *Service) users(ctx context.Context, qs ...UserQuery) ([]UserACL, error) {
	acls, err := s.ACLs.Users(ctx, qs)
	if err != nil {
		return nil, err
	}
	var g errgroup.Group
	for i := range acls {
		if !acls[i].Known {
			g.Go(func() (err error) { acls[i], err = s.People.LoadUser(ctx, qs[i]); return err })
		}
	}
	return acls, g.Wait()
}

// group is users for the members of a group.
func (s *Service) group(ctx context.Context, id GroupID, of ...UserID) (GroupACL, error) {
	acl, err := s.ACLs.Group(ctx, id, of...)
	if err != nil || acl.Known {
		return acl, err
	}
	return s.Groups.LoadGroup(ctx, id)
}
