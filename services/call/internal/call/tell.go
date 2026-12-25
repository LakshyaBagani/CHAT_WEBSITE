package call

import (
	"context"
	"slices"

	"golang.org/x/sync/errgroup"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
)

const phoneLookups = 16 // at once

// ChatFor names the chat of the call as the people who are called see it.
func (c *Call) ChatFor() *commonv1.ChatRef {
	if c.Kind == Group {
		return &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_GROUP, Id: c.Group.String()}
	}
	return &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: c.Caller.User.String()}
}

func incomingEvent(c Call) *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallIncoming{CallIncoming: &connectionv1.CallIncoming{
		CallId: c.ID.String(), Chat: c.ChatFor(), CallerId: c.Caller.User.String(), Video: c.Video, ExpiresAtMs: c.RingUntil.UnixMilli(),
	}}}
}

func ringingEvent(c Call, u UserID) *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallRinging{CallRinging: &connectionv1.CallRinging{
		CallId: c.ID.String(), UserId: u.String(),
	}}}
}

func acceptedEvent(c Call) *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallAccepted{CallAccepted: &connectionv1.CallAccepted{
		CallId: c.ID.String(), UserId: c.Callee.User.String(), DeviceId: c.Callee.ID.String(),
	}}}
}

var stopReasons = map[Reason]connectionv1.CallStopReason{
	Elsewhere: connectionv1.CallStopReason_CALL_STOP_REASON_ANSWERED_ELSEWHERE,
	Declined:  connectionv1.CallStopReason_CALL_STOP_REASON_DECLINED,
	Busy:      connectionv1.CallStopReason_CALL_STOP_REASON_BUSY,
	NoAnswer:  connectionv1.CallStopReason_CALL_STOP_REASON_NO_ANSWER,
	Cancelled: connectionv1.CallStopReason_CALL_STOP_REASON_CANCELLED,
	Finished:  connectionv1.CallStopReason_CALL_STOP_REASON_ENDED,
}

func stoppedEvent(c Call, r Reason) *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallStopped{CallStopped: &connectionv1.CallStopped{
		CallId: c.ID.String(), Reason: stopReasons[r],
	}}}
}

// tell sends an event to devices. Only connected ones can get it, so a failure
// is logged and not returned.
func (s *Service) tell(ctx context.Context, c Call, what string, to []Target, e *connectionv1.ServerEvent) (reached []Device) {
	for part := range slices.Chunk(to, MaxTargets) {
		got, err := s.Sender.Send(ctx, part, e)
		if err != nil {
			s.log.WarnContext(ctx, "cannot tell devices about a call", "call_id", c.ID, "event", what, "err", err)
		}
		reached = append(reached, got...)
	}
	return reached
}

func (s *Service) tellAccepted(ctx context.Context, c Call) {
	s.tell(ctx, c, "call.accepted", []Target{{User: c.Caller.User, Device: c.Caller.ID}}, acceptedEvent(c))
}

// ring rings all devices of the people who are called. Whoever has no
// connected phone gets a push as well.
func (s *Service) ring(ctx context.Context, c Call) {
	called := c.ringing()
	if len(called) == 0 {
		return
	}
	to := make([]Target, len(called))
	for i, u := range called {
		to[i] = Target{User: u}
	}
	reached := s.tell(ctx, c, "call.incoming", to, incomingEvent(c))
	if asleep := s.withoutPhone(ctx, called, reached); len(asleep) > 0 {
		if err := s.Pusher.Ring(ctx, c, asleep); err != nil {
			s.log.WarnContext(ctx, "cannot send a ring push", "call_id", c.ID, "err", err)
		}
	}

	// The call can have stopped in the meantime. Then "stopped" may have come
	// before "incoming", and must be said again.
	now, err := s.Store.Load(ctx, c.ID)
	if err != nil {
		s.log.WarnContext(ctx, "cannot look at a call again", "call_id", c.ID, "err", err)
		return
	}
	still := now.ringing()
	quiet := slices.DeleteFunc(slices.Clone(called), func(u UserID) bool { return slices.Contains(still, u) })
	s.stopRinging(ctx, now, quiet, true)
}

// withoutPhone returns the users none of whose phones was reached. If that is
// not known, a push too many does no harm: the phone sees the same call.
func (s *Service) withoutPhone(ctx context.Context, us []UserID, reached []Device) []UserID {
	got := map[UserID][]DeviceID{}
	for _, d := range reached {
		got[d.User] = append(got[d.User], d.ID)
	}
	awake := make([]bool, len(us))
	var g errgroup.Group
	g.SetLimit(phoneLookups)
	for i, u := range us {
		if len(got[u]) == 0 {
			continue
		}
		g.Go(func() error {
			phones, err := s.People.Phones(ctx, u)
			if err != nil {
				s.log.WarnContext(ctx, "cannot load the devices of a user", "err", err)
			}
			awake[i] = slices.ContainsFunc(got[u], func(d DeviceID) bool { return slices.Contains(phones, d) })
			return nil
		})
	}
	_ = g.Wait() // the functions return no error
	var asleep []UserID
	for i, u := range us {
		if !awake[i] {
			asleep = append(asleep, u)
		}
	}
	return asleep
}

// stopRinging tells people who no longer ring why. The device that answered is
// left out.
func (s *Service) stopRinging(ctx context.Context, c Call, us []UserID, again bool) {
	by := map[Reason][]UserID{}
	for _, u := range us {
		r := c.reasonFor(u)
		by[r] = append(by[r], u)
	}
	for r, us := range by {
		s.stopRingingFor(ctx, c, us, r, again)
	}
}

func (s *Service) stopRingingFor(ctx context.Context, c Call, us []UserID, r Reason, again bool) {
	if len(us) == 0 {
		return
	}
	to := make([]Target, len(us))
	for i, u := range us {
		to[i] = Target{User: u}
		if r == Elsewhere {
			to[i].Except = c.deviceOf(u)
		}
	}
	s.tell(ctx, c, "call.stopped", to, stoppedEvent(c, r))
	if err := s.Pusher.StopRing(ctx, c, us, again); err != nil {
		s.log.WarnContext(ctx, "cannot stop the ringing of phones", "call_id", c.ID, "err", err)
	}
}

func (c *Call) deviceOf(u UserID) DeviceID {
	if c.Kind == Direct {
		return c.Callee.ID
	}
	return c.People[u].Device
}

// reasonFor says why a call no longer rings for one person.
func (c *Call) reasonFor(u UserID) Reason {
	if c.Kind == Direct {
		if c.State == Running {
			return Elsewhere
		}
		return c.Reason
	}
	switch p := c.People[u]; {
	case p.State == Answered || p.State == Inside:
		return Elsewhere
	case p.State == Refused:
		return Declined
	case c.IsOver():
		return c.Reason
	case p.State == Unnoted:
		return NoAnswer
	}
	return Finished
}

// announce shows or hides "Join call" for all members of the group.
func (s *Service) announce(ctx context.Context, c Call, active bool) {
	acl, err := s.group(ctx, c.Group)
	if err != nil {
		s.log.WarnContext(ctx, "cannot load the members of a group", "call_id", c.ID, "err", err)
		return
	}
	to := make([]Target, 0, len(acl.Members))
	for u := range acl.Members {
		t := Target{User: u}
		if u == c.Caller.User && active {
			t.Except = c.Caller.ID
		}
		to = append(to, t)
	}
	s.tell(ctx, c, "call.available", to, &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_CallAvailable{
		CallAvailable: &connectionv1.CallAvailable{CallId: c.ID.String(), GroupId: c.Group.String(),
			CallerId: c.Caller.User.String(), Video: c.Video, Active: active},
	}})
}
