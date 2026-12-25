package presence

import (
	"context"
	"slices"

	"golang.org/x/sync/errgroup"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
)

// update is one event for some devices.
type update struct {
	to    []Device
	event *connectionv1.ServerEvent
}

// send delivers updates, a limited number at the same time. What fails is lost.
func (s *Service) send(ctx context.Context, k kind, updates []update) {
	var g errgroup.Group
	g.SetLimit(maxAtOnce)
	for _, u := range updates {
		for to := range slices.Chunk(u.to, MaxTargets) {
			g.Go(func() error {
				reached, err := s.Sender.Send(ctx, to, u.event)
				if err != nil {
					s.drop(ctx, reasonConnection, err)
					return nil
				}
				s.metrics.updates.WithLabelValues(string(k)).Add(float64(reached))
				return nil
			})
		}
	}
	_ = g.Wait() // the functions return no error
}

// Proto is the state in the form that Connection passes to the app.
func (s State) Proto(u UserID) *connectionv1.PresenceUpdate {
	p := &connectionv1.PresenceUpdate{UserId: u.String(), Online: s.Online}
	if !s.LastSeen.IsZero() {
		p.LastSeenMs = s.LastSeen.UnixMilli()
	}
	return p
}

func presenceEvent(u UserID, s State) *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Presence{Presence: s.Proto(u)}}
}

// typingEvent names the chat as the people who get the event see it.
func typingEvent(u UserID, c Chat, k connectionv1.TypingKind) *connectionv1.ServerEvent {
	chatKind := commonv1.ChatKind_CHAT_KIND_DIRECT
	if c.Kind == Group {
		chatKind = commonv1.ChatKind_CHAT_KIND_GROUP
	}
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Typing{Typing: &connectionv1.TypingUpdate{
		Chat: &commonv1.ChatRef{Kind: chatKind, Id: c.ID()}, UserId: u.String(), Kind: k,
	}}}
}
