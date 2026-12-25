package notification

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
)

const (
	syncEvery = 5 * time.Second
	syncBatch = 256 // what Chat takes at once
)

// UnsyncedMutes are the changes that Chat does not have yet.
type UnsyncedMutes interface {
	// Alone runs fn unless another server is doing so.
	Alone(ctx context.Context, fn func(context.Context) error) error
	// Unsynced returns the next mutes after the given one, in a fixed order. nil:
	// from the start.
	Unsynced(ctx context.Context, after *Mute, limit int) ([]Mute, error)
	// MarkSynced notes the versions that Chat has.
	MarkSynced(ctx context.Context, list []Mute) error
}

// MuteEntry is a change on its way to the user's devices.
type MuteEntry struct {
	ID    uuid.UUID // the same when it is sent again
	User  UserID
	Chat  Chat
	Until int64 // milliseconds; 0: not muted, -1: always
}

// Log adds entries to users' logs in Chat. saved has one item for each entry;
// false means that it must be sent again.
type Log interface {
	Append(ctx context.Context, entries []MuteEntry) (saved []bool, err error)
}

// MuteSync tells the user's other devices about mutes, through Chat. One server
// does it at a time: so an older change never arrives after a newer one.
type MuteSync struct {
	store UnsyncedMutes
	chat  Log
	log   *slog.Logger
	now   func() time.Time
	wake  chan struct{}
}

// NewMuteSync makes the job. Run starts it.
func NewMuteSync(store UnsyncedMutes, chat Log, log *slog.Logger, now func() time.Time) *MuteSync {
	return &MuteSync{store: store, chat: chat, log: log, now: now, wake: make(chan struct{}, 1)}
}

// Wake says that a mute has changed. It never blocks.
func (s *MuteSync) Wake() {
	select {
	case s.wake <- struct{}{}:
	default: // it will look anyway
	}
}

// Run sends changes until ctx ends: at once after Wake, and every 5 seconds what
// is left.
func (s *MuteSync) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if err := s.store.Alone(ctx, s.sync); err != nil && ctx.Err() == nil {
			s.log.WarnContext(ctx, "mutes wait for Chat", "err", err)
		}
		select {
		case <-ctx.Done():
		case <-s.wake:
		case <-time.After(syncEvery):
		}
	}
}

// sync sends every change once.
func (s *MuteSync) sync(ctx context.Context) error {
	var last *Mute
	waiting := 0
	for {
		list, err := s.store.Unsynced(ctx, last, syncBatch)
		if err != nil {
			return err
		}
		if len(list) == 0 {
			break
		}
		now := s.now()
		entries := make([]MuteEntry, len(list))
		for i, m := range list {
			entries[i] = m.entry(now)
		}
		saved, err := s.chat.Append(ctx, entries)
		if err != nil {
			return err
		}
		if len(saved) != len(list) {
			return errors.New("chat did not answer for each mute")
		}
		var done []Mute
		for i, m := range list {
			if saved[i] {
				done = append(done, m)
			}
		}
		waiting += len(list) - len(done)
		if err := s.store.MarkSynced(ctx, done); err != nil {
			return err // they are sent again, with the same ids
		}
		if len(list) < syncBatch {
			break
		}
		last = &list[len(list)-1]
	}
	if waiting > 0 {
		return fmt.Errorf("chat could not save %d", waiting)
	}
	return nil
}

func (m Mute) entry(now time.Time) MuteEntry {
	name := fmt.Sprintf("mute %s %s %d", m.Chat.Kind, m.Chat.ID, m.Version)
	return MuteEntry{ID: uuid.NewSHA1(m.User.UUID, []byte(name)), User: m.User, Chat: m.Chat, Until: UntilMillis(m.Until, now)}
}

// UntilMillis is the end of a mute as the contracts write it: 0 if it is over,
// -1 for always.
func UntilMillis(until, now time.Time) int64 {
	switch {
	case until.Equal(Forever):
		return -1
	case !until.After(now):
		return 0
	}
	return until.UnixMilli()
}
