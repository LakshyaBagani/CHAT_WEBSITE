package notification

import (
	"context"
	"encoding/hex"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const maxToken = 4096 // characters

// MuteFor is how long a chat is muted.
type MuteFor string

const (
	EightHours MuteFor = "8h"
	OneWeek    MuteFor = "1w"
	Always     MuteFor = "always"
)

// SettingsStore keeps tokens and mutes.
type SettingsStore interface {
	// SetPhone saves the token of a phone. The same token on another device is
	// removed there. ErrLoggedOut: the device or its user is gone.
	SetPhone(ctx context.Context, u UserID, p Phone, now time.Time) error
	// DeletePhone forgets the tokens of a device, which can set new ones.
	DeletePhone(ctx context.Context, u UserID, d DeviceID) error
	// Mutes returns the mutes that have not ended at now.
	Mutes(ctx context.Context, u UserID, now time.Time) ([]Mute, error)
	// SetMute saves a mute. ErrLoggedOut: the user is gone.
	SetMute(ctx context.Context, u UserID, chat Chat, until time.Time) error
	// EndMute ends a mute at now. It does nothing if the chat is not muted.
	EndMute(ctx context.Context, u UserID, chat Chat, now time.Time) error
	// RemoveDevice forgets the tokens of a device and refuses new ones.
	RemoveDevice(ctx context.Context, u UserID, d DeviceID, now time.Time) error
	// DeleteUser forgets the tokens and mutes of a user and refuses new ones.
	DeleteUser(ctx context.Context, u UserID, now time.Time) error
}

// ErrLoggedOut refuses an access token that has outlived its login.
var ErrLoggedOut error = Refuse(Unauthenticated, "Log in again.")

// Settings changes tokens and mutes.
type Settings struct {
	store   SettingsStore
	changed func()
	now     func() time.Time
}

// NewSettings makes the service. changed is called after a mute was changed; it
// must not block.
func NewSettings(store SettingsStore, changed func(), now func() time.Time) *Settings {
	return &Settings{store: store, changed: changed, now: now}
}

// SetPhone checks and saves the token of a phone.
func (s *Settings) SetPhone(ctx context.Context, u UserID, p Phone) error {
	switch p.Platform {
	case Android:
		p.Voip = logging.Token{} // only iPhones have one
		if !validText(p.Token.Reveal()) {
			return Refuse(Invalid, "token is not valid.")
		}
	case IOS:
		if !validHex(p.Token.Reveal()) {
			return Refuse(Invalid, "token is not valid.")
		}
		if !p.Voip.IsZero() && !validHex(p.Voip.Reveal()) {
			return Refuse(Invalid, "voip_token is not valid.")
		}
	default:
		return Refuse(Invalid, "platform must be android or ios.")
	}
	return s.store.SetPhone(ctx, u, p, s.now())
}

// validText accepts visible ASCII characters.
func validText(token string) bool {
	return token != "" && len(token) <= maxToken &&
		!strings.ContainsFunc(token, func(r rune) bool { return r <= ' ' || r > '~' })
}

// validHex accepts what Apple gives to apps. The token becomes part of a URL.
func validHex(token string) bool {
	_, err := hex.DecodeString(token)
	return err == nil && token != "" && len(token) <= maxToken
}

// DeletePhone stops pushes to a device until it sets a token again.
func (s *Settings) DeletePhone(ctx context.Context, u UserID, d DeviceID) error {
	return s.store.DeletePhone(ctx, u, d)
}

// RemoveDevice stops pushes to a device that logged out or was removed.
func (s *Settings) RemoveDevice(ctx context.Context, u UserID, d DeviceID) error {
	return s.store.RemoveDevice(ctx, u, d, s.now())
}

// DeleteUser forgets a deleted account.
func (s *Settings) DeleteUser(ctx context.Context, u UserID) error {
	return s.store.DeleteUser(ctx, u, s.now())
}

// Mutes lists the chats that are muted now.
func (s *Settings) Mutes(ctx context.Context, u UserID) ([]Mute, error) {
	return s.store.Mutes(ctx, u, s.now())
}

// Mute mutes a chat and returns until when.
func (s *Settings) Mute(ctx context.Context, u UserID, chat Chat, length MuteFor) (time.Time, error) {
	var until time.Time
	switch length {
	case EightHours:
		until = s.now().Add(8 * time.Hour)
	case OneWeek:
		until = s.now().Add(7 * 24 * time.Hour)
	case Always:
		until = Forever
	default:
		return until, Refuse(Invalid, "for must be 8h, 1w or always.")
	}
	if err := s.store.SetMute(ctx, u, chat, until); err != nil {
		return until, err
	}
	s.changed()
	return until, nil
}

// Unmute ends a mute.
func (s *Settings) Unmute(ctx context.Context, u UserID, chat Chat) error {
	if err := s.store.EndMute(ctx, u, chat, s.now()); err != nil {
		return err
	}
	s.changed()
	return nil
}
