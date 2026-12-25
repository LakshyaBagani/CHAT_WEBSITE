package login

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	// WebLife is how long a website stays logged in without being used.
	WebLife = 7 * 24 * time.Hour
	// repeatWithin is how long the token before the current one is accepted, in
	// case the answer got lost or two browser tabs refresh at once.
	repeatWithin = time.Minute
	saltBytes    = 32
)

// Session is what a device gets when it logs in or refreshes.
type Session struct {
	Caller         user.Caller
	Access         logging.Token
	AccessExpires  time.Time
	Refresh        logging.Token
	RefreshExpires *time.Time // nil for phones
	NewUser        bool       // this login made the account
	OldPhone       bool       // the previous phone is still logged in
}

// Sessions creates the sessions of devices and their tokens.
type Sessions struct {
	keys *Keys
	key  logging.Secret
}

// NewSessions uses key, a server secret, for refresh tokens.
func NewSessions(keys *Keys, key logging.Secret) *Sessions { return &Sessions{keys: keys, key: key} }

// Open logs an active device in. If it is logged in already, for example
// because the first answer got lost, it gets its current refresh token again.
// The user must be locked.
func (s *Sessions) Open(ctx context.Context, tx *postgres.Tx, d user.Device, now time.Time) (Session, error) {
	current, err := tx.Session(ctx, d.ID)
	if errors.Is(err, postgres.ErrNotFound) {
		current = postgres.Session{Device: d.ID, Salt: make([]byte, saltBytes), Generation: 1, RotatedAt: now}
		if _, err := rand.Read(current.Salt); err != nil {
			return Session{}, fmt.Errorf("session salt: %w", err)
		}
		if d.Kind == user.Web {
			current.ExpiresAt = new(now.Add(WebLife))
		}
		err = tx.SaveSession(ctx, current)
	}
	if err != nil {
		return Session{}, err
	}
	return s.answer(ctx, tx, d, current, now)
}

func (s *Sessions) answer(ctx context.Context, tx *postgres.Tx, d user.Device, current postgres.Session, now time.Time) (Session, error) {
	caller := user.Caller{User: d.User, Device: d.ID, Kind: d.Kind}
	access, expires, err := s.keys.access(caller, now)
	if err != nil {
		return Session{}, err
	}
	devices, err := tx.Devices(ctx, d.User)
	if err != nil {
		return Session{}, err
	}
	return Session{
		Caller: caller, Access: access, AccessExpires: expires,
		Refresh:        logging.NewSecret(s.refreshToken(d.ID, current.Generation, current.Salt)),
		RefreshExpires: current.ExpiresAt,
		OldPhone:       d.Kind == user.Phone && d.Incoming && mainPhone(devices) != nil,
	}, nil
}

// refreshToken makes <device id>.<generation>.<HMAC>. It can always be made
// again, so it is not stored.
func (s *Sessions) refreshToken(d user.DeviceID, generation int64, salt []byte) string {
	body := d.String() + "." + strconv.FormatInt(generation, 10)
	h := hmac.New(sha256.New, append([]byte(s.key.Reveal()), salt...))
	h.Write([]byte(body))
	return body + "." + base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

// parseRefresh reads the parts that are not secret.
func parseRefresh(token logging.Token) (d user.DeviceID, generation int64, err error) {
	parts := strings.Split(token.Reveal(), ".")
	if len(parts) != 3 {
		return d, 0, errors.New("not a refresh token")
	}
	if d, err = user.ParseID[user.DeviceID](parts[0]); err != nil {
		return d, 0, errors.New("not a refresh token")
	}
	if generation, err = strconv.ParseInt(parts[1], 10, 64); err != nil {
		return d, 0, errors.New("not a refresh token")
	}
	return d, generation, nil
}

// verdict is what a refresh token is worth.
type verdict int

const (
	invalid verdict = iota // wrong or expired
	rotate                 // the current token: make a new one
	repeat                 // the one before, a moment ago: give the current one again
	copied                 // an old token: somebody else has it too
)

func (s *Sessions) judge(token logging.Token, generation int64, current postgres.Session, now time.Time) verdict {
	want := s.refreshToken(current.Device, generation, current.Salt)
	switch {
	case !hmac.Equal([]byte(want), []byte(token.Reveal())),
		generation > current.Generation,
		current.ExpiresAt != nil && !now.Before(*current.ExpiresAt):
		return invalid
	case generation == current.Generation:
		return rotate
	case generation == current.Generation-1 && now.Sub(current.RotatedAt) < repeatWithin:
		return repeat
	default:
		return copied
	}
}
