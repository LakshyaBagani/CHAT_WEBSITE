package device

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/login"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/google/uuid"
)

const (
	linkLife       = 3 * time.Minute
	pollEvery      = 500 * time.Millisecond
	maxWebsites    = 3
	maxWrongCodes  = 5
	wrongCodesTime = 10 * time.Minute

	codeLength  = 8
	codeLetters = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789" // 32, without I, O, 0 and 1
)

// Links keeps link sessions. *redisstore.Store does; tests make it fail.
type Links interface {
	CreateLink(ctx context.Context, l redisstore.Link, ttl time.Duration) (created bool, err error)
	Link(ctx context.Context, id user.LinkID) (redisstore.Link, error)
	LinkByCode(ctx context.Context, code string) (user.LinkID, error)
	ApproveLink(ctx context.Context, id user.LinkID, u user.ID, d user.DeviceID) error
	CountLinkTry(ctx context.Context, u user.ID, window time.Duration) (tries int, left time.Duration, err error)
	UncountLinkTry(ctx context.Context, u user.ID) error
}

// NewLink is what a website shows while it waits for the phone. Whoever has
// Secret gets the login, so it is never part of QR.
type NewLink struct {
	ID        user.LinkID
	Secret    logging.Secret
	Code      logging.Secret
	QR        logging.Secret
	ExpiresAt time.Time
}

var errLinkOver = user.Refuse(user.CodeExpired, "The code is wrong or has expired.")

// StartLink opens a session for a website that wants to log in.
func (s *Service) StartLink(ctx context.Context, deviceName string) (NewLink, error) {
	random, err := uuid.NewRandom() // not a v7: the id must not be guessed
	if err != nil {
		return NewLink{}, fmt.Errorf("link id: %w", err)
	}
	id := user.LinkID{UUID: random}
	secretBytes := make([]byte, 32)
	if _, err := rand.Read(secretBytes); err != nil {
		return NewLink{}, fmt.Errorf("link secret: %w", err)
	}
	secret := base64.RawURLEncoding.EncodeToString(secretBytes)
	expires := s.Now().Add(linkLife)
	for range 3 { // a code in use is very rare
		code, err := newLinkCode()
		if err != nil {
			return NewLink{}, err
		}
		created, err := s.Links.CreateLink(ctx, redisstore.Link{ID: id, SecretHash: hashSecret(secret), Code: code, Name: deviceName}, linkLife)
		if err != nil {
			return NewLink{}, err
		}
		if created {
			return NewLink{
				ID: id, Secret: logging.NewSecret(secret), Code: logging.NewSecret(code),
				QR: logging.NewSecret(id.String() + "." + code), ExpiresAt: expires,
			}, nil
		}
	}
	return NewLink{}, errors.New("no free link code")
}

func newLinkCode() (string, error) {
	random := make([]byte, codeLength)
	if _, err := rand.Read(random); err != nil {
		return "", fmt.Errorf("link code: %w", err)
	}
	for i, b := range random {
		random[i] = codeLetters[int(b)%len(codeLetters)] // 256 is a multiple of 32
	}
	return string(random), nil
}

func hashSecret(secret string) []byte {
	sum := sha256.Sum256([]byte(secret))
	return sum[:]
}

// WaitLink waits until the phone has approved the session and returns the
// website's login. waiting is true if ctx or stop ended first.
func (s *Service) WaitLink(ctx context.Context, id user.LinkID, secret logging.Secret, stop <-chan struct{}) (session login.Session, waiting bool, err error) {
	tick := time.NewTicker(pollEvery)
	defer tick.Stop()
	for {
		link, err := s.Links.Link(ctx, id)
		if errors.Is(err, redisstore.ErrNotFound) ||
			err == nil && subtle.ConstantTimeCompare(link.SecretHash, hashSecret(secret.Reveal())) != 1 {
			return session, false, user.Refuse(user.NotFound, "The code has expired. Show a new one.")
		}
		if err != nil {
			if ctx.Err() != nil {
				return session, true, nil
			}
			return session, false, err
		}
		if link.Approved {
			// The wait can end now; the login must still be finished.
			session, err := s.openLink(context.WithoutCancel(ctx), link)
			return session, false, err
		}
		select {
		case <-tick.C:
		case <-stop:
			return session, true, nil
		case <-ctx.Done():
			return session, true, nil
		}
	}
}

// openLink logs in the website of an approved session.
func (s *Service) openLink(ctx context.Context, link redisstore.Link) (session login.Session, err error) {
	now := s.Now()
	err = s.DB.InTx(ctx, "link_open", func(ctx context.Context, tx *postgres.Tx) error {
		const over = "This device was removed."
		if _, err := tx.LockUser(ctx, link.User); err != nil {
			return orRefuse(err, user.NotFound, over)
		}
		d, err := tx.Device(ctx, link.User, link.Device)
		if err != nil {
			return orRefuse(err, user.NotFound, over)
		}
		if d.State != user.DeviceActive || d.Link == nil || *d.Link != link.ID {
			return user.Refuse(user.NotFound, over)
		}
		session, err = s.Sessions.Open(ctx, tx, d, now)
		return err
	})
	return session, err
}

// Approval is what the phone has read from the website: one of the two.
type Approval struct {
	QR   logging.Secret
	Code logging.Secret
}

// ApproveLink links the website whose code the phone has read. Repeating it goes
// on where it stopped.
func (s *Service) ApproveLink(ctx context.Context, c user.Caller, a Approval) (user.DeviceID, error) {
	link, err := s.findLink(ctx, c.User, a)
	if err != nil {
		return user.DeviceID{}, err
	}
	d, err := s.prepareWebsite(ctx, c.User, link)
	if err != nil {
		return user.DeviceID{}, err
	}
	if d.State == user.DevicePending {
		if err := s.Chat.RegisterDevice(ctx, c.User, d.ID, user.Web, nil); err != nil {
			return user.DeviceID{}, err
		}
		if err := s.activateWebsite(ctx, d); err != nil {
			return user.DeviceID{}, err
		}
	}
	err = s.Links.ApproveLink(ctx, link.ID, c.User, d.ID)
	if errors.Is(err, redisstore.ErrNotFound) {
		// Too late. The website never gets a session, so a job removes it.
		return user.DeviceID{}, errLinkOver
	}
	return d.ID, err
}

// findLink looks the session up. Wrong codes are limited for each user.
func (s *Service) findLink(ctx context.Context, u user.ID, a Approval) (redisstore.Link, error) {
	var none redisstore.Link
	tries, left, err := s.Links.CountLinkTry(ctx, u, wrongCodesTime)
	if err != nil {
		return none, err
	}
	if tries > maxWrongCodes+1 {
		return none, &user.Refusal{Code: user.RateLimited, Message: "Too many wrong codes. Wait before you try again.", RetryAfter: left}
	}

	id, code, err := s.readApproval(ctx, a)
	if err != nil {
		return none, err
	}
	link, err := s.Links.Link(ctx, id)
	if errors.Is(err, redisstore.ErrNotFound) {
		return none, errLinkOver
	}
	if err != nil {
		return none, err
	}
	if subtle.ConstantTimeCompare([]byte(link.Code), []byte(code)) != 1 || link.Approved && link.User != u {
		return none, errLinkOver
	}
	return link, s.Links.UncountLinkTry(ctx, u)
}

func (s *Service) readApproval(ctx context.Context, a Approval) (id user.LinkID, code string, err error) {
	if !a.QR.IsZero() {
		idText, code, _ := strings.Cut(a.QR.Reveal(), ".")
		if id, err = user.ParseID[user.LinkID](idText); err != nil {
			return id, "", errLinkOver
		}
		return id, code, nil
	}
	code = strings.ToUpper(a.Code.Reveal())
	if len(code) != codeLength || strings.Trim(code, codeLetters) != "" {
		return id, "", errLinkOver
	}
	id, err = s.Links.LinkByCode(ctx, code)
	if errors.Is(err, redisstore.ErrNotFound) {
		return id, "", errLinkOver
	}
	return id, code, err
}

// prepareWebsite adds the pending website, or finds the one of an earlier try.
func (s *Service) prepareWebsite(ctx context.Context, u user.ID, link redisstore.Link) (d user.Device, err error) {
	now := s.Now()
	err = s.DB.InTx(ctx, "link_prepare", func(ctx context.Context, tx *postgres.Tx) error {
		if _, err := tx.LockUser(ctx, u); err != nil {
			return orRefuse(err, user.Unauthenticated, "Log in again.")
		}
		d, err = tx.DeviceByLink(ctx, link.ID)
		if err == nil {
			if d.User != u || d.State != user.DevicePending && d.State != user.DeviceActive {
				return errLinkOver
			}
			return nil
		}
		if !errors.Is(err, postgres.ErrNotFound) {
			return err
		}
		if err := refuseFourth(ctx, tx, u); err != nil {
			return err
		}
		id, err := user.NewID[user.DeviceID]()
		if err != nil {
			return err
		}
		d = user.Device{ID: id, User: u, Kind: user.Web, State: user.DevicePending, Name: link.Name, Link: &link.ID, CreatedAt: now}
		// Another user can approve the same session at this moment. One wins.
		return orRefuse(tx.AddDevice(ctx, d), user.CodeExpired, errLinkOver.Message)
	})
	return d, err
}

func refuseFourth(ctx context.Context, tx *postgres.Tx, u user.ID) error {
	devices, err := tx.Devices(ctx, u)
	if err != nil {
		return err
	}
	websites := 0
	for _, d := range devices {
		if d.Kind == user.Web && d.State == user.DeviceActive {
			websites++
		}
	}
	if websites >= maxWebsites {
		return user.Refuse(user.TooManyDevices, "You can link at most 3 websites.")
	}
	return nil
}

// activateWebsite finishes the link after Chat knows the website. Pending
// websites do not count, so several can come here at once: the limit is checked
// again, and one too many is removed.
func (s *Service) activateWebsite(ctx context.Context, pending user.Device) error {
	now := s.Now()
	return s.DB.InTx(ctx, "link_activate", func(ctx context.Context, tx *postgres.Tx) error {
		if _, err := tx.LockUser(ctx, pending.User); err != nil {
			return orRefuse(err, user.Unauthenticated, "Log in again.")
		}
		d, err := tx.Device(ctx, pending.User, pending.ID)
		if err != nil {
			return orRefuse(err, user.CodeExpired, errLinkOver.Message)
		}
		switch d.State {
		case user.DeviceActive:
			return nil
		case user.DevicePending:
		default:
			return errLinkOver
		}
		if refused := refuseFourth(ctx, tx, d.User); errors.Is(refused, user.Refuse(user.TooManyDevices, "")) {
			err := tx.RemoveDevice(ctx, d.User, d.ID, userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_NEVER_ACTIVATED, now)
			if err != nil {
				return err
			}
			return postgres.Keep(refused)
		} else if refused != nil {
			return refused
		}
		return tx.ActivateDevice(ctx, d, now)
	})
}
