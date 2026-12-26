package login

import (
	"context"
	"errors"
	"log/slog"
	"time"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// ChatDevices makes Chat keep messages for a device. It must succeed before the
// device gets its tokens, or messages could be deleted without it.
type ChatDevices interface {
	RegisterDevice(ctx context.Context, u user.ID, d user.DeviceID, k user.DeviceKind, inheritFrom *user.DeviceID) error
}

// AclWriter copies a user's state and block list to Redis.
type AclWriter interface {
	Sync(ctx context.Context, u user.ID) error
}

// Deps are what the login needs.
type Deps struct {
	DB       *postgres.DB
	Codes    *Codes
	Sessions *Sessions
	Chat     ChatDevices
	Acl      AclWriter
	Metrics  *metrics.Metrics
	Log      *slog.Logger
	Now      func() time.Time
}

// Service logs phones in and out and refreshes the tokens of all devices.
type Service struct{ Deps }

// NewService makes it.
func NewService(d Deps) *Service { return &Service{d} }

// VerifyInput is a phone's try to log in.
type VerifyInput struct {
	Attempt
	DeviceName   string
	KeepOldPhone bool // copy the chats from the old phone first
}

// Verify checks a code and logs the phone in. If it stopped half-way, the same
// request goes on where it stopped, for as long as the code is valid.
func (s *Service) Verify(ctx context.Context, in VerifyInput) (Session, error) {
	session, err := s.verify(ctx, in)
	s.Metrics.Logins.WithLabelValues(result(err)).Inc()
	return session, err
}

func (s *Service) verify(ctx context.Context, in VerifyInput) (Session, error) {
	now := dbTime(s.Now())
	if err := s.Codes.Confirm(ctx, in.Attempt, postgres.Login, now); err != nil {
		return Session{}, err
	}
	var p prepared
	// A guess counts even if the caller hangs up while it is checked.
	err := s.DB.InTx(context.WithoutCancel(ctx), "login_prepare", func(ctx context.Context, tx *postgres.Tx) error {
		challenge, err := s.Codes.Check(ctx, tx, in.Attempt, postgres.Login, now)
		if err != nil {
			return err
		}
		if challenge.UsedAt != nil {
			p, err = resume(ctx, tx, challenge)
		} else {
			p, err = prepare(ctx, tx, challenge, in, now)
		}
		return err
	})
	if err != nil {
		return Session{}, err
	}
	if p.newUser {
		// Not needed for the login. A background job repeats it.
		if err := s.Acl.Sync(ctx, p.device.User); err != nil {
			s.Log.WarnContext(ctx, "the new user is not in Redis yet", logging.KeyUserID, p.device.User, "err", err)
		}
	}
	if p.device.State == user.DevicePending {
		if err := s.Chat.RegisterDevice(ctx, p.device.User, p.device.ID, user.Phone, p.inheritFrom); err != nil {
			return Session{}, err
		}
	}
	session, err := s.activate(ctx, p.device, now)
	session.NewUser = p.newUser
	return session, err
}

// prepared is a phone that waits for Chat.
type prepared struct {
	device      user.Device
	inheritFrom *user.DeviceID
	newUser     bool
}

// prepare finds or creates the user of the number and adds the pending phone.
func prepare(ctx context.Context, tx *postgres.Tx, c postgres.Challenge, in VerifyInput, now time.Time) (prepared, error) {
	account, created, err := findOrCreate(ctx, tx, c.Number, now)
	if err != nil {
		return prepared{}, err
	}
	devices, err := tx.Devices(ctx, account.ID)
	if err != nil {
		return prepared{}, err
	}
	d := user.Device{User: account.ID, Kind: user.Phone, State: user.DevicePending, Name: in.DeviceName,
		Install: &in.Install, Challenge: &c.ID, CreatedAt: now}
	if d.ID, err = user.NewID[user.DeviceID](); err != nil {
		return prepared{}, err
	}
	p := prepared{inheritFrom: previousPhone(devices), newUser: created}
	if in.KeepOldPhone {
		if d.Incoming, err = makeRoom(ctx, tx, devices, now); err != nil {
			return prepared{}, err
		}
	}
	p.device = d
	return p, tx.AddDevice(ctx, d)
}

// findOrCreate returns the locked account of a number. The lock on the number
// makes two first logins at once share one account.
func findOrCreate(ctx context.Context, tx *postgres.Tx, n user.Number, now time.Time) (a user.Account, created bool, err error) {
	if err := tx.LockNumber(ctx, n); err != nil {
		return a, false, err
	}
	id, err := tx.UserByNumber(ctx, n)
	if errors.Is(err, postgres.ErrNotFound) {
		created = true
		if id, err = user.NewID[user.ID](); err == nil {
			err = tx.CreateUser(ctx, id, n, now)
		}
	}
	if err != nil {
		return a, false, err
	}
	a, err = tx.LockUser(ctx, id)
	return a, created, err
}

// makeRoom lets a new phone come in beside the old one, and reports whether
// there is an old one. Only one phone can be coming in, so an earlier one goes.
func makeRoom(ctx context.Context, tx *postgres.Tx, devices []user.Device, now time.Time) (bool, error) {
	main := mainPhone(devices)
	for _, d := range devices {
		if d.Kind != user.Phone || !d.Incoming || d.State == user.DeviceLoggedOut {
			continue
		}
		if main == nil && d.State == user.DeviceActive {
			// Its old phone is gone, so this one is the old phone now.
			if err := tx.SetArrived(ctx, d.ID); err != nil {
				return false, err
			}
			main = &d
			continue
		}
		reason := userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_REPLACED_BY_NEW_PHONE
		if d.State == user.DevicePending {
			reason = userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_NEVER_ACTIVATED
		}
		if err := tx.RemoveDevice(ctx, d.User, d.ID, reason, now); err != nil {
			return false, err
		}
	}
	return main != nil, nil
}

// resume finds the phone that an earlier request with this code has added.
func resume(ctx context.Context, tx *postgres.Tx, c postgres.Challenge) (prepared, error) {
	d, err := tx.DeviceByChallenge(ctx, c.ID)
	if errors.Is(err, postgres.ErrNotFound) {
		return prepared{}, errCodeOver // the account was deleted since
	}
	if err != nil {
		return prepared{}, err
	}
	account, err := tx.LockUser(ctx, d.User)
	if errors.Is(err, postgres.ErrNotFound) {
		return prepared{}, errCodeOver
	}
	if err != nil {
		return prepared{}, err
	}
	devices, err := tx.Devices(ctx, d.User)
	if err != nil {
		return prepared{}, err
	}
	// The account was made in the transaction that first saw this code.
	return prepared{device: d, inheritFrom: previousPhone(devices), newUser: account.CreatedAt.Equal(*c.UsedAt)}, nil
}

// activate finishes the login after Chat knows the phone.
func (s *Service) activate(ctx context.Context, pending user.Device, now time.Time) (session Session, err error) {
	err = s.DB.InTx(ctx, "login_activate", func(ctx context.Context, tx *postgres.Tx) error {
		if _, err := tx.LockUser(ctx, pending.User); err != nil {
			return gone(err, errCodeOver)
		}
		d, err := tx.Device(ctx, pending.User, pending.ID)
		if err != nil {
			return gone(err, errCodeOver)
		}
		switch d.State {
		case user.DeviceActive: // an earlier request did it
		case user.DevicePending:
			devices, err := tx.Devices(ctx, d.User)
			if err != nil {
				return err
			}
			// The old phone can have gone in the meantime.
			d.Incoming = d.Incoming && mainPhone(devices) != nil
			if !d.Incoming {
				if err := replacePhones(ctx, tx, devices, d.ID, now); err != nil {
					return err
				}
			}
			if err := tx.ActivateDevice(ctx, d, now); err != nil {
				return err
			}
		default:
			return errCodeOver
		}
		session, err = s.Sessions.Open(ctx, tx, d, now)
		return err
	})
	return session, err
}

// Arrive ends the time in which a new phone copies the chats: the old phone is
// logged out. Nothing happens if that is already so.
func (s *Service) Arrive(ctx context.Context, u user.ID, phone user.DeviceID) error {
	now := dbTime(s.Now())
	return s.DB.InTx(ctx, "phone_arrived", func(ctx context.Context, tx *postgres.Tx) error {
		if _, err := tx.LockUser(ctx, u); err != nil {
			return gone(err, nil)
		}
		devices, err := tx.Devices(ctx, u)
		if err != nil {
			return err
		}
		for _, d := range devices {
			if d.ID != phone || d.Kind != user.Phone || d.State != user.DeviceActive || !d.Incoming {
				continue
			}
			if err := replacePhones(ctx, tx, devices, phone, now); err != nil {
				return err
			}
			return tx.SetArrived(ctx, phone)
		}
		return nil
	})
}

// replacePhones removes every other phone, also a logged-out one. A pending one
// stays: it belongs to a login that is still running.
func replacePhones(ctx context.Context, tx *postgres.Tx, devices []user.Device, by user.DeviceID, now time.Time) error {
	for _, d := range devices {
		if d.Kind != user.Phone || d.ID == by || d.State == user.DevicePending {
			continue
		}
		err := tx.RemoveDevice(ctx, d.User, d.ID, userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_REPLACED_BY_NEW_PHONE, now)
		if err != nil {
			return err
		}
	}
	return nil
}

// mainPhone is the logged-in phone that is not still copying chats, or nil.
func mainPhone(devices []user.Device) *user.Device {
	for i, d := range devices {
		if d.Kind == user.Phone && d.State == user.DeviceActive && !d.Incoming {
			return &devices[i]
		}
	}
	return nil
}

// previousPhone is the phone from which a new one takes over: the main one, else
// one that is coming in, else the one that logged out last. nil: none.
func previousPhone(devices []user.Device) *user.DeviceID {
	if main := mainPhone(devices); main != nil {
		return &main.ID
	}
	var previous *user.DeviceID
	for i, d := range devices { // oldest first
		switch {
		case d.Kind != user.Phone:
		case d.State == user.DeviceActive:
			return &devices[i].ID
		case d.State == user.DeviceLoggedOut:
			previous = &devices[i].ID
		}
	}
	return previous
}

// Refresh exchanges a refresh token for new tokens. kind is the kind of device
// that can send a token this way: a website's token comes only as a cookie.
func (s *Service) Refresh(ctx context.Context, token logging.Token, kind user.DeviceKind) (Session, error) {
	session, err := s.refresh(ctx, token, kind)
	s.Metrics.Refreshes.WithLabelValues(result(err)).Inc()
	return session, err
}

func (s *Service) refresh(ctx context.Context, token logging.Token, kind user.DeviceKind) (session Session, err error) {
	id, generation, err := parseRefresh(token)
	if err != nil {
		return Session{}, user.Ended(user.EndedByTime)
	}
	now := dbTime(s.Now())
	err = s.DB.InTx(ctx, "refresh", func(ctx context.Context, tx *postgres.Tx) error {
		// Rows of devices are deleted only together with their account.
		owner, err := tx.DeviceOwner(ctx, id)
		if err != nil {
			return gone(err, user.Ended(user.EndedByDeletion))
		}
		if _, err := tx.LockUser(ctx, owner.User); err != nil {
			return gone(err, user.Ended(user.EndedByDeletion))
		}
		d, err := tx.Device(ctx, owner.User, id)
		if err != nil {
			return gone(err, user.Ended(user.EndedByDeletion))
		}
		current, err := tx.Session(ctx, id)
		if errors.Is(err, postgres.ErrNotFound) {
			return endedBy(d.State)
		}
		if err != nil {
			return err
		}
		if d.Kind != kind {
			return user.Ended(user.EndedByTime)
		}
		switch s.Sessions.judge(token, generation, current, now) {
		case rotate:
			current.Generation++
			current.RotatedAt = now
			if current.ExpiresAt != nil {
				current.ExpiresAt = new(now.Add(WebLife))
			}
			if err := tx.SaveSession(ctx, current); err != nil {
				return err
			}
			if err := tx.TouchDevice(ctx, id, now); err != nil {
				return err
			}
		case repeat:
		case copied:
			err := tx.RemoveDevice(ctx, d.User, id, userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_TOKEN_REUSED, now)
			if err != nil {
				return err
			}
			return postgres.Keep(user.Ended(user.EndedByRemoval))
		default:
			return user.Ended(user.EndedByTime)
		}
		session, err = s.Sessions.answer(ctx, tx, d, current, now)
		return err
	})
	return session, err
}

// endedBy explains why a device has no session.
func endedBy(state user.DeviceState) *user.Refusal {
	switch state {
	case user.DeviceLoggedOut:
		return user.Ended(user.EndedByLogout)
	case user.DeviceRemoved:
		return user.Ended(user.EndedByRemoval)
	default:
		return user.Ended(user.EndedByTime)
	}
}

// Logout ends the caller's login. A phone's messages are kept for 30 days; a
// website is removed.
func (s *Service) Logout(ctx context.Context, c user.Caller) error {
	now := dbTime(s.Now())
	return s.DB.InTx(ctx, "logout", func(ctx context.Context, tx *postgres.Tx) error {
		if _, err := tx.LockUser(ctx, c.User); err != nil {
			return gone(err, nil) // deleted: logged out as well
		}
		if c.Kind == user.Phone {
			return tx.LogOutPhone(ctx, c.User, c.Device, now)
		}
		return tx.RemoveDevice(ctx, c.User, c.Device, userv1.DeviceRemovedReason_DEVICE_REMOVED_REASON_LOGOUT, now)
	})
}

// gone replaces "not found" with the answer for it. Other errors stay.
func gone(err error, answer *user.Refusal) error {
	if !errors.Is(err, postgres.ErrNotFound) {
		return err
	}
	if answer == nil {
		return nil // not a typed nil
	}
	return answer
}
