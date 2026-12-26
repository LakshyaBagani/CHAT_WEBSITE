package account

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/login"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	maxName  = 50
	maxAbout = 140
)

// Deps are what the package needs.
type Deps struct {
	DB             *postgres.DB
	Acl            *AclSync
	Profiles       *redisstore.Store
	Codes          *login.Codes
	Files          Files
	ContactsPerDay int
	Metrics        *metrics.Metrics
	Log            *slog.Logger
	Now            func() time.Time
}

// Files knows the uploaded files.
type Files interface {
	// PhotoUsable says whether a file is a finished profile photo of this user.
	PhotoUsable(ctx context.Context, owner user.ID, file user.FileID) (bool, error)
}

// Service manages accounts.
type Service struct{ Deps }

// NewService makes it.
func NewService(d Deps) *Service { return &Service{d} }

var errLogin = user.Refuse(user.Unauthenticated, "Log in again.")

func orLogin(err error) error {
	if errors.Is(err, postgres.ErrNotFound) {
		return errLogin
	}
	return err
}

// Me returns the user's own account and number.
func (s *Service) Me(ctx context.Context, u user.ID) (user.Account, user.Number, error) {
	a, n, err := s.DB.Account(ctx, u)
	return a, n, orLogin(err)
}

// ProfileChange has the fields to change. nil leaves a field as it is.
type ProfileChange struct {
	DisplayName *string
	About       *string
	Avatar      **user.FileID // a pointer to nil removes the photo
}

// UpdateProfile changes the user's own profile.
func (s *Service) UpdateProfile(ctx context.Context, u user.ID, change ProfileChange) (user.Account, user.Number, error) {
	if err := change.normalize(); err != nil {
		return user.Account{}, user.Number{}, err
	}
	if change.Avatar != nil && *change.Avatar != nil {
		usable, err := s.Files.PhotoUsable(ctx, u, **change.Avatar)
		if err != nil {
			return user.Account{}, user.Number{}, err
		}
		if !usable {
			return user.Account{}, user.Number{}, user.Refuse(user.Invalid, "avatar_file_id is not a finished profile photo of yours.")
		}
	}
	now := s.Now()
	err := s.DB.InTx(ctx, "update_profile", func(ctx context.Context, tx *postgres.Tx) error {
		account, err := tx.LockUser(ctx, u)
		if err != nil {
			return orLogin(err)
		}
		before := account.Profile()
		after := change.apply(before)
		if sameProfile(before, after) {
			return nil
		}
		return tx.SaveProfile(ctx, before, after, now)
	})
	if err != nil {
		return user.Account{}, user.Number{}, err
	}
	// Read again instead of using what was written: of two changes at once, both
	// then store the later one.
	account, number, err := s.Me(ctx, u)
	if err != nil {
		return account, number, err
	}
	if err := s.Profiles.PutProfile(ctx, account.Profile()); err != nil {
		s.Log.WarnContext(ctx, "the cached profile stays old for up to an hour", logging.KeyUserID, u, "err", err)
	}
	return account, number, nil
}

func (c *ProfileChange) normalize() error {
	if c.DisplayName != nil {
		name := strings.TrimSpace(*c.DisplayName)
		if n := utf8.RuneCountInString(name); n < 1 || n > maxName || !printable(name, "") {
			return user.Refuse(user.Invalid, "display_name must have 1 to 50 characters.")
		}
		c.DisplayName = &name
	}
	if c.About != nil {
		about := strings.TrimSpace(*c.About)
		if utf8.RuneCountInString(about) > maxAbout || !printable(about, "\n") {
			return user.Refuse(user.Invalid, "about can have up to 140 characters.")
		}
		c.About = &about
	}
	return nil
}

// printable refuses control characters. PostgreSQL cannot store a zero byte.
func printable(text, allowed string) bool {
	return utf8.ValidString(text) && !strings.ContainsFunc(text, func(r rune) bool {
		return unicode.IsControl(r) && !strings.ContainsRune(allowed, r)
	})
}

func (c *ProfileChange) apply(p user.Profile) user.Profile {
	if c.DisplayName != nil {
		p.DisplayName = *c.DisplayName
	}
	if c.About != nil {
		p.About = *c.About
	}
	if c.Avatar != nil {
		p.Avatar = *c.Avatar
	}
	return p
}

func sameProfile(a, b user.Profile) bool {
	sameAvatar := a.Avatar == b.Avatar || a.Avatar != nil && b.Avatar != nil && *a.Avatar == *b.Avatar
	return a.DisplayName == b.DisplayName && a.About == b.About && sameAvatar
}

// ProfilesOf returns the profiles of active users, in the order of ids. Others
// are left out. It works without Redis.
func (s *Service) ProfilesOf(ctx context.Context, ids []user.ID) ([]user.Profile, error) {
	known, err := s.Profiles.Profiles(ctx, ids)
	if err != nil {
		s.Log.WarnContext(ctx, "read cached profiles", "err", err)
		known = map[user.ID]*user.Profile{}
	}
	var missing []user.ID
	for _, id := range ids {
		if _, ok := known[id]; !ok {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		loaded, err := s.DB.Profiles(ctx, missing)
		if err != nil {
			return nil, err
		}
		for i := range loaded {
			known[loaded[i].ID] = &loaded[i]
		}
		if len(loaded) > 0 {
			if err := s.Profiles.CacheProfiles(ctx, loaded); err != nil {
				s.Log.WarnContext(ctx, "cache profiles", "err", err)
			}
		}
	}
	list := make([]user.Profile, 0, len(ids))
	for _, id := range ids {
		if p := known[id]; p != nil {
			list = append(list, *p)
			delete(known, id) // an id that was sent twice gets one answer
		}
	}
	return list, nil
}

// Blocks lists whom the user has blocked, oldest first.
func (s *Service) Blocks(ctx context.Context, u user.ID) ([]user.ID, error) {
	acl, err := s.DB.Acl(ctx, u)
	return acl.Blocked, orLogin(err)
}

// SetBlocked blocks or unblocks someone. It succeeds only when PostgreSQL and
// Redis both have it. After an error the block may be saved but not confirmed;
// repeating the request, or a background job, finishes it.
func (s *Service) SetBlocked(ctx context.Context, u, other user.ID, blocked bool) error {
	if u == other {
		return user.Refuse(user.Invalid, "You cannot block yourself.")
	}
	now := s.Now()
	err := s.DB.InTx(ctx, "set_blocked", func(ctx context.Context, tx *postgres.Tx) error {
		if _, err := tx.LockUser(ctx, u); err != nil {
			return orLogin(err)
		}
		_, err := tx.SetBlocked(ctx, u, other, blocked, now)
		return err
	})
	if err != nil {
		return err
	}
	// Also when nothing changed: an earlier try may have stopped before Redis.
	return s.Acl.Sync(ctx, u)
}

// Contact is a phone number of the address book that has an account.
type Contact struct {
	Sent   string // as the phone wrote it
	User   user.ID
	Avatar *user.FileID
}

// MatchContacts tells which numbers have an account, and how many more numbers
// may be asked today. Every number counts, also one that is not valid. Numbers
// without an account are neither stored nor logged.
func (s *Service) MatchContacts(ctx context.Context, u user.ID, phones []string) (matches []Contact, left int, err error) {
	now := s.Now().UTC()
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	sum, ok, err := s.DB.CountContactChecks(ctx, u, day, len(phones), s.ContactsPerDay)
	if err != nil {
		return nil, 0, err
	}
	if !ok {
		return nil, 0, &user.Refusal{
			Code: user.ContactLimit, Message: "Too many contacts checked today.",
			RetryAfter: day.AddDate(0, 0, 1).Sub(now),
		}
	}
	s.Metrics.ContactChecks.Add(float64(len(phones)))

	numbers := make([]user.Number, 0, len(phones))
	sent := make(map[string]string, len(phones)) // E.164 to what was sent
	for _, phone := range phones {
		n, err := user.ParseNumber(phone)
		if err != nil {
			continue // address books are full of these
		}
		if _, twice := sent[n.Reveal()]; !twice {
			sent[n.Reveal()] = phone
			numbers = append(numbers, n)
		}
	}
	found, err := s.DB.MatchNumbers(ctx, numbers)
	if err != nil {
		return nil, 0, err
	}
	matches = make([]Contact, len(found))
	for i, m := range found {
		matches[i] = Contact{Sent: sent[m.Number], User: m.User, Avatar: m.Avatar}
	}
	return matches, s.ContactsPerDay - sum, nil
}

// RequestDeletion sends the code that is needed to delete the account.
func (s *Service) RequestDeletion(ctx context.Context, c user.Caller) (login.Sent, error) {
	install, err := s.install(ctx, c)
	if err != nil {
		return login.Sent{}, err
	}
	_, number, err := s.Me(ctx, c.User)
	if err != nil {
		return login.Sent{}, err
	}
	return s.Codes.Request(ctx, number, install, postgres.DeleteAccount)
}

// install is the id that the calling phone logged in with.
func (s *Service) install(ctx context.Context, c user.Caller) (user.InstallID, error) {
	d, err := s.DB.ActiveDevice(ctx, c.User, c.Device)
	if err != nil {
		return user.InstallID{}, orLogin(err)
	}
	if d.Install == nil {
		return user.InstallID{}, user.Refuse(user.PhoneOnly, "Only the phone can do this.")
	}
	return *d.Install, nil
}

// Delete deletes the account after the code was checked. It succeeds only when
// Redis knows as well. The other services delete their part when they get the
// event.
func (s *Service) Delete(ctx context.Context, c user.Caller, challenge user.ChallengeID, code logging.OTP) error {
	install, err := s.install(ctx, c)
	if err != nil {
		return err
	}
	now := s.Now()
	attempt := login.Attempt{Challenge: challenge, Install: install, Code: code}
	if err := s.Codes.Confirm(ctx, attempt, postgres.DeleteAccount, now); err != nil {
		return err
	}
	// A guess counts even if the caller hangs up while it is checked.
	err = s.DB.InTx(context.WithoutCancel(ctx), "delete_account", func(ctx context.Context, tx *postgres.Tx) error {
		sent, err := s.Codes.Check(ctx, tx, attempt, postgres.DeleteAccount, now)
		if err != nil {
			return err
		}
		if err := tx.LockNumber(ctx, sent.Number); err != nil {
			return err
		}
		// The same app can have changed to another account since.
		owner, err := tx.UserByNumber(ctx, sent.Number)
		if err != nil && !errors.Is(err, postgres.ErrNotFound) {
			return err
		}
		if err != nil || owner != c.User || sent.UsedAt != nil {
			return user.Refuse(user.Expired, "The code has expired. Ask for a new one.")
		}
		if _, err := tx.LockUser(ctx, c.User); err != nil {
			return orLogin(err)
		}
		return tx.DeleteUser(ctx, c.User, now)
	})
	if err != nil {
		return err
	}
	if err := s.Profiles.HideProfile(ctx, c.User); err != nil {
		s.Log.WarnContext(ctx, "the deleted profile stays cached for up to an hour", logging.KeyUserID, c.User, "err", err)
	}
	return s.Acl.Sync(ctx, c.User)
}
