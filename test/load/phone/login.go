package phone

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
)

// Session is what a phone keeps about its login. It holds secrets: write it
// only to files that nobody else can read.
type Session struct {
	User    int       `json:"user"` // the number in the fleet
	UserID  uuid.UUID `json:"user_id"`
	Device  uuid.UUID `json:"device_id"`
	Refresh string    `json:"refresh_token"`

	access  app.Secret
	expires time.Time
}

type sessionAnswer struct {
	UserID          uuid.UUID  `json:"user_id"`
	DeviceID        uuid.UUID  `json:"device_id"`
	AccessToken     app.Secret `json:"access_token"`
	AccessExpiresMS int64      `json:"access_expires_at_ms"`
	RefreshToken    app.Secret `json:"refresh_token"`
}

func (a sessionAnswer) session(user int) (*Session, error) {
	if a.UserID == uuid.Nil || a.DeviceID == uuid.Nil || a.AccessToken == "" || a.RefreshToken == "" {
		return nil, errors.New("the login answer is not complete")
	}
	return &Session{User: user, UserID: a.UserID, Device: a.DeviceID, Refresh: string(a.RefreshToken), access: a.AccessToken, expires: time.UnixMilli(a.AccessExpiresMS)}, nil
}

// SignUp makes an account in the real way: it asks for a code, reads it from
// the page that replaces the SMS, and logs in.
func (b *Backend) SignUp(ctx context.Context, user int, number app.Number) (*Session, error) {
	install := uuid.NewString()
	var sent struct {
		ChallengeID string `json:"challenge_id"`
	}
	err := Persist(ctx, func() error {
		return b.call(ctx, user, http.MethodPost, "/v1/auth/otp", "", map[string]any{"phone": string(number), "install_id": install}, &sent)
	})
	if err != nil {
		return nil, err
	}
	var code app.Secret
	if err := Persist(ctx, func() (err error) { code, err = b.code(ctx, user, number); return err }); err != nil {
		return nil, err
	}
	var answer sessionAnswer
	err = Persist(ctx, func() error {
		return b.call(ctx, user, http.MethodPost, "/v1/auth/verify", "", map[string]any{
			"challenge_id": sent.ChallengeID, "install_id": install, "code": string(code), "device_name": "Load test", "keep_old_phone": false,
		}, &answer)
	})
	if err != nil {
		return nil, err
	}
	return answer.session(user)
}

func (b *Backend) code(ctx context.Context, user int, number app.Number) (app.Secret, error) {
	page := strings.TrimSuffix(b.Codes[user%len(b.Codes)], "/") + "/dev/otp?phone=" + url.QueryEscape(string(number))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, page, nil)
	if err != nil {
		return "", errors.New("the page for login codes has no valid address")
	}
	var answer struct {
		Code app.Secret `json:"code"`
	}
	if err := b.do(req, "read the login code", &answer); err != nil {
		return "", err
	}
	if answer.Code == "" {
		return "", errors.New("read the login code: there is none")
	}
	return answer.Code, nil
}

// fresh gets new tokens if the old ones end soon. A session must not be used by
// others at the same time.
func (b *Backend) fresh(ctx context.Context, s *Session) error {
	if time.Until(s.expires) > 30*time.Second {
		return nil
	}
	next, err := b.renew(ctx, s)
	if err != nil {
		return err
	}
	*s = *next
	return nil
}

// Do sends a request as this user. The token must still be valid: see Phone.Do
// for one that takes care of it.
func (b *Backend) Do(ctx context.Context, s *Session, method, path string, body, out any) error {
	return b.call(ctx, s.User, method, path, s.access, body, out)
}

// renew gets new tokens.
func (b *Backend) renew(ctx context.Context, s *Session) (*Session, error) {
	var answer sessionAnswer
	if err := b.call(ctx, s.User, http.MethodPost, "/v1/auth/refresh", "", map[string]any{"refresh_token": s.Refresh}, &answer); err != nil {
		return nil, err
	}
	next, err := answer.session(s.User)
	if err != nil {
		return nil, err
	}
	if next.UserID != s.UserID || next.Device != s.Device {
		return nil, errors.New("a refresh answered with the session of another device")
	}
	return next, nil
}

// Delete removes the account, which needs a second code.
func (b *Backend) Delete(ctx context.Context, s *Session, number app.Number) error {
	return Persist(ctx, func() error {
		if err := b.fresh(ctx, s); err != nil {
			return err
		}
		var sent struct {
			ChallengeID string `json:"challenge_id"`
		}
		if err := b.Do(ctx, s, http.MethodPost, "/v1/account/delete-code", nil, &sent); err != nil {
			return err
		}
		code, err := b.code(ctx, s.User, number)
		if err != nil {
			return err
		}
		return b.Do(ctx, s, http.MethodDelete, "/v1/account", map[string]any{"challenge_id": sent.ChallengeID, "code": string(code)}, nil)
	})
}

var areas = []int{
	201, 202, 206, 212, 213, 214, 215, 216, 303, 305, 310, 312, 313, 314, 404, 407, 408, 410, 412, 414, 415, 503, 504, 512, 513,
	602, 612, 614, 615, 617, 619, 702, 703, 704, 713, 714, 716, 718, 801, 804, 808, 813, 816, 817, 818, 901, 904, 907, 913, 916, 919,
}

// Numbers is how many different phone numbers there are.
var Numbers = len(areas) * 10_000

// Number is the phone number of a user. All have the exchange 555, which is not
// given to private people, and nothing is ever sent to them. first lets
// different runs use different numbers.
func Number(first, user int) app.Number {
	n := (first + user) % Numbers
	return app.Number(fmt.Sprintf("+1%d555%04d", areas[n/10_000], n%10_000))
}

// NewGroup makes a group. The same key always gives the same group.
func (b *Backend) NewGroup(ctx context.Context, admin *Session, key uuid.UUID, name string, others []string) (uuid.UUID, error) {
	if err := b.fresh(ctx, admin); err != nil {
		return uuid.Nil, err
	}
	var group struct {
		ID uuid.UUID `json:"group_id"`
	}
	err := b.callWith(ctx, admin.User, http.MethodPost, "/v1/groups", admin.access, map[string]any{"name": name, "description": "", "member_ids": others}, &group, key.String())
	if err == nil && group.ID == uuid.Nil {
		err = errors.New("the new group has no id")
	}
	return group.ID, err
}
