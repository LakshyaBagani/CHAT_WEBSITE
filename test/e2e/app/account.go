package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"
)

const (
	accessCookie  = "chat_at"
	refreshCookie = "chat_rt"
)

type session struct {
	user, device    string
	access, refresh Secret
	expires         time.Time
}

type sessionAnswer struct {
	State           string `json:"state"`
	UserID          string `json:"user_id"`
	DeviceID        string `json:"device_id"`
	AccessToken     Secret `json:"access_token"`
	AccessExpiresMS int64  `json:"access_expires_at_ms"`
	NewUser         bool   `json:"new_user"`
	OldPhone        bool   `json:"old_phone"`
	RefreshToken    Secret `json:"refresh_token"`
}

// session reads the tokens. Those of a website come as cookies, which are kept
// here by hand, because the ones of the contract are for HTTPS only.
func (a sessionAnswer) session(kind string, header http.Header) (session, error) {
	s := session{a.UserID, a.DeviceID, a.AccessToken, a.RefreshToken, time.UnixMilli(a.AccessExpiresMS)}
	if kind == Website {
		if a.RefreshToken != "" {
			return s, errors.New("the website sees its refresh token")
		}
		for _, c := range (&http.Response{Header: header}).Cookies() {
			if !c.HttpOnly || !c.Secure || c.SameSite != http.SameSiteStrictMode {
				return s, fmt.Errorf("the cookie %s is not HttpOnly, Secure and SameSite=Strict", c.Name)
			}
			switch c.Name {
			case accessCookie:
				s.access = Secret(c.Value)
			case refreshCookie:
				s.refresh = Secret(c.Value)
			}
		}
	}
	if s.user == "" || s.device == "" || s.access == "" || s.refresh == "" {
		return s, errors.New("a session is not complete")
	}
	return s, nil
}

// Codes gives the login code that was sent to a number.
type Codes func(ctx context.Context, n Number) (Secret, error)

// Install is an app that was just installed, before the login.
type Install struct {
	Client    *Client
	Codes     Codes
	InstallID string
}

// Login is the answer to a login.
type Login struct {
	Device   *Device
	NewUser  bool
	OldPhone bool
}

// LogIn asks for a code and logs in with it.
func (i Install) LogIn(ctx context.Context, n Number, keepOldPhone bool) (Login, error) {
	challenge, err := i.Ask(ctx, n)
	if err != nil {
		return Login{}, err
	}
	code, err := i.Codes(ctx, n)
	if err != nil {
		return Login{}, fmt.Errorf("read the login code: %w", err)
	}
	return i.Verify(ctx, challenge, code, keepOldPhone)
}

// Ask asks for a code. The answer is the challenge that Verify needs.
func (i Install) Ask(ctx context.Context, n Number) (string, error) {
	var sent struct {
		ChallengeID string `json:"challenge_id"`
	}
	_, err := i.Client.Do(ctx, Request{Method: "POST", Path: "/v1/auth/otp", Body: map[string]any{"phone": string(n), "install_id": i.InstallID}}, &sent)
	return sent.ChallengeID, err
}

// Verify logs in with a code. It can be repeated.
func (i Install) Verify(ctx context.Context, challenge string, code Secret, keepOldPhone bool) (Login, error) {
	var answer sessionAnswer
	header, err := i.Client.Do(ctx, Request{Method: "POST", Path: "/v1/auth/verify", Body: map[string]any{
		"challenge_id": challenge, "install_id": i.InstallID, "code": string(code), "device_name": "Test phone", "keep_old_phone": keepOldPhone,
	}}, &answer)
	if err != nil {
		return Login{}, err
	}
	s, err := answer.session(Phone, header)
	if err != nil {
		return Login{}, err
	}
	return Login{newDevice(i.Client, Phone, s), answer.NewUser, answer.OldPhone}, nil
}

// LinkSession is what a website shows before it is linked.
type LinkSession struct {
	ID     string `json:"link_id"`
	Secret Secret `json:"secret"`
	Code   Secret `json:"code"`
	QR     Secret `json:"qr"`
}

// StartLink opens the website's login page.
func StartLink(ctx context.Context, c *Client) (LinkSession, error) {
	var s LinkSession
	_, err := c.Do(ctx, Request{Method: "POST", Path: "/v1/link/sessions", Body: map[string]any{"device_name": "Test browser"}}, &s)
	return s, err
}

// WaitForLink is the website that waits for the phone.
func WaitForLink(ctx context.Context, c *Client, l LinkSession) (*Device, error) {
	for {
		var answer sessionAnswer
		header, err := c.Do(ctx, Request{Method: "GET", Path: "/v1/link/sessions/" + l.ID, Header: http.Header{"X-Link-Secret": {string(l.Secret)}}}, &answer)
		if err != nil {
			return nil, err
		}
		if answer.State == "approved" {
			s, err := answer.session(Website, header)
			if err != nil {
				return nil, err
			}
			return newDevice(c, Website, s), nil
		}
	}
}

// credentials are the headers that show who is asking.
func (d *Device) credentials(socket bool) http.Header {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Kind == Website {
		h := http.Header{"Cookie": {accessCookie + "=" + string(d.session.access)}}
		if socket {
			h.Set("Origin", d.client.origin)
		}
		return h
	}
	return http.Header{"Authorization": {"Bearer " + string(d.session.access)}}
}

func (d *Device) expiresWithin(wait time.Duration) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return time.Until(d.session.expires) < wait
}

// Refresh gets new tokens. If the server has ended the login, the device is
// logged out.
func (d *Device) Refresh(ctx context.Context) error {
	d.refreshing.Lock()
	defer d.refreshing.Unlock()
	d.mu.Lock()
	old := d.session
	d.mu.Unlock()

	r := Request{Method: "POST", Path: "/v1/auth/refresh"}
	if d.Kind == Website {
		r.Header = http.Header{"Cookie": {refreshCookie + "=" + string(old.refresh)}}
		r.Body = map[string]any{}
	} else {
		r.Body = map[string]any{"refresh_token": string(old.refresh)}
	}
	var answer sessionAnswer
	header, err := d.client.Do(ctx, r, &answer)
	var refused *APIError
	if errors.As(err, &refused) && refused.Code == "session_ended" {
		d.logOut(refused.Reason)
	}
	if err != nil {
		return err
	}
	s, err := answer.session(d.Kind, header)
	if err != nil {
		return err
	}
	if s.user != old.user || s.device != old.device {
		return errors.New("a refresh answered with the session of another device")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.session = s
	return nil
}

// Do sends a request as this device.
func (d *Device) Do(ctx context.Context, method, path string, body, out any) error {
	return d.DoWith(ctx, Request{Method: method, Path: path, Body: body}, out)
}

// DoWith is Do with more headers.
func (d *Device) DoWith(ctx context.Context, r Request, out any) error {
	if d.expiresWithin(refreshBefore) {
		if err := d.Refresh(ctx); err != nil {
			return err
		}
	}
	header := d.credentials(false)
	for key, values := range r.Header {
		header[key] = values
	}
	r.Header = header
	_, err := d.client.Do(ctx, r, out)
	return err
}

// AccessToken is the token of the moment. Tests use it to try what an attacker
// would.
func (d *Device) AccessToken() Secret {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.session.access
}

// RefreshToken is the other one.
func (d *Device) RefreshToken() Secret {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.session.refresh
}
