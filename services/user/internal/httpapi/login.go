package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/device"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/login"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	accessCookie  = "chat_at"
	refreshCookie = "chat_rt"
	refreshPath   = "/v1/auth/refresh"
	linkWait      = 25 * time.Second
	maxDeviceName = 100
)

type challengeAnswer struct {
	ChallengeID string `json:"challenge_id"`
	ExpiresAtMS int64  `json:"expires_at_ms"`
	DemoCode    string `json:"demo_code,omitempty"` // only for fictional numbers
}

func newChallengeAnswer(s login.Sent) challengeAnswer {
	return challengeAnswer{ChallengeID: s.Challenge.String(), ExpiresAtMS: s.ExpiresAt.UnixMilli(), DemoCode: s.DemoCode.Reveal()}
}

func (a *api) requestCode(w http.ResponseWriter, r *http.Request) error {
	var body struct {
		Phone     string `json:"phone"`
		InstallID string `json:"install_id"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	number, err := user.ParseNumber(body.Phone)
	if err != nil {
		return user.Refuse(user.Invalid, "phone must be a phone number like +14155550123.")
	}
	install, err := parse[user.InstallID](body.InstallID, "install_id")
	if err != nil {
		return err
	}
	sent, err := a.Codes.Request(r.Context(), number, install, postgres.Login)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusAccepted, newChallengeAnswer(sent))
	return nil
}

func (a *api) verify(w http.ResponseWriter, r *http.Request) error {
	var body struct {
		ChallengeID  string `json:"challenge_id"`
		InstallID    string `json:"install_id"`
		Code         string `json:"code"`
		DeviceName   string `json:"device_name"`
		KeepOldPhone bool   `json:"keep_old_phone"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	in := login.VerifyInput{KeepOldPhone: body.KeepOldPhone}
	var err error
	if in.Challenge, err = parse[user.ChallengeID](body.ChallengeID, "challenge_id"); err != nil {
		return err
	}
	if in.Install, err = parse[user.InstallID](body.InstallID, "install_id"); err != nil {
		return err
	}
	if in.Code, err = readCode(body.Code); err != nil {
		return err
	}
	if in.DeviceName, err = readDeviceName(body.DeviceName); err != nil {
		return err
	}
	session, err := a.Login.Verify(r.Context(), in)
	if err != nil {
		return err
	}
	a.writeSession(w, session, nil)
	return nil
}

func readCode(text string) (logging.OTP, error) {
	code, err := login.ParseCode(text)
	if err != nil {
		return code, user.Refuse(user.Invalid, "code must have 6 digits.")
	}
	return code, nil
}

func readDeviceName(text string) (string, error) {
	name := strings.TrimSpace(text)
	if n := utf8.RuneCountInString(name); n < 1 || n > maxDeviceName || strings.ContainsFunc(name, unicode.IsControl) {
		return "", user.Refuse(user.Invalid, "device_name must have 1 to 100 characters.")
	}
	return name, nil
}

type sessionAnswer struct {
	State             string `json:"state,omitempty"` // only for link sessions
	UserID            string `json:"user_id"`
	DeviceID          string `json:"device_id"`
	AccessToken       string `json:"access_token"`
	AccessExpiresAtMS int64  `json:"access_expires_at_ms"`
	NewUser           bool   `json:"new_user"`
	OldPhone          bool   `json:"old_phone"`
	RefreshToken      string `json:"refresh_token,omitempty"` // phones only
}

// writeSession hands out the tokens. A website gets them as cookies that its
// scripts cannot read; the refresh token never appears in its body.
func (a *api) writeSession(w http.ResponseWriter, s login.Session, change func(*sessionAnswer)) {
	body := sessionAnswer{
		UserID: s.Caller.User.String(), DeviceID: s.Caller.Device.String(),
		AccessToken: s.Access.Reveal(), AccessExpiresAtMS: s.AccessExpires.UnixMilli(),
		NewUser: s.NewUser, OldPhone: s.OldPhone,
	}
	if s.Caller.Kind == user.Web {
		http.SetCookie(w, a.cookie(accessCookie, "/", s.Access.Reveal(), time.Until(s.AccessExpires)))
		http.SetCookie(w, a.cookie(refreshCookie, refreshPath, s.Refresh.Reveal(), login.WebLife))
	} else {
		body.RefreshToken = s.Refresh.Reveal()
	}
	if change != nil {
		change(&body)
	}
	writeJSON(w, http.StatusOK, body)
}

func (a *api) cookie(name, path, value string, life time.Duration) *http.Cookie {
	c := &http.Cookie{
		Name: name, Value: value, Path: path, MaxAge: int(life.Seconds()),
		HttpOnly: true, Secure: a.CookieSecure, SameSite: http.SameSiteStrictMode,
	}
	if c.MaxAge <= 0 {
		c.MaxAge = -1 // 0 would mean "until the browser closes"
	}
	return c
}

func (a *api) clearCookies(w http.ResponseWriter) {
	http.SetCookie(w, a.cookie(accessCookie, "/", "", -1))
	http.SetCookie(w, a.cookie(refreshCookie, refreshPath, "", -1))
}

func (a *api) refresh(w http.ResponseWriter, r *http.Request) error {
	var body struct {
		RefreshToken string `json:"refresh_token"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	token, kind := body.RefreshToken, user.Phone
	if token == "" {
		cookie, err := r.Cookie(refreshCookie)
		if err != nil {
			return user.Refuse(user.Unauthenticated, "Log in again.")
		}
		token, kind = cookie.Value, user.Web
	}
	session, err := a.Login.Refresh(r.Context(), logging.NewSecret(token), kind)
	if err != nil {
		if kind == user.Web && errors.Is(err, user.Refuse(user.SessionEnded, "")) {
			a.clearCookies(w)
		}
		return err
	}
	a.writeSession(w, session, nil)
	return nil
}

func (a *api) logout(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	err := a.Login.Logout(r.Context(), c)
	if err == nil && c.Kind == user.Web {
		a.clearCookies(w)
	}
	return noContent(w, err)
}

func (a *api) jwks(w http.ResponseWriter, _ *http.Request) error {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(a.Keys.JWKS()) // the caller left: nothing to do
	return nil
}

func (a *api) startLink(w http.ResponseWriter, r *http.Request) error {
	var body struct {
		DeviceName string `json:"device_name"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	name, err := readDeviceName(body.DeviceName)
	if err != nil {
		return err
	}
	link, err := a.Devices.StartLink(r.Context(), name)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, struct {
		LinkID      string `json:"link_id"`
		Secret      string `json:"secret"`
		Code        string `json:"code"`
		QR          string `json:"qr"`
		ExpiresAtMS int64  `json:"expires_at_ms"`
	}{link.ID.String(), link.Secret.Reveal(), link.Code.Reveal(), link.QR.Reveal(), link.ExpiresAt.UnixMilli()})
	return nil
}

// WaitLink is the route on which a website waits for its phone, up to linkWait.
const WaitLink = "GET /v1/link/sessions/{link_id}"

func (a *api) waitLink(w http.ResponseWriter, r *http.Request) error {
	id, err := user.ParseID[user.LinkID](r.PathValue("link_id"))
	if err != nil {
		return user.Refuse(user.NotFound, "The code has expired. Show a new one.")
	}
	ctx, cancel := context.WithTimeout(r.Context(), linkWait)
	defer cancel()
	session, waiting, err := a.Devices.WaitLink(ctx, id, logging.NewSecret(r.Header.Get("X-Link-Secret")), a.Stopping)
	if err != nil {
		return err
	}
	if waiting {
		writeJSON(w, http.StatusOK, map[string]string{"state": "waiting"})
		return nil
	}
	a.writeSession(w, session, func(s *sessionAnswer) { s.State = "approved" })
	return nil
}

func (a *api) approveLink(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	var body struct {
		QR   string `json:"qr"`
		Code string `json:"code"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	if (body.QR == "") == (body.Code == "") {
		return user.Refuse(user.Invalid, "Send either qr or code.")
	}
	id, err := a.Devices.ApproveLink(r.Context(), c, device.Approval{QR: logging.NewSecret(body.QR), Code: logging.NewSecret(body.Code)})
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]string{"device_id": id.String()})
	return nil
}
