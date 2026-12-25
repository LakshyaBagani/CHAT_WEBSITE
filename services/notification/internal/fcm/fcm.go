// Package fcm sends pushes to Android phones with Firebase Cloud Messaging, HTTP
// v1. It logs in with a service account.
package fcm

import (
	"bytes"
	"context"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/provider"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	scope      = "https://www.googleapis.com/auth/firebase.messaging"
	grantType  = "urn:ietf:params:oauth:grant-type:jwt-bearer"
	loginLife  = time.Hour
	renewEarly = 5 * time.Minute
)

// account is the part of the credentials file that is needed.
type account struct {
	Type       string `json:"type"`
	ProjectID  string `json:"project_id"`
	KeyID      string `json:"private_key_id"`
	PrivateKey string `json:"private_key"`
	Email      string `json:"client_email"`
	TokenURI   string `json:"token_uri"`
}

// Sender sends to FCM.
type Sender struct {
	client  *http.Client
	address string
	account account
	key     *rsa.PrivateKey
	now     func() time.Time

	// login is in the channel while nobody reads or renews it. So only one call
	// renews it, and the others wait no longer than their contexts.
	login chan login
}

type login struct {
	token logging.Token
	until time.Time
}

// New reads the content of a service account file. baseURL is
// https://fcm.googleapis.com, except in tests.
func New(baseURL string, credentials []byte, client *http.Client, now func() time.Time) (*Sender, error) {
	var a account
	if json.Unmarshal(credentials, &a) != nil || a.Type != "service_account" || a.ProjectID == "" || a.Email == "" || a.TokenURI == "" {
		return nil, errors.New("fcm: the credentials are not a service account") // the cause can contain the key
	}
	key, err := jwt.ParseRSAPrivateKeyFromPEM([]byte(a.PrivateKey))
	if err != nil {
		return nil, errors.New("fcm: the private key is not valid")
	}
	s := &Sender{client: client, account: a, key: key, now: now, login: make(chan login, 1),
		address: strings.TrimSuffix(baseURL, "/") + "/v1/projects/" + url.PathEscape(a.ProjectID) + "/messages:send"}
	s.login <- login{}
	return s, nil
}

type (
	request struct {
		Message message `json:"message"`
	}
	message struct {
		Token        string            `json:"token"`
		Notification *alert            `json:"notification,omitempty"`
		Data         map[string]string `json:"data"`
		Android      android           `json:"android"`
	}
	alert struct {
		Title string `json:"title"`
		Body  string `json:"body"`
	}
	android struct {
		Priority     string        `json:"priority"`
		TTL          string        `json:"ttl,omitempty"`
		Notification *androidAlert `json:"notification,omitempty"`
	}
	androidAlert struct {
		Tag string `json:"tag"`
	}
)

func (s *Sender) encode(p notification.Push) ([]byte, error) {
	m := message{Token: p.Token.Reveal(), Data: p.Data, Android: android{Priority: "HIGH"}}
	switch p.Kind {
	case notification.Alert:
		m.Notification = &alert{p.Title.Reveal(), p.Body.Reveal()}
		m.Android.Notification = &androidAlert{Tag: p.Tag}
	case notification.Silent:
		m.Android.Priority = "NORMAL"
	}
	if !p.Expires.IsZero() {
		m.Android.TTL = fmt.Sprintf("%.3fs", max(0, p.Expires.Sub(s.now())).Seconds())
	}
	return json.Marshal(request{m})
}

type answer struct {
	Error struct {
		Status  string `json:"status"`
		Details []struct {
			ErrorCode       string `json:"errorCode"`
			FieldViolations []struct {
				Field string `json:"field"`
			} `json:"fieldViolations"`
		} `json:"details"`
	} `json:"error"`
}

func (a answer) code() string {
	for _, d := range a.Error.Details {
		if d.ErrorCode != "" {
			return d.ErrorCode
		}
	}
	return a.Error.Status
}

func (a answer) blamesToken() bool {
	for _, d := range a.Error.Details {
		for _, v := range d.FieldViolations {
			if v.Field == "message.token" {
				return true
			}
		}
	}
	return false
}

// Send sends one push.
func (s *Sender) Send(ctx context.Context, p notification.Push) error {
	body, err := s.encode(p)
	if err != nil {
		return fmt.Errorf("fcm: encode: %w", err)
	}
	token, err := s.accessToken(ctx)
	if err != nil {
		return fmt.Errorf("fcm: log in: %w", err)
	}
	req, err := provider.Post(ctx, s.address, body)
	if err != nil {
		return fmt.Errorf("fcm: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token.Reveal())
	var a answer
	status, header, err := provider.Do(s.client, req, &a)
	if err != nil {
		return fmt.Errorf("fcm: %w", err)
	}
	if status == http.StatusUnauthorized {
		s.forget(ctx, token)
	}
	return s.result(status, header, a)
}

func (s *Sender) result(status int, header http.Header, a answer) error {
	code := a.code()
	reason := provider.Reason(status, code)
	switch {
	case status == http.StatusOK:
		return nil
	case code == "UNREGISTERED", status == http.StatusBadRequest && a.blamesToken():
		return fmt.Errorf("fcm: %s: %w", reason, notification.ErrBadToken)
	case code == "SENDER_ID_MISMATCH":
		// The token belongs to another project. That can also be a wrong
		// credentials file, so the token is kept.
		return fmt.Errorf("fcm: %s", reason)
	case status == http.StatusUnauthorized, status == http.StatusForbidden, // the login: someone has to repair it
		status == http.StatusNotFound, // the project
		status == http.StatusTooManyRequests, status >= http.StatusInternalServerError:
		return fmt.Errorf("fcm: %w", &notification.TryLater{Reason: reason, After: provider.RetryAfter(header, s.now())})
	}
	return fmt.Errorf("fcm: %s", reason)
}

// accessToken returns the login, and renews it before it ends.
func (s *Sender) accessToken(ctx context.Context) (logging.Token, error) {
	var l login
	select {
	case l = <-s.login:
	case <-ctx.Done():
		return logging.Token{}, &notification.TryLater{Reason: "timeout"}
	}
	defer func() { s.login <- l }()
	now := s.now()
	if now.Before(l.until) {
		return l.token, nil
	}
	renewed, err := s.logIn(ctx, now)
	if err != nil {
		return logging.Token{}, err
	}
	l = renewed
	return l.token, nil
}

// forget drops a login that was refused, unless it was renewed since.
func (s *Sender) forget(ctx context.Context, token logging.Token) {
	select {
	case l := <-s.login:
		if l.token == token {
			l = login{}
		}
		s.login <- l
	case <-ctx.Done():
	}
}

func (s *Sender) logIn(ctx context.Context, now time.Time) (login, error) {
	claims := jwt.MapClaims{
		"iss": s.account.Email, "scope": scope, "aud": s.account.TokenURI,
		"iat": now.Unix(), "exp": now.Add(loginLife).Unix(),
	}
	assertion := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	assertion.Header["kid"] = s.account.KeyID
	signed, err := assertion.SignedString(s.key)
	if err != nil {
		return login{}, fmt.Errorf("sign: %w", err)
	}
	form := url.Values{"grant_type": {grantType}, "assertion": {signed}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.account.TokenURI, bytes.NewReader([]byte(form.Encode())))
	if err != nil {
		return login{}, errors.New("token_uri is not valid")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	var a struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	status, header, err := provider.Do(s.client, req, &a)
	if err != nil {
		return login{}, err
	}
	if status != http.StatusOK || a.AccessToken == "" {
		return login{}, &notification.TryLater{Reason: provider.Reason(status, ""), After: provider.RetryAfter(header, now)}
	}
	life := time.Duration(a.ExpiresIn) * time.Second
	return login{logging.NewSecret(a.AccessToken), now.Add(life - min(renewEarly, life/2))}, nil
}
