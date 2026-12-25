// Package apns sends pushes to iPhones with the Apple Push Notification service.
// It logs in with a signing key (ES256).
package apns

import (
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/provider"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// Apple refuses tokens older than an hour, and new ones more often than every 20
// minutes.
const renewAfter = 40 * time.Minute

// Options say how to log in.
type Options struct {
	BaseURL string // https://api.push.apple.com, except in tests
	Key     []byte // content of the .p8 file
	KeyID   string
	TeamID  string
	Topic   string // the app's bundle id
}

// Sender sends to APNs.
type Sender struct {
	client *http.Client
	o      Options
	key    *ecdsa.PrivateKey
	now    func() time.Time

	mu     sync.Mutex
	login  logging.Token
	signed time.Time
}

// New makes a sender. client must speak HTTP/2.
func New(o Options, client *http.Client, now func() time.Time) (*Sender, error) {
	key, err := jwt.ParseECPrivateKeyFromPEM(o.Key)
	if err != nil {
		return nil, errors.New("apns: the key is not valid")
	}
	if key.Curve.Params().BitSize != 256 {
		return nil, errors.New("apns: the key is not a P-256 key")
	}
	o.BaseURL, o.Key = strings.TrimSuffix(o.BaseURL, "/"), nil
	return &Sender{client: client, o: o, key: key, now: now}, nil
}

type (
	aps struct {
		Alert   *alert `json:"alert,omitempty"`
		Sound   string `json:"sound,omitempty"`
		Thread  string `json:"thread-id,omitempty"`
		Mutable int    `json:"mutable-content,omitempty"`   // the app may put in the name from the contacts
		Content int    `json:"content-available,omitempty"` // wakes the app
	}
	alert struct {
		Title string `json:"title"`
		Body  string `json:"body"`
	}
)

func encode(p notification.Push) ([]byte, error) {
	var a aps
	switch p.Kind {
	case notification.Alert:
		a = aps{Alert: &alert{p.Title.Reveal(), p.Body.Reveal()}, Sound: "default", Thread: p.Thread, Mutable: 1}
	case notification.Silent:
		a.Content = 1
	}
	payload := make(map[string]any, len(p.Data)+1)
	for name, value := range p.Data {
		payload[name] = value
	}
	payload["aps"] = a
	return json.Marshal(payload)
}

// Send sends one push.
func (s *Sender) Send(ctx context.Context, p notification.Push) error {
	body, err := encode(p)
	if err != nil {
		return fmt.Errorf("apns: encode: %w", err)
	}
	login, err := s.providerToken()
	if err != nil {
		return fmt.Errorf("apns: %w", err)
	}
	req, err := provider.Post(ctx, s.o.BaseURL+"/3/device/"+url.PathEscape(p.Token.Reveal()), body)
	if err != nil {
		return fmt.Errorf("apns: %w", err)
	}
	h := req.Header
	h.Set("Authorization", "bearer "+login.Reveal())
	h.Set("Apns-Id", p.ID.String())
	switch p.Kind {
	case notification.Alert:
		h.Set("Apns-Push-Type", "alert")
		h.Set("Apns-Topic", s.o.Topic)
		h.Set("Apns-Priority", "10")
		h.Set("Apns-Collapse-Id", p.Tag)
	case notification.Silent:
		h.Set("Apns-Push-Type", "background")
		h.Set("Apns-Topic", s.o.Topic)
		h.Set("Apns-Priority", "5") // Apple refuses 10 here
	case notification.Ring:
		h.Set("Apns-Push-Type", "voip")
		h.Set("Apns-Topic", s.o.Topic+".voip")
		h.Set("Apns-Priority", "10")
	}
	if !p.Expires.IsZero() {
		h.Set("Apns-Expiration", strconv.FormatInt(p.Expires.Unix(), 10))
	}
	var a struct {
		Reason string `json:"reason"`
	}
	status, header, err := provider.Do(s.client, req, &a)
	if err != nil {
		return fmt.Errorf("apns: %w", err)
	}
	if a.Reason == "ExpiredProviderToken" {
		s.forget(login)
	}
	return s.result(status, header, a.Reason)
}

func (s *Sender) result(status int, header http.Header, code string) error {
	reason := provider.Reason(status, code)
	switch {
	case status == http.StatusOK:
		return nil
	case status == http.StatusGone, code == "BadDeviceToken":
		return fmt.Errorf("apns: %s: %w", reason, notification.ErrBadToken)
	case status == http.StatusForbidden, // the login: someone has to repair it
		status == http.StatusTooManyRequests, status >= http.StatusInternalServerError:
		return fmt.Errorf("apns: %w", &notification.TryLater{Reason: reason, After: provider.RetryAfter(header, s.now()),
			OnePhone: code == "TooManyRequests"})
	}
	// Also DeviceTokenNotForTopic: that can be a wrong APNS_TOPIC, so the token
	// is kept.
	return fmt.Errorf("apns: %s", reason)
}

// providerToken returns the login that all pushes share.
func (s *Sender) providerToken() (logging.Token, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if !s.login.IsZero() && now.Sub(s.signed) < renewAfter {
		return s.login, nil
	}
	token := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{"iss": s.o.TeamID, "iat": now.Unix()})
	token.Header["kid"] = s.o.KeyID
	signed, err := token.SignedString(s.key)
	if err != nil {
		return logging.Token{}, fmt.Errorf("sign: %w", err)
	}
	s.login, s.signed = logging.NewSecret(signed), now
	return s.login, nil
}

func (s *Sender) forget(login logging.Token) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.login == login {
		s.login = logging.Token{}
	}
}
