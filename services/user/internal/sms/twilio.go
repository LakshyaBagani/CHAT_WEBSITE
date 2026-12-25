// Package sms sends login codes.
package sms

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const sendWithin = 5 * time.Second

// TwilioOptions are the account that sends.
type TwilioOptions struct {
	BaseURL    string
	AccountSID string
	AuthToken  logging.Secret
	From       string
}

// Twilio sends through Twilio's HTTP API. Its errors never contain the number
// or the text.
type Twilio struct {
	options   TwilioOptions
	client    *http.Client
	telemetry *telemetry.Telemetry
	breaker   *breaker.Breaker
}

// NewTwilio makes a sender.
func NewTwilio(o TwilioOptions, t *telemetry.Telemetry) *Twilio {
	return &Twilio{
		options: o,
		client: &http.Client{
			Timeout: sendWithin,
			// The account's password must not follow a redirect.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		telemetry: t,
		breaker:   breaker.New("sms", isOutage, t.SetBreaker),
	}
}

// statusError is an answer that is not a success.
type statusError struct{ status, code int }

func (e *statusError) Error() string {
	return fmt.Sprintf("twilio: status %d, error code %d", e.status, e.code)
}

// isOutage is false for a refused number. Otherwise a few wrong numbers would
// stop the codes of everybody.
func isOutage(err error) bool {
	var s *statusError
	return !errors.As(err, &s) || s.status >= http.StatusInternalServerError || s.status == http.StatusTooManyRequests
}

// Send sends one message, once: a second SMS would cost money and confuse.
func (t *Twilio) Send(ctx context.Context, to user.Number, text string) error {
	done := t.telemetry.Dependency("sms", "send")
	err := t.breaker.Do(func() error { return t.send(ctx, to, text) })
	done(err)
	return err
}

func (t *Twilio) send(ctx context.Context, to user.Number, text string) error {
	address, err := url.JoinPath(t.options.BaseURL, "2010-04-01/Accounts", t.options.AccountSID, "Messages.json")
	if err != nil {
		return errors.New("twilio: the base URL is not valid")
	}
	form := url.Values{"To": {to.Reveal()}, "From": {t.options.From}, "Body": {text}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, strings.NewReader(form.Encode()))
	if err != nil {
		return errors.New("twilio: the base URL is not valid")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(t.options.AccountSID, t.options.AuthToken.Reveal())

	resp, err := t.client.Do(req)
	if err != nil {
		var u *url.Error
		if errors.As(err, &u) {
			err = u.Err // without the address, which names the account
		}
		return fmt.Errorf("twilio: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body := io.LimitReader(resp.Body, 64<<10)
	if resp.StatusCode/100 == 2 {
		_, _ = io.Copy(io.Discard, body) // lets the connection be used again
		return nil
	}
	// The answer's message can repeat the number, so only its code is kept.
	var answer struct {
		Code int `json:"code"`
	}
	_ = json.NewDecoder(body).Decode(&answer) // no code is fine
	return &statusError{status: resp.StatusCode, code: answer.Code}
}
