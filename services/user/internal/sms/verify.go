package sms

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

// Error codes of Twilio Verify.
const (
	codeGone      = 20404 // expired, already approved, or never sent
	codeUntrusted = 21608 // a trial account sends only to its own verified numbers
	codeBadNumber = 60200
	codeTooMany   = 60202 // wrong guesses for one code
	codeManySends = 60203 // codes for one number
	codeLandline  = 60205
	codeBlocked   = 60410 // suspected fraud
	codeCountry   = 60605
)

// VerifyOptions are the API key and the Verify service.
type VerifyOptions struct {
	BaseURL   string
	Service   string
	APIKey    string
	APISecret logging.Secret
}

// Verify lets Twilio make, send and check the codes. Its errors never contain
// the number or the code.
type Verify struct {
	options   VerifyOptions
	client    *http.Client
	telemetry *telemetry.Telemetry
	breaker   *breaker.Breaker
}

// NewVerify makes it.
func NewVerify(o VerifyOptions, t *telemetry.Telemetry) *Verify {
	return &Verify{options: o, client: newClient(), telemetry: t, breaker: breaker.New("sms", isOutage, t.SetBreaker)}
}

// Start sends a code, once. While an earlier code of the number is valid, Twilio
// sends the same code again.
func (v *Verify) Start(ctx context.Context, to user.Number) error {
	err := v.call(ctx, "send", "Verifications", url.Values{"To": {to.Reveal()}, "Channel": {"sms"}}, nil)
	switch errorCode(err) {
	case codeBadNumber, codeUntrusted, codeLandline, codeBlocked, codeCountry:
		return user.Refuse(user.Invalid, "We cannot send a code to this number.")
	case codeManySends:
		return user.Refuse(user.OTPLimit, "Too many codes for this number. Try again later.")
	}
	return err
}

// Check tells whether the code is the one that was sent. A right code is right
// only once.
func (v *Verify) Check(ctx context.Context, to user.Number, code logging.OTP) (bool, error) {
	var answer struct {
		Status string `json:"status"`
	}
	err := v.call(ctx, "check", "VerificationCheck", url.Values{"To": {to.Reveal()}, "Code": {code.Reveal()}}, &answer)
	switch errorCode(err) {
	case codeGone, codeTooMany:
		return false, user.Refuse(user.Expired, "The code has expired. Ask for a new one.")
	}
	return err == nil && answer.Status == "approved", err
}

func (v *Verify) call(ctx context.Context, operation, resource string, form url.Values, answer any) error {
	address, err := url.JoinPath(v.options.BaseURL, "v2/Services", v.options.Service, resource)
	if err != nil {
		return errors.New("twilio: the base URL is not valid")
	}
	done := v.telemetry.Dependency(ctx, "sms", operation)
	err = v.breaker.Do(func() error {
		return post(ctx, v.client, address, v.options.APIKey, v.options.APISecret, form, answer)
	})
	done(err)
	return err
}
