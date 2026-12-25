package user

import (
	"fmt"
	"time"
)

// Code says why a request was refused. The values are the ones of the HTTP
// contract.
type Code string

const (
	Invalid         Code = "invalid"
	Unauthenticated Code = "unauthenticated"
	Forbidden       Code = "forbidden"
	PhoneOnly       Code = "phone_only"
	NotFound        Code = "not_found"
	RateLimited     Code = "rate_limited"
	OTPLimit        Code = "otp_limit"
	Wait            Code = "wait"
	WrongCode       Code = "wrong_code"
	Expired         Code = "expired"
	SessionEnded    Code = "session_ended"
	CodeExpired     Code = "code_expired"
	TooManyDevices  Code = "too_many_devices"
	ContactLimit    Code = "contact_limit"
)

// EndReason says why a login is over.
type EndReason string

const (
	EndedByLogout   EndReason = "logged_out"
	EndedByRemoval  EndReason = "removed"
	EndedByDeletion EndReason = "account_deleted"
	EndedByTime     EndReason = "expired"
)

// Refusal is an answer, not a failure: the request was understood, and the
// rules say no. Every other error means "try again".
type Refusal struct {
	Code       Code
	Message    string        // for people; never contains input
	RetryAfter time.Duration // 0: not given
	TriesLeft  int           // only with WrongCode
	Reason     EndReason     // only with SessionEnded
}

func (r *Refusal) Error() string { return fmt.Sprintf("%s: %s", r.Code, r.Message) }

// Is matches refusals with the same code, so that errors.Is(err, Refuse(code,
// "")) works.
func (r *Refusal) Is(target error) bool {
	t, ok := target.(*Refusal)
	return ok && t.Code == r.Code
}

// Refuse makes a refusal without details.
func Refuse(code Code, message string) *Refusal { return &Refusal{Code: code, Message: message} }

// Ended is the refusal for a login that is over.
func Ended(reason EndReason) *Refusal {
	return &Refusal{Code: SessionEnded, Message: "You are logged out.", Reason: reason}
}
