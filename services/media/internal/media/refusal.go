package media

import "fmt"

// Code says why a request was refused. The values are the ones of the HTTP
// contract.
type Code string

const (
	Invalid         Code = "invalid"
	TooLarge        Code = "too_large"
	Unauthenticated Code = "unauthenticated"
	Forbidden       Code = "forbidden"
	PhoneOnly       Code = "phone_only"
	NotFound        Code = "not_found"
	Conflict        Code = "conflict"
	PartsMissing    Code = "parts_missing"
	PhoneOffline    Code = "phone_offline"
	SlowDown        Code = "slow_down"
	NotFinished     Code = "not_finished"
	Gone            Code = "gone"
)

// Refusal is an answer, not a failure: the request was understood, and the
// rules say no. Every other error means "try again".
type Refusal struct {
	Code    Code
	Message string // for people; never contains input
	Missing []int  // part numbers, only with PartsMissing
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

// Missing is the refusal for parts that have not arrived.
func Missing(parts []int) *Refusal {
	return &Refusal{Code: PartsMissing, Message: "Some parts have not arrived.", Missing: parts}
}
