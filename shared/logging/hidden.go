package logging

import (
	"log/slog"
	"strings"
)

const hidden = "[hidden]"

// Secret holds a value that must never be printed: an OTP, a token, a password
// or message text. Logs, fmt and JSON all show "[hidden]". Reveal is the only
// way to the value, so every use is easy to find.
//
// Hold it in exported fields only: fmt cannot call methods on unexported ones.
type Secret struct{ value string }

// The names from the logging rules. All of them hide the whole value.
type (
	OTP     = Secret
	Token   = Secret
	Content = Secret
)

// NewSecret wraps a value.
func NewSecret(value string) Secret { return Secret{value: value} }

// Reveal returns the real value.
func (s Secret) Reveal() string { return s.value }

// IsZero reports whether the value is empty.
func (s Secret) IsZero() bool { return s.value == "" }

func (s Secret) String() string               { return hidden }
func (s Secret) GoString() string             { return hidden }
func (s Secret) LogValue() slog.Value         { return slog.StringValue(hidden) }
func (s Secret) MarshalText() ([]byte, error) { return []byte(hidden), nil }

// UnmarshalText lets shared/config fill a Secret from the environment.
func (s *Secret) UnmarshalText(text []byte) error {
	s.value = string(text)
	return nil
}

// Phone is a phone number. It prints only its last 2 digits.
type Phone struct{ e164 string }

// NewPhone wraps a number. It does not check it.
func NewPhone(e164 string) Phone { return Phone{e164: e164} }

// Reveal returns the full number.
func (p Phone) Reveal() string { return p.e164 }

func (p Phone) String() string {
	const shown = 2
	// A very short value is not a phone number: showing 2 characters of it
	// would show most of it.
	if len(p.e164) < 3*shown {
		return hidden
	}
	return strings.Repeat("*", len(p.e164)-shown) + p.e164[len(p.e164)-shown:]
}

func (p Phone) GoString() string             { return p.String() }
func (p Phone) LogValue() slog.Value         { return slog.StringValue(p.String()) }
func (p Phone) MarshalText() ([]byte, error) { return []byte(p.String()), nil }
