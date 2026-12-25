package app

import (
	"fmt"
	"log/slog"
)

// Secret is a token, a code or a key. It prints as [hidden]; use string(s) to
// send it.
type Secret string

// String hides the value.
func (Secret) String() string { return "[hidden]" }

// GoString hides the value from %#v.
func (Secret) GoString() string { return "[hidden]" }

// LogValue hides the value in logs.
func (Secret) LogValue() slog.Value { return slog.StringValue("[hidden]") }

// Number is a phone number in E.164. It prints only its last two digits.
type Number string

// String hides all but the last two digits.
func (n Number) String() string {
	return fmt.Sprintf("[number ending in %s]", string(n[max(0, len(n)-2):]))
}

// GoString does the same for %#v.
func (n Number) GoString() string { return n.String() }

// LogValue does the same in logs.
func (n Number) LogValue() slog.Value { return slog.StringValue(n.String()) }
