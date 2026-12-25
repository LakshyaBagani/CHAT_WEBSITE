package user

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestParseNumber(t *testing.T) {
	tests := map[string]struct{ in, want string }{
		"Indian":          {"+919876543210", "+919876543210"},
		"with spaces":     {"+91 98765 43210", "+919876543210"},
		"American":        {"+14155550123", "+14155550123"},
		"no country":      {"9876543210", ""},
		"too short":       {"+9198765", ""},
		"too long":        {"+9198765432109876543210", ""},
		"unknown country": {"+999123456789", ""},
		"empty":           {"", ""},
		"text":            {"+call-me-now", ""},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := ParseNumber(tt.in)
			if (err == nil) != (tt.want != "") || got.Reveal() != tt.want {
				t.Fatalf("ParseNumber() = %q, %v, want %q", got.Reveal(), err, tt.want)
			}
			if err != nil && tt.in != "" && strings.Contains(err.Error(), tt.in) {
				t.Error("the error repeats the number")
			}
			if err == nil && strings.Contains(fmt.Sprintf("%v %+v %#v", got, got, got), "98765") {
				t.Error("printing shows the number")
			}
		})
	}
}

func TestParseID(t *testing.T) {
	valid := uuid.NewString()
	for text, ok := range map[string]bool{
		valid: true, strings.ToUpper(valid): true, "": false, uuid.Nil.String(): false,
		"{" + valid + "}": false, "urn:uuid:" + valid: false, strings.ReplaceAll(valid, "-", ""): false,
	} {
		id, err := ParseID[DeviceID](text)
		if (err == nil) != ok || ok && id.String() != valid {
			t.Errorf("ParseID(%q) = %v, %v, want ok = %v", text, id, err, ok)
		}
	}
}

func TestRefusalIs(t *testing.T) {
	err := fmt.Errorf("wrapped: %w", &Refusal{Code: Wait, Message: "wait", RetryAfter: 5})
	if !errors.Is(err, Refuse(Wait, "")) {
		t.Error("the same code does not match")
	}
	if errors.Is(err, Refuse(Expired, "")) {
		t.Error("another code matches")
	}
}
