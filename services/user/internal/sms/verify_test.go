package sms

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/sony/gobreaker/v2"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

func newVerify(t *testing.T, h http.HandlerFunc) (*Verify, user.Number) {
	t.Helper()
	s, to := newSender(t, h)
	return NewVerify(VerifyOptions{BaseURL: s.options.BaseURL, Service: "VA1", APIKey: "SK1", APISecret: logging.NewSecret("secret")}, s.telemetry), to
}

func TestVerifyRequests(t *testing.T) {
	var got []string
	status := "pending"
	v, to := newVerify(t, func(w http.ResponseWriter, r *http.Request) {
		if name, password, _ := r.BasicAuth(); r.Method != http.MethodPost || name != "SK1" || password != "secret" {
			t.Error("wrong method or API key")
		}
		_ = r.ParseForm()
		got = append(got, r.URL.Path+" "+r.PostForm.Encode())
		_, _ = w.Write([]byte(`{"status": "` + status + `"}`))
	})
	if err := v.Start(t.Context(), to); err != nil {
		t.Fatal(err)
	}
	code := logging.NewSecret("123456")
	if right, err := v.Check(t.Context(), to, code); right || err != nil {
		t.Errorf("pending: %v, %v, want a wrong code", right, err)
	}
	status = "approved"
	if right, err := v.Check(t.Context(), to, code); !right || err != nil {
		t.Errorf("approved: %v, %v, want a right code", right, err)
	}
	check := "/v2/Services/VA1/VerificationCheck Code=123456&To=%2B14155550123"
	want := strings.Join([]string{"/v2/Services/VA1/Verifications Channel=sms&To=%2B14155550123", check, check}, "\n")
	if strings.Join(got, "\n") != want {
		t.Errorf("requests:\n%s\nwant:\n%s", strings.Join(got, "\n"), want)
	}
}

func TestVerifyErrors(t *testing.T) {
	send := func(t *testing.T, v *Verify, to user.Number) error { return v.Start(t.Context(), to) }
	check := func(t *testing.T, v *Verify, to user.Number) error {
		right, err := v.Check(t.Context(), to, logging.NewSecret("123456"))
		if right {
			t.Error("the code is right in spite of an error")
		}
		return err
	}
	for name, tt := range map[string]struct {
		call    func(*testing.T, *Verify, user.Number) error
		status  int
		code    string
		refusal user.Code // "": try again
		opens   bool      // do repeated errors stop all sending?
	}{
		"unverified number":  {send, 403, "21608", user.Invalid, false},
		"bad number":         {send, 400, "60200", user.Invalid, false},
		"many sends":         {send, 429, "60203", user.OTPLimit, false},
		"wrong key":          {send, 401, "20003", "", false},
		"outage":             {send, 500, "0", "", true},
		"account limit":      {send, 429, "20429", "", true},
		"code gone":          {check, 404, "20404", user.Expired, false},
		"many guesses":       {check, 429, "60202", user.Expired, false},
		"outage while check": {check, 503, "0", "", true},
	} {
		t.Run(name, func(t *testing.T) {
			v, to := newVerify(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(`{"code": ` + tt.code + `, "message": "` + testPhone + ` 123456"}`))
			})
			var err error
			for range 6 {
				if err = tt.call(t, v, to); err == nil {
					t.Fatal("no error")
				}
				if strings.Contains(err.Error(), testPhone) || strings.Contains(err.Error(), "123456") {
					t.Errorf("the error shows the number or the code: %v", err)
				}
			}
			var refusal *user.Refusal
			if errors.As(err, &refusal) != (tt.refusal != "") || refusal != nil && refusal.Code != tt.refusal {
				t.Errorf("got %v, want refusal %q", err, tt.refusal)
			}
			if opened := errors.Is(err, gobreaker.ErrOpenState); opened != tt.opens {
				t.Errorf("breaker open = %v, want %v", opened, tt.opens)
			}
		})
	}
}

func TestVerifyNeedsAnAnswer(t *testing.T) {
	v, to := newVerify(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("<html>")) })
	if right, err := v.Check(t.Context(), to, logging.NewSecret("123456")); right || err == nil {
		t.Errorf("got %v, %v, want an error", right, err)
	}
}
