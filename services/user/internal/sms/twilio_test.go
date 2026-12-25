package sms

import (
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sony/gobreaker/v2"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const testPhone = "+14155550123"

func newSender(t *testing.T, h http.HandlerFunc) (*Twilio, user.Number) {
	t.Helper()
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "user"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	number, err := user.ParseNumber(testPhone)
	if err != nil {
		t.Fatal(err)
	}
	return NewTwilio(TwilioOptions{BaseURL: server.URL, AccountSID: "AC1", AuthToken: logging.NewSecret("token"), From: "+15005550006"}, tel), number
}

func TestTwilioSend(t *testing.T) {
	calls := 0
	s, to := newSender(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		account, password, _ := r.BasicAuth()
		if r.Method != http.MethodPost || r.URL.Path != "/2010-04-01/Accounts/AC1/Messages.json" || account != "AC1" || password != "token" {
			t.Errorf("wrong request: %s %s", r.Method, r.URL.Path)
		}
		if r.PostFormValue("To") != testPhone || r.PostFormValue("From") != "+15005550006" || r.PostFormValue("Body") != "123456 is it" {
			t.Errorf("wrong form: %v", r.PostForm)
		}
		w.WriteHeader(http.StatusCreated)
	})
	if err := s.Send(t.Context(), to, "123456 is it"); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Errorf("%d calls, want 1", calls)
	}
}

func TestTwilioErrors(t *testing.T) {
	for name, tt := range map[string]struct {
		status   int
		opens    bool // do repeated errors stop all sending?
		location string
	}{
		"refused number": {status: http.StatusBadRequest},
		"wrong password": {status: http.StatusUnauthorized},
		"redirect":       {status: http.StatusTemporaryRedirect, location: "/elsewhere"},
		"outage":         {status: http.StatusInternalServerError, opens: true},
		"too many":       {status: http.StatusTooManyRequests, opens: true},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			s, to := newSender(t, func(w http.ResponseWriter, _ *http.Request) {
				calls++
				w.Header().Set("Location", tt.location)
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(`{"code": 21211, "message": "The number ` + testPhone + ` is not valid, body 123456"}`))
			})
			err := s.Send(t.Context(), to, "123456 is it")
			if err == nil || calls != 1 {
				t.Fatalf("error %v after %d calls, want an error after 1", err, calls)
			}
			if strings.Contains(err.Error(), testPhone) || strings.Contains(err.Error(), "123456") {
				t.Errorf("the error shows the number or the code: %v", err)
			}
			for range 5 {
				err = s.Send(t.Context(), to, "123456 is it")
			}
			if opened := errors.Is(err, gobreaker.ErrOpenState); opened != tt.opens {
				t.Errorf("breaker open = %v, want %v", opened, tt.opens)
			}
		})
	}
}

func TestTwilioHidesTheAddress(t *testing.T) {
	s, to := newSender(t, nil)
	s.options.BaseURL = "http://127.0.0.1:1"
	err := s.Send(t.Context(), to, "123456 is it")
	if err == nil || strings.Contains(err.Error(), "AC1") {
		t.Errorf("got %v, want an error without the account", err)
	}
}
