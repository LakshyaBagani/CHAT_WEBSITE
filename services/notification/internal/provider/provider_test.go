package provider

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

type sender struct {
	err   error
	calls int
}

func (s *sender) Send(context.Context, notification.Push) error { s.calls++; return s.err }

func TestBreaker(t *testing.T) {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "notification"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		err   error
		opens bool
	}{
		"in trouble":     {&notification.TryLater{Reason: "status 500"}, true},
		"about a phone":  {&notification.TryLater{Reason: "status 429", OnePhone: true}, false},
		"bad token":      {notification.ErrBadToken, false},
		"refused a push": {errors.New("status 400"), false},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &sender{err: tt.err}
				g := Guard("fcm", s, tel)
				for range 20 {
					_ = g.Send(t.Context(), notification.Push{})
				}
				err := g.Send(t.Context(), notification.Push{})
				if errors.Is(err, notification.ErrPaused) != tt.opens || (s.calls == 5) != tt.opens {
					t.Fatalf("%v after %d calls", err, s.calls)
				}
				s.err = nil
				time.Sleep(5*time.Second + time.Millisecond)
				if err := g.Send(t.Context(), notification.Push{}); err != nil {
					t.Errorf("after the pause: %v", err)
				}
			})
		})
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	for text, want := range map[string]time.Duration{
		"": 0, "x": 0, "-5": 0, "7": 7 * time.Second, "999999": time.Hour,
		now.Add(time.Minute).UTC().Format(http.TimeFormat):  time.Minute,
		now.Add(-time.Minute).UTC().Format(http.TimeFormat): 0,
	} {
		if got := RetryAfter(http.Header{"Retry-After": {text}}, now); got != want {
			t.Errorf("%q: %v, want %v", text, got, want)
		}
	}
}
