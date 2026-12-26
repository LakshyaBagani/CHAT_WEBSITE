// Package provider has what the senders for Google and Apple share: careful HTTP
// calls, and the breaker around a sender.
package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/sony/gobreaker/v2"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	maxAnswer = 64 << 10
	maxAfter  = time.Hour // a longer Retry-After is not believed
)

// NewClient makes an HTTP client for one provider. HTTP/2 connections that died
// silently are noticed by a ping. Calls are limited by their context.
func NewClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:               http.ProxyFromEnvironment,
			ForceAttemptHTTP2:   true,
			TLSHandshakeTimeout: 5 * time.Second,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     10 * time.Minute,
			HTTP2:               &http.HTTP2Config{SendPingTimeout: 30 * time.Second, PingTimeout: 5 * time.Second},
		},
		// A redirect would carry the login to another address.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Do sends a request and decodes a JSON answer into answer, whatever the status
// is. An answer that is not JSON leaves it empty. The error is a
// *notification.TryLater without the address, which can contain a push token.
func Do(client *http.Client, req *http.Request, answer any) (status int, header http.Header, err error) {
	resp, err := client.Do(req)
	if err != nil {
		var failed *url.Error
		if errors.As(err, &failed) {
			err = failed.Err
		}
		reason := "no answer"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "timeout"
		}
		return 0, nil, &notification.TryLater{Reason: reason}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return 0, nil, &notification.TryLater{Reason: "the answer was cut off"}
	}
	_ = json.Unmarshal(body, answer) // the status is enough
	return resp.StatusCode, resp.Header, nil
}

// Post makes a request with a JSON body.
func Post(ctx context.Context, address string, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("the address of the provider is not valid") // err contains it
	}
	req.Header.Set("Content-Type", "application/json")
	return req, nil
}

// RetryAfter reads the header with that name: seconds or a date.
func RetryAfter(h http.Header, now time.Time) time.Duration {
	text := h.Get("Retry-After")
	after := time.Duration(0)
	if seconds, err := strconv.Atoi(text); err == nil {
		after = time.Duration(min(seconds, int(maxAfter/time.Second))) * time.Second
	} else if at, err := http.ParseTime(text); err == nil {
		after = at.Sub(now)
	}
	return min(max(0, after), maxAfter)
}

// Reason makes a provider's error code safe for logs.
func Reason(status int, code string) string {
	plain := code != "" && len(code) <= 64 && !strings.ContainsFunc(code, func(r rune) bool {
		return r != '_' && (r < 'A' || r > 'Z') && (r < 'a' || r > 'z')
	})
	if !plain {
		return fmt.Sprintf("status %d", status)
	}
	return fmt.Sprintf("status %d %s", status, code)
}

// Guarded stops calls to a provider that keeps failing.
type Guarded struct {
	name    string
	sender  notification.Sender
	tel     *telemetry.Telemetry
	breaker *breaker.Breaker
}

// Guard puts a breaker around a sender. name is the one in the metrics.
func Guard(name string, sender notification.Sender, t *telemetry.Telemetry) *Guarded {
	return &Guarded{name: name, sender: sender, tel: t, breaker: breaker.New(name, inTrouble, t.SetBreaker)}
}

// inTrouble: a bad token or a refused push says nothing bad about the provider.
func inTrouble(err error) bool {
	var later *notification.TryLater
	return errors.As(err, &later) && !later.OnePhone
}

// Send sends, or answers notification.ErrPaused at once.
func (g *Guarded) Send(ctx context.Context, p notification.Push) error {
	err := g.breaker.Do(func() error {
		done := g.tel.Dependency(ctx, g.name, "send")
		err := g.sender.Send(ctx, p)
		if inTrouble(err) {
			done(err)
		} else {
			done(nil)
		}
		return err
	})
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		return fmt.Errorf("%s: %w", g.name, notification.ErrPaused)
	}
	return err
}
