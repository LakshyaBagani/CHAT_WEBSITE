// Package phone plays the app of one user, in a size that fits many thousand
// times into one process. It follows docs/contracts/websocket.md: it keeps
// unsent messages, sends them in order, repeats them with the same id, confirms
// what it has received and connects again after a close.
//
// It is not the client of test/e2e/app, because that one keeps every message
// and wakes up ten times a second. The rules for sending are the same code.
package phone

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
)

const (
	requestWait = 10 * time.Second
	maxAnswer   = 1 << 20
)

// Backend is the way to the gateways. All phones of a worker share it.
type Backend struct {
	Gateways []string // http://host:port
	Codes    []string // admin pages of the User service, for the login codes
	// Failed hears of every request that went wrong, and of every WebSocket that
	// got no welcome. It must not wait. The trace finds what the services have
	// logged about it. It can be nil.
	Failed func(request, trace string, err error)

	http  *http.Client
	files *http.Client // without a time limit of its own
}

// NewBackend makes a backend. perHost is how many quiet connections to keep.
func NewBackend(gateways, codes []string, perHost int) *Backend {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns, t.MaxIdleConnsPerHost, t.IdleConnTimeout = 0, perHost, 30*time.Second
	t.DialContext = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	return &Backend{Gateways: gateways, Codes: codes, http: &http.Client{Transport: t, Timeout: requestWait}, files: &http.Client{Transport: t}}
}

func (b *Backend) gateway(user int) string {
	return strings.TrimSuffix(b.Gateways[user%len(b.Gateways)], "/")
}

// call sends one HTTP request to the gateway of a user. It repeats nothing.
func (b *Backend) call(ctx context.Context, user int, method, path string, token app.Secret, body, out any) error {
	return b.callWith(ctx, user, method, path, token, body, out, "")
}

func (b *Backend) callWith(ctx context.Context, user int, method, path string, token app.Secret, body, out any, key string) error {
	name, _, _ := strings.Cut(path, "?")
	var payload io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("%s %s: %w", method, name, err)
		}
		payload = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, b.gateway(user)+path, payload)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, name, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+string(token))
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	return b.do(req, method+" "+name, out)
}

func (b *Backend) do(req *http.Request, name string, out any) (err error) {
	trace := newTrace()
	req.Header.Set(traceHeader, trace.header())
	defer func() { b.report(req.Context(), name, trace, err) }()
	resp, err := b.http.Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", name, errors.Unwrap(err)) // without the address
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if resp.StatusCode >= 300 {
		var answer struct {
			Error struct {
				Code         string `json:"code"`
				Reason       string `json:"reason"`
				RetryAfterMS int64  `json:"retry_after_ms"`
			} `json:"error"`
		}
		_ = json.Unmarshal(body, &answer) // the 401 of the gateway has no JSON
		e := answer.Error
		return fmt.Errorf("%s: %w", name, &app.APIError{Status: resp.StatusCode, Code: e.Code, Reason: e.Reason, RetryAfter: time.Duration(e.RetryAfterMS) * time.Millisecond})
	}
	if out != nil {
		if err := json.Unmarshal(body, out); err != nil {
			return fmt.Errorf("%s: the answer is not that of the contract", name)
		}
	}
	return nil
}

// report passes an error on, unless we have ended the request ourselves.
func (b *Backend) report(ctx context.Context, request string, t trace, err error) {
	if b.Failed != nil && err != nil && !errors.Is(ctx.Err(), context.Canceled) {
		b.Failed(request, t.id(), err)
	}
}

const traceHeader = "traceparent"

// trace names one request in the logs of all services (W3C Trace Context). It
// does not ask them to record more than the logs.
type trace [3]uint64

func newTrace() trace { return trace{rand.Uint64(), rand.Uint64() | 1, rand.Uint64() | 1} }

func (t trace) id() string     { return fmt.Sprintf("%016x%016x", t[0], t[1]) }
func (t trace) header() string { return fmt.Sprintf("00-%s-%016x-00", t.id(), t[2]) }

// Again reports whether a request failed for a reason that can pass.
func Again(err error) bool {
	status, _ := app.Status(err)
	return err != nil && (status == 0 || status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable)
}

// Persist repeats a safe request, with growing waits, until ctx ends.
func Persist(ctx context.Context, do func() error) error {
	wait := 200 * time.Millisecond
	for {
		err := do()
		if !Again(err) || ctx.Err() != nil {
			return err
		}
		var refused *app.APIError
		if errors.As(err, &refused) {
			wait = max(wait, refused.RetryAfter)
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait/2 + rand.N(wait/2+1)):
		}
		wait = min(2*wait, 5*time.Second)
	}
}
