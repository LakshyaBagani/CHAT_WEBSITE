// Package app is a chat app without a screen: it logs in, keeps its messages in
// a small database in memory, and talks to the backend as docs/contracts/
// tells an app to. It knows nothing else about the services.
package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"golang.org/x/time/rate"
)

const (
	requestWait = 35 * time.Second // the website's link poll waits up to 25
	maxAnswer   = 1 << 20

	// The gateway allows 5 requests a second for each address on the login
	// paths. All test devices share one address, so they share this limit too.
	loginsPerSecond = 4.7
	loginBurst      = 2
)

// Client makes HTTP requests to the gateway. All devices of a test run share
// one, because the login limit counts for the address.
type Client struct {
	gateway string // http://localhost:18080
	origin  string // of the website
	http    *http.Client
	logins  *rate.Limiter
}

// NewClient makes a client. origin is what the website's browser would send.
func NewClient(gateway, origin string) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 64
	return &Client{
		gateway: strings.TrimSuffix(gateway, "/"), origin: origin,
		http:   &http.Client{Transport: transport, Timeout: requestWait},
		logins: rate.NewLimiter(loginsPerSecond, loginBurst),
	}
}

// APIError is an answer that is not a success.
type APIError struct {
	Status     int
	Code       string
	Reason     string
	RetryAfter time.Duration
}

func (e *APIError) Error() string {
	text := fmt.Sprintf("HTTP %d %s", e.Status, e.Code)
	if e.Reason != "" {
		text += " (" + e.Reason + ")"
	}
	return text
}

// Status returns the HTTP status and code of an error, or 0 if it is none of
// the backend's.
func Status(err error) (status int, code string) {
	var e *APIError
	if errors.As(err, &e) {
		return e.Status, e.Code
	}
	return 0, ""
}

// Request is one HTTP request.
type Request struct {
	Method, Path string
	Header       http.Header
	Body         any // sent as JSON; nil for none
}

func readError(resp *http.Response, body []byte) *APIError {
	var answer struct {
		Error struct {
			Code         string `json:"code"`
			Reason       string `json:"reason"`
			RetryAfterMS int64  `json:"retry_after_ms"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &answer) // the gateway's 401 has no JSON
	e := answer.Error
	return &APIError{resp.StatusCode, e.Code, e.Reason, time.Duration(e.RetryAfterMS) * time.Millisecond}
}

// Do sends a request and reads the answer into out, which can be nil. The
// limits of the gateway make it wait; every other refusal is an *APIError.
func (c *Client) Do(ctx context.Context, r Request, out any) (http.Header, error) {
	var payload []byte
	if r.Body != nil {
		var err error
		if payload, err = json.Marshal(r.Body); err != nil {
			return nil, fmt.Errorf("%s %s: %w", r.Method, r.Path, err)
		}
	}
	for {
		header, err := c.once(ctx, r, payload, out)
		var refused *APIError
		if !errors.As(err, &refused) || refused.Code != "rate_limited" {
			return header, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(refused.RetryAfter + rand.N(500*time.Millisecond)):
		}
	}
}

func (c *Client) once(ctx context.Context, r Request, payload []byte, out any) (http.Header, error) {
	name, _, _ := strings.Cut(r.Path, "?") // queries can hold ids of others
	if strings.HasPrefix(r.Path, "/v1/auth/") || strings.HasPrefix(r.Path, "/v1/link/") {
		if err := c.logins.Wait(ctx); err != nil {
			return nil, fmt.Errorf("%s %s: %w", r.Method, name, err)
		}
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, c.gateway+r.Path, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", r.Method, name, err)
	}
	for key, values := range r.Header {
		req.Header[key] = values
	}
	if r.Body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", r.Method, name, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", r.Method, name, err)
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%s %s: %w", r.Method, name, readError(resp, body))
	}
	if out != nil {
		if err := json.Unmarshal(body, out); err != nil {
			return nil, fmt.Errorf("%s %s: the answer is not the JSON of the contract", r.Method, name)
		}
	}
	return resp.Header, nil
}

// again reports whether a request that is safe to repeat should be repeated.
func again(err error) bool {
	if err == nil {
		return false
	}
	status, _ := Status(err)
	return status == 0 || status == http.StatusServiceUnavailable
}

// Persist repeats a safe request while the backend does not answer or says
// "try again", until ctx ends.
func Persist(ctx context.Context, do func() error) error {
	wait := 200 * time.Millisecond
	for {
		err := do()
		if !again(err) || ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait/2 + rand.N(wait/2)):
		}
		wait = min(2*wait, 3*time.Second)
	}
}

// Transfer moves a file to or from the address that the backend gave out.
func (c *Client) Transfer(ctx context.Context, method, address string, body []byte) (status int, answer []byte, err error) {
	req, err := http.NewRequestWithContext(ctx, method, address, bytes.NewReader(body))
	if err != nil {
		return 0, nil, errors.New("the address of a file is not a URL")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("%s a file: %w", method, errors.Unwrap(err)) // without the signed address
	}
	defer func() { _ = resp.Body.Close() }()
	answer, err = io.ReadAll(resp.Body)
	return resp.StatusCode, answer, err
}
