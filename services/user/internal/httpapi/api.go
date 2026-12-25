// Package httpapi serves the User part of the HTTP contract. Only the gateway
// can reach it: it checks the access token and says in three headers who is
// calling.
package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/account"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/device"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/login"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const maxBody = 64 << 10 // 1,000 phone numbers need about 20 KB

// Deps are what the handlers call.
type Deps struct {
	Login        *login.Service
	Codes        *login.Codes
	Keys         *login.Keys
	Devices      *device.Service
	Accounts     *account.Service
	CookieSecure bool
	Log          *slog.Logger
	// Stopping is closed when the server shuts down, which ends long waits.
	Stopping <-chan struct{}
}

type api struct{ Deps }

// New returns the router.
func New(d Deps) *http.ServeMux {
	a := &api{d}
	mux := http.NewServeMux()
	open := func(pattern string, h handler) { mux.Handle(pattern, a.answer(h)) }
	anyDevice := func(pattern string, h callerHandler) { mux.Handle(pattern, a.answer(a.identify(h))) }
	phone := func(pattern string, h callerHandler) { mux.Handle(pattern, a.answer(a.identify(phoneOnly(h)))) }

	open("POST /v1/auth/otp", a.requestCode)
	open("POST /v1/auth/verify", a.verify)
	open("POST /v1/auth/refresh", a.refresh)
	open("POST /v1/link/sessions", a.startLink)
	open("GET /v1/link/sessions/{link_id}", a.waitLink)
	open("GET /.well-known/jwks.json", a.jwks)

	anyDevice("POST /v1/auth/logout", a.logout)
	anyDevice("GET /v1/me", a.me)
	anyDevice("PATCH /v1/me", a.updateMe)
	anyDevice("GET /v1/users", a.profiles)
	anyDevice("GET /v1/devices", a.devices)
	anyDevice("DELETE /v1/devices/{device_id}", a.removeDevice)
	phone("POST /v1/link/approve", a.approveLink)
	phone("POST /v1/account/delete-code", a.requestDeletion)
	phone("DELETE /v1/account", a.deleteAccount)

	anyDevice("GET /v1/blocks", a.blocks)
	anyDevice("PUT /v1/blocks/{user_id}", a.block)
	anyDevice("DELETE /v1/blocks/{user_id}", a.unblock)
	phone("POST /v1/contacts/match", a.matchContacts)

	open("/", func(http.ResponseWriter, *http.Request) error { return user.Refuse(user.NotFound, "Not found.") })
	return mux
}

// handler answers a request or returns why it could not.
type handler func(http.ResponseWriter, *http.Request) error

// callerHandler also knows who is calling.
type callerHandler func(http.ResponseWriter, *http.Request, user.Caller) error

// statusOf is the HTTP status of each refusal.
var statusOf = map[user.Code]int{
	user.Invalid:         http.StatusBadRequest,
	user.WrongCode:       http.StatusBadRequest,
	user.Unauthenticated: http.StatusUnauthorized,
	user.SessionEnded:    http.StatusUnauthorized,
	user.Forbidden:       http.StatusForbidden,
	user.PhoneOnly:       http.StatusForbidden,
	user.NotFound:        http.StatusNotFound,
	user.CodeExpired:     http.StatusNotFound,
	user.TooManyDevices:  http.StatusConflict,
	user.Expired:         http.StatusGone,
	user.RateLimited:     http.StatusTooManyRequests,
	user.OTPLimit:        http.StatusTooManyRequests,
	user.Wait:            http.StatusTooManyRequests,
	user.ContactLimit:    http.StatusTooManyRequests,
}

type errorBody struct {
	Code         string         `json:"code"`
	Message      string         `json:"message"`
	RetryAfterMS int64          `json:"retry_after_ms"`
	TriesLeft    int            `json:"tries_left,omitempty"`
	Reason       user.EndReason `json:"reason,omitempty"`
}

// answer turns the error of a handler into the contract's error.
func (a *api) answer(h handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store") // tokens and private data
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		err := h(w, r)
		if err == nil {
			return
		}
		var refusal *user.Refusal
		if errors.As(err, &refusal) {
			if refusal.RetryAfter > 0 {
				w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(refusal.RetryAfter.Seconds()))))
			}
			writeJSON(w, statusOf[refusal.Code], map[string]errorBody{"error": {
				Code: string(refusal.Code), Message: refusal.Message, RetryAfterMS: refusal.RetryAfter.Milliseconds(),
				TriesLeft: refusal.TriesLeft, Reason: refusal.Reason,
			}})
			return
		}
		if r.Context().Err() == nil { // otherwise the caller left
			a.Log.ErrorContext(r.Context(), "HTTP request", "route", r.Pattern, "err", err)
		}
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]errorBody{"error": {
			Code: "unavailable", Message: "Try again.", RetryAfterMS: 1000,
		}})
	})
}

// identify reads who is calling and checks that the device is still logged in.
func (a *api) identify(h callerHandler) handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		c, err := readCaller(r.Header)
		if err != nil {
			return err
		}
		if err := a.Login.Authorize(r.Context(), c); err != nil {
			return err
		}
		ctx := logging.With(r.Context(), slog.Any(logging.KeyUserID, c.User), slog.Any(logging.KeyDeviceID, c.Device))
		return h(w, r.WithContext(ctx), c)
	}
}

// readCaller accepts each header exactly once: two values would mean that one
// of them did not come from the gateway.
func readCaller(h http.Header) (user.Caller, error) {
	refused := user.Refuse(user.Unauthenticated, "Log in again.")
	users, devices, kinds := h.Values("X-User-Id"), h.Values("X-Device-Id"), h.Values("X-Device-Kind")
	if len(users) != 1 || len(devices) != 1 || len(kinds) != 1 {
		return user.Caller{}, refused
	}
	u, userErr := user.ParseID[user.ID](users[0])
	d, deviceErr := user.ParseID[user.DeviceID](devices[0])
	kind := user.DeviceKind(kinds[0])
	if userErr != nil || deviceErr != nil || kind != user.Phone && kind != user.Web {
		return user.Caller{}, refused
	}
	return user.Caller{User: u, Device: d, Kind: kind}, nil
}

func phoneOnly(h callerHandler) callerHandler {
	return func(w http.ResponseWriter, r *http.Request, c user.Caller) error {
		if c.Kind != user.Phone {
			return user.Refuse(user.PhoneOnly, "Only the phone can do this.")
		}
		return h(w, r, c)
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body) // the caller left: nothing to do
}

func noContent(w http.ResponseWriter, err error) error {
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
	}
	return err
}

// readJSON fills dst from the body. Unknown fields are ignored. An empty body
// counts as {}.
func readJSON(r *http.Request, dst any) error {
	decoder := json.NewDecoder(r.Body)
	err := decoder.Decode(dst)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err == nil {
		if _, err = decoder.Token(); errors.Is(err, io.EOF) {
			return nil
		}
	}
	var tooLong *http.MaxBytesError
	if errors.As(err, &tooLong) {
		return user.Refuse(user.Invalid, "The body is too large.")
	}
	return user.Refuse(user.Invalid, "The body is not valid JSON.") // err can quote the body
}

func parse[T user.AnyID](text, field string) (T, error) {
	id, err := user.ParseID[T](text)
	if err != nil {
		return id, user.Refuse(user.Invalid, field+" must be a UUID.")
	}
	return id, nil
}
