// Package httpapi serves the Group part of the HTTP contract. Only the gateway
// can reach it: it checks the access token and says in three headers who is
// calling.
package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const maxBody = 64 << 10 // 1,023 members need about 40 KB

// Options add to the first version of the contract. The zero value is that
// version, byte for byte.
type Options struct {
	// JoinTimes: the list of members says when each of them joined.
	JoinTimes bool
}

type api struct {
	groups  *group.Service
	options Options
	log     *slog.Logger
}

// New returns the router.
func New(groups *group.Service, options Options, log *slog.Logger) *http.ServeMux {
	a := &api{groups, options, log}
	mux := http.NewServeMux()
	handle := func(pattern string, h callerHandler) { mux.Handle(pattern, a.answer(identify(h))) }
	inGroup := func(pattern string, h groupHandler) { handle(pattern, readGroup(h)) }

	handle("POST /v1/groups", a.create)
	handle("GET /v1/groups", a.list)
	inGroup("GET /v1/groups/{id}", a.get)
	inGroup("PATCH /v1/groups/{id}", a.setInfo)
	inGroup("PATCH /v1/groups/{id}/policies", a.setPolicies)
	inGroup("GET /v1/groups/{id}/members", a.members)
	inGroup("POST /v1/groups/{id}/members", a.addMembers)
	inGroup("DELETE /v1/groups/{id}/members/{user_id}", a.removeMember)
	inGroup("PUT /v1/groups/{id}/members/{user_id}/role", a.setRole)

	mux.Handle("/", a.answer(func(http.ResponseWriter, *http.Request) error {
		return group.Refuse(group.NotFound, "Not found.")
	}))
	return mux
}

// handler answers a request or returns why it could not.
type handler func(http.ResponseWriter, *http.Request) error

// callerHandler also knows who is calling.
type callerHandler func(http.ResponseWriter, *http.Request, group.UserID) error

// groupHandler also knows which group it is about.
type groupHandler func(http.ResponseWriter, *http.Request, group.UserID, group.ID) error

// statusOf is the HTTP status of each refusal.
var statusOf = map[group.Code]int{
	group.Invalid:         http.StatusBadRequest,
	group.UnknownUser:     http.StatusBadRequest,
	group.Unauthenticated: http.StatusUnauthorized,
	group.Forbidden:       http.StatusForbidden,
	group.NotFound:        http.StatusNotFound,
	group.GroupFull:       http.StatusConflict,
	group.LastAdmin:       http.StatusConflict,
}

type errorBody struct {
	Code         string `json:"code"`
	Message      string `json:"message"`
	RetryAfterMS int64  `json:"retry_after_ms"`
}

// answer turns the error of a handler into the contract's error.
func (a *api) answer(h handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store") // private data
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		err := h(w, r)
		if err == nil {
			return
		}
		var refusal *group.Refusal
		if errors.As(err, &refusal) {
			writeJSON(w, statusOf[refusal.Code], map[string]errorBody{"error": {Code: string(refusal.Code), Message: refusal.Message}})
			return
		}
		if r.Context().Err() == nil { // otherwise the caller left
			a.log.ErrorContext(r.Context(), "HTTP request", "route", r.Pattern, "err", err)
		}
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]errorBody{"error": {
			Code: "unavailable", Message: "Try again.", RetryAfterMS: 1000,
		}})
	})
}

// identify reads who is calling. Each header must be there exactly once: two
// values would mean that one of them did not come from the gateway.
func identify(h callerHandler) handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		users, devices := r.Header.Values("X-User-Id"), r.Header.Values("X-Device-Id")
		if len(users) != 1 || len(devices) != 1 {
			return group.Refuse(group.Unauthenticated, "Log in again.")
		}
		u, userErr := group.ParseID[group.UserID](users[0])
		d, deviceErr := group.ParseID[group.DeviceID](devices[0])
		if userErr != nil || deviceErr != nil {
			return group.Refuse(group.Unauthenticated, "Log in again.")
		}
		ctx := logging.With(r.Context(), slog.Any(logging.KeyUserID, u), slog.Any(logging.KeyDeviceID, d))
		return h(w, r.WithContext(ctx), u)
	}
}

func readGroup(h groupHandler) callerHandler {
	return func(w http.ResponseWriter, r *http.Request, caller group.UserID) error {
		id, err := parse[group.ID](r.PathValue("id"), "The group id")
		if err != nil {
			return err
		}
		return h(w, r.WithContext(logging.With(r.Context(), slog.Any(logging.KeyChatID, id))), caller, id)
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
		return group.Refuse(group.Invalid, "The body is too large.")
	}
	return group.Refuse(group.Invalid, "The body is not valid JSON.") // err can quote the body
}

func parse[T group.AnyID](text, field string) (T, error) {
	id, err := group.ParseID[T](text)
	if err != nil {
		return id, group.Refuse(group.Invalid, field+" must be a UUID.")
	}
	return id, nil
}
