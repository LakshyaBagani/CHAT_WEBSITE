// Package httpapi serves the Notification part of the HTTP contract. Only the
// gateway can reach it: it checks the access token and says in three headers who
// is calling.
package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const maxBody = 16 << 10

type api struct {
	settings *notification.Settings
	log      *slog.Logger
	now      func() time.Time
}

// New returns the router.
func New(settings *notification.Settings, log *slog.Logger, now func() time.Time) *http.ServeMux {
	a := &api{settings, log, now}
	mux := http.NewServeMux()
	handle := func(pattern string, h callerHandler) { mux.Handle(pattern, a.answer(identify(h))) }

	handle("PUT /v1/push/token", phoneOnly(a.setToken))
	handle("DELETE /v1/push/token", phoneOnly(a.deleteToken))
	handle("GET /v1/mutes", a.mutes)
	handle("PUT /v1/mutes/{kind}/{chat_id}", a.mute)
	handle("DELETE /v1/mutes/{kind}/{chat_id}", a.unmute)

	mux.Handle("/", a.answer(func(http.ResponseWriter, *http.Request) error {
		return notification.Refuse(notification.NotFound, "Not found.")
	}))
	return mux
}

// handler answers a request or returns why it could not.
type handler func(http.ResponseWriter, *http.Request) error

// caller is who the gateway says is calling.
type caller struct {
	user   notification.UserID
	device notification.DeviceID
	phone  bool
}

type callerHandler func(http.ResponseWriter, *http.Request, caller) error

// statusOf is the HTTP status of each refusal.
var statusOf = map[notification.Code]int{
	notification.Invalid:         http.StatusBadRequest,
	notification.Unauthenticated: http.StatusUnauthorized,
	notification.PhoneOnly:       http.StatusForbidden,
	notification.NotFound:        http.StatusNotFound,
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
		var refusal *notification.Refusal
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
		users, devices, kinds := r.Header.Values("X-User-Id"), r.Header.Values("X-Device-Id"), r.Header.Values("X-Device-Kind")
		if len(users) != 1 || len(devices) != 1 || len(kinds) != 1 {
			return notification.Refuse(notification.Unauthenticated, "Log in again.")
		}
		u, userErr := notification.ParseID[notification.UserID](users[0])
		d, deviceErr := notification.ParseID[notification.DeviceID](devices[0])
		if userErr != nil || deviceErr != nil {
			return notification.Refuse(notification.Unauthenticated, "Log in again.")
		}
		ctx := logging.With(r.Context(), slog.Any(logging.KeyUserID, u), slog.Any(logging.KeyDeviceID, d))
		return h(w, r.WithContext(ctx), caller{u, d, kinds[0] == "phone"})
	}
}

func phoneOnly(h callerHandler) callerHandler {
	return func(w http.ResponseWriter, r *http.Request, c caller) error {
		if !c.phone {
			return notification.Refuse(notification.PhoneOnly, "Only a phone can do this.")
		}
		return h(w, r, c)
	}
}

func (a *api) setToken(w http.ResponseWriter, r *http.Request, c caller) error {
	var body struct {
		Platform string `json:"platform"`
		Token    string `json:"token"`
		Voip     string `json:"voip_token"`
		HideText bool   `json:"hide_text"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	return noContent(w, a.settings.SetPhone(r.Context(), c.user, notification.Phone{
		Device: c.device, Platform: notification.Platform(body.Platform),
		Token: logging.NewSecret(body.Token), Voip: logging.NewSecret(body.Voip), HideText: body.HideText,
	}))
}

func (a *api) deleteToken(w http.ResponseWriter, r *http.Request, c caller) error {
	return noContent(w, a.settings.DeletePhone(r.Context(), c.user, c.device))
}

func (a *api) mutes(w http.ResponseWriter, r *http.Request, c caller) error {
	list, err := a.settings.Mutes(r.Context(), c.user)
	if err != nil {
		return err
	}
	type chat struct {
		Kind notification.ChatKind `json:"kind"`
		ID   string                `json:"id"`
	}
	type mute struct {
		Chat  chat  `json:"chat"`
		Until int64 `json:"muted_until_ms"`
	}
	mutes := make([]mute, len(list))
	for i, m := range list {
		mutes[i] = mute{chat{m.Chat.Kind, m.Chat.ID.String()}, notification.UntilMillis(m.Until, a.now())}
	}
	writeJSON(w, http.StatusOK, map[string]any{"mutes": mutes})
	return nil
}

func (a *api) mute(w http.ResponseWriter, r *http.Request, c caller) error {
	chat, err := readChat(r)
	if err != nil {
		return err
	}
	var body struct {
		For notification.MuteFor `json:"for"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	until, err := a.settings.Mute(r.Context(), c.user, chat, body.For)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]int64{"muted_until_ms": notification.UntilMillis(until, a.now())})
	return nil
}

func (a *api) unmute(w http.ResponseWriter, r *http.Request, c caller) error {
	chat, err := readChat(r)
	if err != nil {
		return err
	}
	return noContent(w, a.settings.Unmute(r.Context(), c.user, chat))
}

func readChat(r *http.Request) (c notification.Chat, err error) {
	c.Kind = notification.ChatKind(r.PathValue("kind"))
	if c.Kind != notification.Direct && c.Kind != notification.Group {
		return c, notification.Refuse(notification.Invalid, "The kind of chat must be direct or group.")
	}
	if c.ID, err = notification.ParseID[notification.ChatID](r.PathValue("chat_id")); err != nil {
		return c, notification.Refuse(notification.Invalid, "The chat id must be a UUID.")
	}
	return c, nil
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
		return notification.Refuse(notification.Invalid, "The body is too large.")
	}
	return notification.Refuse(notification.Invalid, "The body is not valid JSON.") // err can quote the body
}
