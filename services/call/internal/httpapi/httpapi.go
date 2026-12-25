// Package httpapi serves the Call part of the HTTP contract, and the webhook of
// the media server. Only the gateway can reach the first: it checks the access
// token and says in headers who is calling. It does not pass on the second.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/webhook"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	maxWebhook = 1 << 20
	// workWait limits one request. The media server waits longer.
	workWait = 5 * time.Second
)

// Service has the rules: a *call.Service.
type Service interface {
	Active(ctx context.Context, u call.UserID, g call.GroupID) (*call.Active, error)
	Renew(ctx context.Context, who call.Device, id call.ID) (*call.Access, error)
	ParticipantJoined(ctx context.Context, id call.ID, v call.Participant) error
	ParticipantLeft(ctx context.Context, id call.ID, v call.Participant) error
	RoomFinished(ctx context.Context, id call.ID) error
}

type api struct {
	calls Service
	keys  auth.KeyProvider
	log   *slog.Logger
}

// New returns the router. The media server signs its webhooks with the key.
func New(calls Service, key string, secret logging.Secret, log *slog.Logger) *http.ServeMux {
	a := &api{calls, auth.NewSimpleKeyProvider(key, secret.Reveal()), log}
	mux := http.NewServeMux()
	mux.Handle("GET /v1/calls/active", a.answer(a.active))
	mux.Handle("GET /v1/calls/{call_id}/access", a.answer(a.access))
	mux.HandleFunc("POST /internal/livekit/webhook", a.webhook)
	mux.Handle("/", a.answer(func(http.ResponseWriter, *http.Request, call.Device) error { return call.ErrNotFound }))
	return mux
}

var (
	errInvalid = errors.New("a value is not a UUID")
	errLogin   = errors.New("no login")
)

type handler func(http.ResponseWriter, *http.Request, call.Device) error

type errorBody struct {
	Code         string `json:"code"`
	Message      string `json:"message"`
	RetryAfterMS int64  `json:"retry_after_ms"`
}

// answer reads who is calling, and turns errors into those of the contract.
func (a *api) answer(h handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store") // the answers hold credentials
		ctx, cancel := context.WithTimeout(r.Context(), workWait)
		defer cancel()
		who, err := identify(r)
		if err == nil {
			ctx = logging.With(ctx, slog.Any(logging.KeyUserID, who.User), slog.Any(logging.KeyDeviceID, who.ID))
			err = h(w, r.WithContext(ctx), who)
		}
		status, body := http.StatusServiceUnavailable, errorBody{"unavailable", "Try again.", 1000}
		switch {
		case err == nil:
			return
		case errors.Is(err, errInvalid):
			status, body = http.StatusBadRequest, errorBody{"invalid", "The id must be a UUID.", 0}
		case errors.Is(err, errLogin):
			status, body = http.StatusUnauthorized, errorBody{"unauthenticated", "Log in again.", 0}
		case errors.Is(err, call.ErrNotAllowed):
			status, body = http.StatusForbidden, errorBody{"forbidden", "You are not in this group.", 0}
		case errors.Is(err, call.ErrNotFound):
			status, body = http.StatusNotFound, errorBody{"not_found", "Not found.", 0}
		default:
			if r.Context().Err() == nil { // otherwise the caller left
				a.log.ErrorContext(ctx, "HTTP request", "route", r.Pattern, "err", err)
			}
			w.Header().Set("Retry-After", "1")
		}
		writeJSON(w, status, map[string]errorBody{"error": body})
	})
}

// identify needs each header exactly once: two values would mean that one of
// them did not come from the gateway.
func identify(r *http.Request) (call.Device, error) {
	users, devices := r.Header.Values("X-User-Id"), r.Header.Values("X-Device-Id")
	if len(users) != 1 || len(devices) != 1 {
		return call.Device{}, errLogin
	}
	user, userErr := uuid.Parse(users[0])
	device, deviceErr := uuid.Parse(devices[0])
	if userErr != nil || deviceErr != nil {
		return call.Device{}, errLogin
	}
	return call.Device{User: call.UserID(user), ID: call.DeviceID(device)}, nil
}

func (a *api) active(w http.ResponseWriter, r *http.Request, who call.Device) error {
	group, err := uuid.Parse(r.URL.Query().Get("group_id"))
	if err != nil {
		return errInvalid
	}
	running, err := a.calls.Active(r.Context(), who.User, call.GroupID(group))
	if err != nil {
		return err
	}
	type callJSON struct {
		CallID       string   `json:"call_id"`
		CallerID     string   `json:"caller_id"`
		Video        bool     `json:"video"`
		Participants []string `json:"participants"`
	}
	var body struct {
		Call *callJSON `json:"call"`
	}
	if running != nil {
		body.Call = &callJSON{running.Call.String(), running.Caller.String(), running.Video, []string{}}
		for _, u := range running.Participants {
			body.Call.Participants = append(body.Call.Participants, u.String())
		}
	}
	writeJSON(w, http.StatusOK, body)
	return nil
}

type iceServerJSON struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username"`
	Credential string   `json:"credential"`
}

type iceJSON struct {
	Servers     []iceServerJSON `json:"servers"`
	ExpiresAtMS int64           `json:"expires_at_ms"`
}

type liveKitJSON struct {
	URL   string `json:"url"`
	Token string `json:"token"`
}

type accessJSON struct {
	ICE     *iceJSON     `json:"ice,omitempty"`
	LiveKit *liveKitJSON `json:"livekit,omitempty"`
}

func (a *api) access(w http.ResponseWriter, r *http.Request, who call.Device) error {
	id, err := uuid.Parse(r.PathValue("call_id"))
	if err != nil {
		return errInvalid
	}
	got, err := a.calls.Renew(r.Context(), who, call.ID(id))
	if err != nil {
		return err
	}
	var body struct {
		Access accessJSON `json:"access"`
	}
	if ice := got.ICE; ice != nil {
		body.Access.ICE = &iceJSON{[]iceServerJSON{{ice.URLs, ice.Username, ice.Credential.Reveal()}}, ice.Expires.UnixMilli()}
	}
	if room := got.LiveKit; room != nil {
		body.Access.LiveKit = &liveKitJSON{room.URL, room.Token.Reveal()}
	}
	writeJSON(w, http.StatusOK, body)
	return nil
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body) // the caller left: nothing to do
}

// webhook takes the events of the media server. Their signature covers the
// whole body. After an answer of 5xx the media server sends the event again.
func (a *api) webhook(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), workWait)
	defer cancel()
	r.Body = http.MaxBytesReader(w, r.Body, maxWebhook)
	e, err := webhook.ReceiveWebhookEvent(r, a.keys)
	if err != nil {
		// Not the error: it could quote the body or the token.
		a.log.WarnContext(ctx, "refused a webhook")
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	id, err := uuid.Parse(e.GetRoom().GetName())
	if err != nil {
		return // not one of our rooms
	}
	if err := a.handle(ctx, call.ID(id), e); err != nil {
		a.log.WarnContext(ctx, "cannot handle a webhook", "event", e.GetEvent(), "call_id", id, "err", err)
		w.WriteHeader(http.StatusServiceUnavailable)
	}
}

func (a *api) handle(ctx context.Context, id call.ID, e *livekit.WebhookEvent) error {
	if e.GetEvent() == webhook.EventRoomFinished {
		return a.calls.RoomFinished(ctx, id)
	}
	v, ok := clients.ReadParticipant(e.GetParticipant())
	if !ok {
		return nil
	}
	switch e.GetEvent() {
	case webhook.EventParticipantJoined:
		return a.calls.ParticipantJoined(ctx, id, v)
	case webhook.EventParticipantLeft:
		return a.calls.ParticipantLeft(ctx, id, v)
	}
	return nil
}
