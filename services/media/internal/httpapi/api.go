// Package httpapi serves the Media part of the HTTP contract. Only the gateway
// can reach it: it checks the access token and says in three headers who is
// calling.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/file"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/reupload"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/transfer"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	maxBody   = 16 << 10
	timeLimit = 9 * time.Second // the gateway waits 10
)

// Deps are what the handlers call.
type Deps struct {
	Files     *file.Service
	Requests  *reupload.Service
	Transfers *transfer.Service
	Log       *slog.Logger
}

type api struct{ Deps }

// New returns the router.
func New(d Deps) http.Handler {
	a := &api{d}
	mux := http.NewServeMux()
	handle := func(pattern string, h handler) { mux.Handle(pattern, a.answer(h)) }
	notFound := func(http.ResponseWriter, *http.Request, media.Caller) error {
		return media.Refuse(media.NotFound, "Not found.")
	}

	handle("POST /v1/media", a.startUpload)
	handle("GET /v1/media/{file_id}/parts", a.uploadedParts)
	handle("POST /v1/media/{file_id}/parts", a.partURLs)
	handle("POST /v1/media/{file_id}/complete", a.completeUpload)
	handle("GET /v1/media/{file_id}/download", a.download)

	handle("POST /v1/transfers", a.startTransfer)
	handle("POST /v1/transfers/claim", a.claimTransfer)
	handle("GET /v1/transfers/{id}", a.transferStatus)
	handle("POST /v1/transfers/{id}/parts", a.startPart)
	handle("POST /v1/transfers/{id}/parts/{n}/complete", a.partArrived)
	handle("POST /v1/transfers/{id}/uploaded", a.allUploaded)
	handle("GET /v1/transfers/{id}/parts/{n}/download", a.downloadPart)
	handle("POST /v1/transfers/{id}/parts/{n}/saved", a.partSaved)
	handle("POST /v1/transfers/{id}/finish", a.finishTransfer)

	handle("/", notFound)

	// A router of their own: to one router, /v1/media/requests/{request_id} and
	// /v1/media/{file_id}/parts are a conflict.
	const prefix = "/v1/media/requests"
	requests := http.NewServeMux()
	requests.Handle("POST "+prefix, a.answer(a.askPhone))
	requests.Handle("GET "+prefix+"/{request_id}", a.answer(a.requestState))
	requests.Handle("POST "+prefix+"/{request_id}/done", a.answer(a.answerRequest))
	requests.Handle("/", a.answer(notFound))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == prefix || strings.HasPrefix(r.URL.Path, prefix+"/") {
			requests.ServeHTTP(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// handler answers a request or returns why it could not.
type handler func(http.ResponseWriter, *http.Request, media.Caller) error

// statusOf is the HTTP status of each refusal.
var statusOf = map[media.Code]int{
	media.Invalid:         http.StatusBadRequest,
	media.TooLarge:        http.StatusBadRequest,
	media.Unauthenticated: http.StatusUnauthorized,
	media.Forbidden:       http.StatusForbidden,
	media.PhoneOnly:       http.StatusForbidden,
	media.NotFound:        http.StatusNotFound,
	media.Conflict:        http.StatusConflict,
	media.PartsMissing:    http.StatusConflict,
	media.PhoneOffline:    http.StatusConflict,
	media.SlowDown:        http.StatusConflict,
	media.NotFinished:     http.StatusConflict,
	media.Gone:            http.StatusGone,
}

type errorBody struct {
	Code         string `json:"code"`
	Message      string `json:"message"`
	RetryAfterMS int64  `json:"retry_after_ms"`
	Missing      []int  `json:"missing,omitempty"`
}

// answer reads who is calling, runs the handler within the time limit and turns
// its error into the contract's error.
func (a *api) answer(h handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store") // signed addresses
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		c, err := readCaller(r.Header)
		if err == nil {
			ctx, cancel := context.WithTimeout(r.Context(), timeLimit)
			defer cancel()
			ctx = logging.With(ctx, slog.Any(logging.KeyUserID, c.User), slog.Any(logging.KeyDeviceID, c.Device))
			err = h(w, r.WithContext(ctx), c)
			if err != nil && r.Context().Err() == nil && !isRefusal(err) {
				a.Log.ErrorContext(ctx, "HTTP request", "route", r.Pattern, "err", err)
			}
		}
		if err != nil {
			writeError(w, err)
		}
	})
}

func isRefusal(err error) bool {
	var refusal *media.Refusal
	return errors.As(err, &refusal)
}

func writeError(w http.ResponseWriter, err error) {
	var refusal *media.Refusal
	if errors.As(err, &refusal) {
		writeJSON(w, statusOf[refusal.Code], map[string]errorBody{"error": {
			Code: string(refusal.Code), Message: refusal.Message, Missing: refusal.Missing,
		}})
		return
	}
	w.Header().Set("Retry-After", "1")
	writeJSON(w, http.StatusServiceUnavailable, map[string]errorBody{"error": {
		Code: "unavailable", Message: "Try again.", RetryAfterMS: 1000,
	}})
}

// readCaller accepts each header exactly once: two values would mean that one
// of them did not come from the gateway.
func readCaller(h http.Header) (media.Caller, error) {
	refused := media.Refuse(media.Unauthenticated, "Log in again.")
	users, devices, kinds := h.Values("X-User-Id"), h.Values("X-Device-Id"), h.Values("X-Device-Kind")
	if len(users) != 1 || len(devices) != 1 || len(kinds) != 1 {
		return media.Caller{}, refused
	}
	u, userErr := media.ParseID[media.UserID](users[0])
	d, deviceErr := media.ParseID[media.DeviceID](devices[0])
	kind := media.DeviceKind(kinds[0])
	if userErr != nil || deviceErr != nil || kind != media.Phone && kind != media.Web {
		return media.Caller{}, refused
	}
	return media.Caller{User: u, Device: d, Kind: kind}, nil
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
		return media.Refuse(media.Invalid, "The body is too large.")
	}
	return media.Refuse(media.Invalid, "The body is not valid JSON.") // err can quote the body
}

func parse[T media.AnyID](text, field string) (T, error) {
	id, err := media.ParseID[T](text)
	if err != nil {
		return id, media.Refuse(media.Invalid, field+" must be a UUID.")
	}
	return id, nil
}

func partNumber(r *http.Request) (int, error) {
	n, err := strconv.ParseInt(r.PathValue("n"), 10, 32)
	if err != nil || n < 1 {
		return 0, media.Refuse(media.Invalid, "The part must be a positive number.")
	}
	return int(n), nil
}
