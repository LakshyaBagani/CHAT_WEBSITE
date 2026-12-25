package sms

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

const keepCodes = 5 * time.Minute

// DevOutbox sends nothing. It keeps the last code of each number in Redis and
// serves GET /dev/otp?phone= on the admin port. Never use it in production.
type DevOutbox struct {
	store *redisstore.Store
	log   *slog.Logger
}

// NewDevOutbox makes the outbox.
func NewDevOutbox(store *redisstore.Store, log *slog.Logger) *DevOutbox {
	return &DevOutbox{store: store, log: log}
}

var codeInText = regexp.MustCompile(`\b[0-9]{6}\b`)

// Send keeps the code that is in the text.
func (o *DevOutbox) Send(ctx context.Context, to user.Number, text string) error {
	code := codeInText.FindString(text)
	if code == "" {
		return errors.New("dev outbox: the text has no code")
	}
	return o.store.SaveOTP(ctx, to, code, keepCodes)
}

// ServeHTTP answers with {"code": "123456"}.
func (o *DevOutbox) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// A plus sign that was not escaped arrives as a space.
	number, err := user.ParseNumber(strings.Replace(r.URL.Query().Get("phone"), " ", "+", 1))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	code, err := o.store.OTP(r.Context(), number)
	if errors.Is(err, redisstore.ErrNotFound) {
		http.Error(w, "no code for this number", http.StatusNotFound)
		return
	}
	if err != nil {
		o.log.ErrorContext(r.Context(), "read login code", "err", err)
		http.Error(w, "redis does not answer", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code}) // the caller left: nothing to do
}
