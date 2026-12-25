// Package devpush stands in for Google and Apple during development.
package devpush

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
)

const keep = 100

// Outbox sends nothing. It keeps the last 100 pushes in memory and shows them on
// the admin port. Never use it in production.
type Outbox struct {
	now func() time.Time

	mu     sync.Mutex
	pushes []sent
}

// sent is one push as the page shows it.
type sent struct {
	SentAtMS    int64                 `json:"sent_at_ms"`
	Platform    notification.Platform `json:"platform"`
	Kind        notification.PushKind `json:"kind"`
	ID          string                `json:"id"`
	Token       string                `json:"token"`
	Tag         string                `json:"tag,omitempty"`
	Thread      string                `json:"thread,omitempty"`
	Title       string                `json:"title,omitempty"`
	Body        string                `json:"body,omitempty"`
	Data        map[string]string     `json:"data"`
	ExpiresAtMS int64                 `json:"expires_at_ms,omitempty"`
}

// NewOutbox makes an empty outbox.
func NewOutbox(now func() time.Time) *Outbox { return &Outbox{now: now} }

// For returns the sender for one kind of phone.
func (o *Outbox) For(platform notification.Platform) *Sender { return &Sender{o, platform} }

// Sender puts pushes into the outbox.
type Sender struct {
	outbox   *Outbox
	platform notification.Platform
}

// Send keeps a push.
func (s *Sender) Send(_ context.Context, p notification.Push) error {
	push := sent{
		SentAtMS: s.outbox.now().UnixMilli(), Platform: s.platform, Kind: p.Kind, ID: p.ID.String(), Token: p.Token.Reveal(),
		Tag: p.Tag, Thread: p.Thread, Title: p.Title.Reveal(), Body: p.Body.Reveal(), Data: p.Data,
	}
	if !p.Expires.IsZero() {
		push.ExpiresAtMS = p.Expires.UnixMilli()
	}
	s.outbox.mu.Lock()
	defer s.outbox.mu.Unlock()
	if len(s.outbox.pushes) == keep {
		s.outbox.pushes = slices.Delete(s.outbox.pushes, 0, 1)
	}
	s.outbox.pushes = append(s.outbox.pushes, push)
	return nil
}

// ServeHTTP answers with {"pushes": [...]}, the oldest first.
func (o *Outbox) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	o.mu.Lock()
	list := append([]sent{}, o.pushes...)
	o.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"pushes": list}) // the caller left: nothing to do
}
