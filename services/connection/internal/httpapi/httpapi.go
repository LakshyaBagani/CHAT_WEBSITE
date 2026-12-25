// Package httpapi accepts the WebSockets that the gateway passes on.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/frame"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/token"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const cookieName = "chat_at"

// Server runs the connections: a *connection.Server.
type Server interface {
	Admit() (leave func(), ok bool)
	Serve(ctx context.Context, sock connection.Socket, who connection.Identity)
}

// New returns the router. origins are the addresses of the website, such as
// https://chat.example.com.
func New(s Server, origins []string, log *slog.Logger) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /v1/ws", &handler{server: s, origins: origins, log: log})
	return mux
}

type handler struct {
	server  Server
	origins []string
	log     *slog.Logger
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	who, err := identify(r)
	if err != nil {
		refuse(w, http.StatusUnauthorized, "unauthenticated", "Log in first.")
		return
	}
	// A browser sends the cookie from any page, so the page is checked. Phones
	// have no cookie, and some send an Origin that means nothing.
	if who.Kind == connection.Web && !slices.Contains(h.origins, r.Header.Get("Origin")) {
		refuse(w, http.StatusForbidden, "forbidden", "Not allowed.")
		return
	}
	leave, ok := h.server.Admit()
	if !ok {
		refuse(w, http.StatusServiceUnavailable, "unavailable", "Try again.")
		return
	}
	defer leave()

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true}) // checked above
	if err != nil {
		h.log.DebugContext(r.Context(), "not a WebSocket request") // it has been answered
		return
	}
	conn.SetReadLimit(frame.MaxIn)
	h.server.Serve(r.Context(), socket{conn}, who)
}

// identify reads who the gateway says this is, and when the token ends.
func identify(r *http.Request) (connection.Identity, error) {
	user, err := uuid.Parse(r.Header.Get("x-user-id"))
	if err != nil {
		return connection.Identity{}, errors.New("no user id")
	}
	device, err := uuid.Parse(r.Header.Get("x-device-id"))
	if err != nil {
		return connection.Identity{}, errors.New("no device id")
	}
	kind, err := connection.ParseDeviceKind(r.Header.Get("x-device-kind"))
	if err != nil {
		return connection.Identity{}, err
	}
	var tokens []logging.Token
	if t, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		tokens = append(tokens, logging.NewSecret(t))
	}
	for _, c := range r.CookiesNamed(cookieName) {
		tokens = append(tokens, logging.NewSecret(c.Value))
	}
	for _, t := range tokens {
		who, err := token.Read(t)
		if err == nil && who.User == connection.UserID(user) && who.Device == connection.DeviceID(device) && who.Kind == kind {
			return who, nil
		}
	}
	return connection.Identity{}, errors.New("no token that fits the headers")
}

func refuse(w http.ResponseWriter, status int, code, message string) {
	type body struct {
		Code         string `json:"code"`
		Message      string `json:"message"`
		RetryAfterMs int64  `json:"retry_after_ms"`
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]body{"error": {code, message, 0}}) // the caller left: nothing to do
}

// socket is a connection.Socket on a real WebSocket.
type socket struct{ conn *websocket.Conn }

func (s socket) Read(ctx context.Context) ([]byte, error) {
	kind, r, err := s.conn.Reader(ctx)
	if err != nil {
		return nil, readError(err)
	}
	if kind != websocket.MessageText {
		return nil, &connection.CloseError{Code: int(websocket.StatusPolicyViolation), Reason: "text frames only"}
	}
	p, err := io.ReadAll(r)
	if err != nil {
		return nil, readError(err)
	}
	return p, nil
}

func readError(err error) error {
	switch {
	case errors.Is(err, websocket.ErrMessageTooBig):
		return &connection.CloseError{Code: connection.CodeTooLarge, Reason: "frame too large"}
	case websocket.CloseStatus(err) != -1:
		return connection.ErrPeerClosed // without the reason, which the app chose
	}
	return fmt.Errorf("read: %w", err)
}

func (s socket) Write(ctx context.Context, p []byte, within time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	err := s.conn.Write(ctx, websocket.MessageText, p)
	if err != nil && ctx.Err() != nil {
		return connection.ErrWriteTimeout
	}
	if err != nil {
		return fmt.Errorf("write: %w", err)
	}
	return nil
}

func (s socket) Ping(ctx context.Context, within time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	err := s.conn.Ping(ctx)
	if err != nil && ctx.Err() != nil {
		return connection.ErrPongTimeout
	}
	if err != nil {
		return fmt.Errorf("ping: %w", err)
	}
	return nil
}

// Close takes at most 10 seconds: 5 to write and 5 for the answer.
func (s socket) Close(code int, reason string) {
	_ = s.conn.Close(websocket.StatusCode(code), reason) // the app may be gone: nothing to do
}
