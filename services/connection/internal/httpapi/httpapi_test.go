package httpapi_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/httpapi"
)

const website = "https://chat.example.com"

// server runs serve for each WebSocket.
type server struct {
	full  bool
	serve func(ctx context.Context, sock connection.Socket, who connection.Identity)
}

func (s *server) Admit() (func(), bool) { return func() {}, !s.full }

func (s *server) Serve(ctx context.Context, sock connection.Socket, who connection.Identity) {
	s.serve(ctx, sock, who)
}

func start(t *testing.T, s *server) string {
	t.Helper()
	h := httptest.NewServer(httpapi.New(s, []string{website}, slog.New(slog.DiscardHandler)))
	t.Cleanup(h.Close)
	return h.URL + "/v1/ws"
}

var (
	user, device = uuid.NewString(), uuid.NewString()
	expires      = time.Now().Add(10 * time.Minute).Truncate(time.Second)
)

// tokenFor makes a token as the gateway passes it on. Nobody checks the
// signature behind the gateway.
func tokenFor(user, device, kind string) string {
	part := func(v any) string {
		p, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(p)
	}
	return part(map[string]string{"alg": "ES256"}) + "." +
		part(map[string]any{"sub": user, "did": device, "dk": kind, "exp": expires.Unix()}) + ".c2ln"
}

func headers(kind string, more ...string) http.Header {
	h := http.Header{}
	h.Set("X-User-Id", user)
	h.Set("X-Device-Id", device)
	h.Set("X-Device-Kind", kind)
	for i := 0; i < len(more); i += 2 {
		h.Set(more[i], more[i+1])
	}
	return h
}

func dial(t *testing.T, url string, h http.Header) (*websocket.Conn, int, []byte) {
	t.Helper()
	c, resp, err := websocket.Dial(t.Context(), url, &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		if resp == nil {
			t.Fatal(err)
		}
		var body bytes.Buffer
		_, _ = body.ReadFrom(resp.Body)
		return nil, resp.StatusCode, body.Bytes()
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	return c, resp.StatusCode, nil
}

func TestWhoMayConnect(t *testing.T) {
	t.Parallel()
	bearer := "Bearer " + tokenFor(user, device, "phone")
	cookie := "other=1; chat_at=" + tokenFor(user, device, "web")
	for name, tt := range map[string]struct {
		headers http.Header
		full    bool
		want    int
	}{
		"phone":                       {headers: headers("phone", "Authorization", bearer), want: 101},
		"phone with an origin":        {headers: headers("phone", "Authorization", bearer, "Origin", "http://10.0.2.2"), want: 101},
		"website":                     {headers: headers("web", "Cookie", cookie, "Origin", website), want: 101},
		"website from another page":   {headers: headers("web", "Cookie", cookie, "Origin", "https://evil.example"), want: 403},
		"website without origin":      {headers: headers("web", "Cookie", cookie), want: 403},
		"no headers from the gateway": {headers: http.Header{"Authorization": {bearer}}, want: 401},
		"no token":                    {headers: headers("phone"), want: 401},
		"token of another device":     {headers: headers("phone", "Authorization", "Bearer "+tokenFor(user, uuid.NewString(), "phone")), want: 401},
		"unknown kind":                {headers: headers("fridge", "Authorization", bearer), want: 401},
		"full":                        {headers: headers("phone", "Authorization", bearer), full: true, want: 503},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := make(chan connection.Identity, 1)
			url := start(t, &server{full: tt.full, serve: func(_ context.Context, sock connection.Socket, who connection.Identity) {
				got <- who
				sock.Close(1001, "bye")
			}})
			_, code, body := dial(t, url, tt.headers)
			if code != tt.want {
				t.Fatalf("status %d, want %d", code, tt.want)
			}
			if code != 101 {
				var e struct{ Error struct{ Code string } }
				if err := json.Unmarshal(body, &e); err != nil || e.Error.Code == "" {
					t.Errorf("body %s", body)
				}
				return
			}
			who := <-got
			if who.User.String() != user || who.Device.String() != device || !who.Expires.Equal(expires) {
				t.Errorf("identity %+v", who)
			}
		})
	}
}

// echo passes read errors to the test.
func echo(t *testing.T) (*websocket.Conn, <-chan error) {
	t.Helper()
	ended := make(chan error, 1)
	url := start(t, &server{serve: func(ctx context.Context, sock connection.Socket, _ connection.Identity) {
		for {
			p, err := sock.Read(ctx)
			if err != nil {
				var ce *connection.CloseError
				if errors.As(err, &ce) {
					sock.Close(ce.Code, ce.Reason)
				}
				ended <- err
				return
			}
			if err := sock.Write(ctx, p, time.Second); err != nil {
				t.Error(err)
			}
		}
	}})
	c, _, _ := dial(t, url, headers("phone", "Authorization", "Bearer "+tokenFor(user, device, "phone")))
	c.SetReadLimit(1 << 20)
	return c, ended
}

func TestFrameSizes(t *testing.T) {
	t.Parallel()
	c, ended := echo(t)
	largest := []byte(strings.Repeat("x", 64<<10))
	if err := c.Write(t.Context(), websocket.MessageText, largest); err != nil {
		t.Fatal(err)
	}
	if _, p, err := c.Read(t.Context()); err != nil || len(p) != len(largest) {
		t.Fatalf("%d bytes back, %v", len(p), err)
	}
	if err := c.Write(t.Context(), websocket.MessageText, append(largest, 'x', 'x')); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Read(t.Context()); websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		t.Errorf("client sees %v, want 1009", err)
	}
	var ce *connection.CloseError
	if err := <-ended; !errors.As(err, &ce) || ce.Code != connection.CodeTooLarge {
		t.Errorf("server sees %v", err)
	}
}

func TestBinaryIsRefused(t *testing.T) {
	t.Parallel()
	c, _ := echo(t)
	if err := c.Write(t.Context(), websocket.MessageBinary, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Read(t.Context()); websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
		t.Errorf("client sees %v, want 1008", err)
	}
}

func TestAppCloses(t *testing.T) {
	t.Parallel()
	c, ended := echo(t)
	if err := c.Close(websocket.StatusNormalClosure, "my-private-reason"); err != nil {
		t.Error(err)
	}
	if err := <-ended; !errors.Is(err, connection.ErrPeerClosed) || strings.Contains(err.Error(), "private") {
		t.Errorf("server sees %v", err)
	}
}

func TestSocketTimeouts(t *testing.T) {
	t.Parallel()
	result := make(chan [2]error, 1)
	url := start(t, &server{serve: func(ctx context.Context, sock connection.Socket, _ connection.Identity) {
		reading := make(chan struct{})
		go func() {
			defer close(reading)
			_, _ = sock.Read(ctx)
		}()
		ping := sock.Ping(ctx, 50*time.Millisecond) // the client never reads, so it sends no pong
		var write error
		for write == nil {
			write = sock.Write(ctx, make([]byte, 512<<10), 200*time.Millisecond)
		}
		sock.Close(4429, "")
		<-reading
		result <- [2]error{ping, write}
	}})
	dial(t, url, headers("phone", "Authorization", "Bearer "+tokenFor(user, device, "phone")))
	got := <-result
	if !errors.Is(got[0], connection.ErrPongTimeout) {
		t.Errorf("ping: %v", got[0])
	}
	if !errors.Is(got[1], connection.ErrWriteTimeout) {
		t.Errorf("write: %v", got[1])
	}
}
