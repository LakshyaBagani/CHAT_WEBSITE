package fcm

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// google plays the login server and FCM.
type google struct {
	*httptest.Server
	key    *rsa.PrivateKey
	logins atomic.Int32
	bodies chan []byte

	mu     sync.Mutex
	answer http.HandlerFunc // nil: takes the push
	login  http.HandlerFunc // nil: gives a token
}

const okLogin = `{"access_token":"login-91c3","expires_in":3599,"token_type":"Bearer"}`

func newGoogle(t *testing.T) *google {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	g := &google{key: key, bodies: make(chan []byte, 10)}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		g.logins.Add(1)
		claims := jwt.MapClaims{}
		token, err := jwt.ParseWithClaims(r.FormValue("assertion"), claims, func(*jwt.Token) (any, error) { return &key.PublicKey, nil },
			jwt.WithValidMethods([]string{"RS256"}), jwt.WithoutClaimsValidation())
		if err != nil || token.Header["kid"] != "key-1" || r.FormValue("grant_type") != grantType ||
			claims["iss"] != "push@test" || claims["aud"] != g.URL+"/token" || claims["scope"] != scope {
			t.Errorf("login %v %v: %v", token, claims, err)
		}
		g.mu.Lock()
		login := g.login
		g.mu.Unlock()
		if login != nil {
			login(w, r)
			return
		}
		_, _ = io.WriteString(w, okLogin)
	})
	mux.HandleFunc("POST /v1/projects/chat-test/messages:send", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer login-91c3" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("headers %v", r.Header)
		}
		body, _ := io.ReadAll(r.Body)
		select {
		case g.bodies <- body:
		default:
		}
		g.mu.Lock()
		answer := g.answer
		g.mu.Unlock()
		if answer != nil {
			answer(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"name":"projects/chat-test/messages/1"}`)
	})
	g.Server = httptest.NewServer(mux)
	t.Cleanup(g.Close)
	return g
}

func (g *google) sender(t *testing.T, now func() time.Time) *Sender {
	der, err := x509.MarshalPKCS8PrivateKey(g.key)
	if err != nil {
		t.Fatal(err)
	}
	credentials, _ := json.Marshal(map[string]string{
		"type": "service_account", "project_id": "chat-test", "private_key_id": "key-1", "client_email": "push@test", "token_uri": g.URL + "/token",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
	})
	s, err := New(g.URL+"/", credentials, g.Client(), now)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

var start = time.Unix(1_700_000_000, 0)

func push(kind notification.PushKind) notification.Push {
	p := notification.Push{Token: logging.NewSecret("phone-token"), Kind: kind}
	switch kind {
	case notification.Alert:
		p.Title, p.Body, p.Tag, p.Thread = logging.NewSecret("Asha"), logging.NewSecret("hi <3"), "m1", "direct:1"
		p.Data, p.Expires = map[string]string{"type": "message"}, start.Add(90*time.Second)
	case notification.Silent:
		p.Data = map[string]string{"type": "retract"}
	case notification.Ring:
		p.Data, p.Expires = map[string]string{"type": "ring"}, start.Add(45*time.Second)
	}
	return p
}

func TestBodies(t *testing.T) {
	g := newGoogle(t)
	s := g.sender(t, func() time.Time { return start })
	for _, kind := range []notification.PushKind{notification.Alert, notification.Silent, notification.Ring} {
		if err := s.Send(t.Context(), push(kind)); err != nil {
			t.Fatal(err)
		}
		golden, err := os.ReadFile("testdata/" + string(kind) + ".json")
		if err != nil {
			t.Fatal(err)
		}
		body := <-g.bodies
		var got, want any
		if json.Unmarshal(body, &got) != nil || json.Unmarshal(golden, &want) != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %s", kind, body)
		}
	}
	if n := g.logins.Load(); n != 1 {
		t.Errorf("%d logins for 3 pushes", n)
	}
}

func TestAnswers(t *testing.T) {
	const details = `{"error":{"code":0,"message":"about phone-token","status":"X","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"%"}]}}`
	for name, tt := range map[string]struct {
		status     int
		body       string
		retryAfter string
		bad, later bool
		after      time.Duration
	}{
		"gone":              {status: 404, body: strings.Replace(details, "%", "UNREGISTERED", 1), bad: true},
		"token is no token": {status: 400, body: `{"error":{"status":"INVALID_ARGUMENT","details":[{"@type":"type.googleapis.com/google.rpc.BadRequest","fieldViolations":[{"field":"message.token","description":"Invalid registration token"}]}]}}`, bad: true},
		"bad body":          {status: 400, body: strings.Replace(details, "%", "INVALID_ARGUMENT", 1)},
		"other project":     {status: 403, body: strings.Replace(details, "%", "SENDER_ID_MISMATCH", 1)},
		"no such project":   {status: 404, body: `{"error":{"status":"NOT_FOUND"}}`, later: true},
		"too many":          {status: 429, body: strings.Replace(details, "%", "QUOTA_EXCEEDED", 1), retryAfter: "30", later: true, after: 30 * time.Second},
		"until a date":      {status: 503, body: "", retryAfter: start.Add(time.Minute).UTC().Format(http.TimeFormat), later: true, after: time.Minute},
		"broken":            {status: 500, body: "<html>phone-token</html>", later: true},
		"login refused":     {status: 401, body: `{"error":{"status":"UNAUTHENTICATED"}}`, later: true},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGoogle(t)
			s := g.sender(t, func() time.Time { return start })
			g.answer = func(w http.ResponseWriter, _ *http.Request) {
				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body)
			}
			err := s.Send(t.Context(), push(notification.Alert))
			var later *notification.TryLater
			if err == nil || errors.Is(err, notification.ErrBadToken) != tt.bad || errors.As(err, &later) != tt.later {
				t.Fatalf("got %v", err)
			}
			if tt.later && later.After != tt.after {
				t.Errorf("after %v", later.After)
			}
			if strings.Contains(err.Error(), "phone-token") {
				t.Errorf("the error shows the token: %v", err)
			}
			_ = s.Send(t.Context(), push(notification.Alert))
			if n := g.logins.Load(); (n == 2) != (tt.status == 401) {
				t.Errorf("%d logins", n)
			}
		})
	}
}

func TestNoAnswer(t *testing.T) {
	g := newGoogle(t)
	s := g.sender(t, time.Now)
	left := make(chan struct{})
	g.answer = func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done(); close(left) }
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	var later *notification.TryLater
	if err := s.Send(ctx, push(notification.Alert)); !errors.As(err, &later) || later.Reason != "timeout" {
		t.Errorf("got %v", err)
	}
	<-left
	g.Close()
	if err := s.Send(t.Context(), push(notification.Alert)); !errors.As(err, &later) {
		t.Errorf("got %v", err)
	}
}

func TestLogin(t *testing.T) {
	g := newGoogle(t)
	clock := testkit.NewClock(start)
	s := g.sender(t, clock.Now)
	send := func() error { return s.Send(t.Context(), push(notification.Silent)) }

	g.login = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }
	var later *notification.TryLater
	if err := send(); !errors.As(err, &later) {
		t.Fatalf("got %v", err)
	}
	g.login = nil
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if err := send(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := g.logins.Load(); n != 2 {
		t.Errorf("%d logins, want the failed one and one more", n)
	}
	clock.Advance(54 * time.Minute)
	_ = send()
	if n := g.logins.Load(); n != 2 {
		t.Errorf("logged in again too early")
	}
	clock.Advance(time.Minute)
	_ = send()
	if n := g.logins.Load(); n != 3 {
		t.Errorf("did not renew the login before its end")
	}
}

func TestBadCredentials(t *testing.T) {
	for _, text := range []string{"", "{}", `{"type":"service_account","project_id":"p","client_email":"e","token_uri":"u","private_key":"secret-key"}`} {
		if _, err := New("http://x", []byte(text), http.DefaultClient, time.Now); err == nil || strings.Contains(err.Error(), "secret-key") {
			t.Errorf("%q: %v", text, err)
		}
	}
}
