package apns

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/provider"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

type received struct {
	path   string
	header http.Header
	body   []byte
	login  string
	issued float64
}

// newApple plays APNs: HTTP/2 only, with a check of the login. answer can be
// nil: then it takes the push.
func newApple(t *testing.T, now func() time.Time, answer http.HandlerFunc) (*Sender, chan received) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan received, 10)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.Method != http.MethodPost {
			t.Errorf("%s with %s", r.Method, r.Proto)
		}
		login, ok := strings.CutPrefix(r.Header.Get("Authorization"), "bearer ")
		claims := jwt.MapClaims{}
		token, err := jwt.ParseWithClaims(login, claims, func(*jwt.Token) (any, error) { return &key.PublicKey, nil },
			jwt.WithValidMethods([]string{"ES256"}), jwt.WithoutClaimsValidation())
		if !ok || err != nil || token.Header["kid"] != "key-1" || claims["iss"] != "team-1" || len(claims) != 2 {
			t.Errorf("login %v %v: %v", token, claims, err)
		}
		body, _ := io.ReadAll(r.Body)
		issued, _ := claims["iat"].(float64)
		got <- received{r.URL.Path, r.Header, body, login, issued}
		if answer != nil {
			answer(w, r)
		}
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)

	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	// The client of the program, which only has to trust the test's certificate.
	client := provider.NewClient()
	client.Transport.(*http.Transport).TLSClientConfig = server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	client.Transport.(*http.Transport).TLSClientConfig.NextProtos = nil
	t.Cleanup(client.CloseIdleConnections)
	s, err := New(Options{BaseURL: server.URL, Key: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}),
		KeyID: "key-1", TeamID: "team-1", Topic: "app.chat"}, client, now)
	if err != nil {
		t.Fatal(err)
	}
	return s, got
}

var start = time.Unix(1_700_000_000, 0)

func push(kind notification.PushKind) notification.Push {
	p := notification.Push{ID: uuid.MustParse("5b1e0c7d-0000-4000-8000-000000000001"), Token: logging.NewSecret("aabb01"), Kind: kind}
	switch kind {
	case notification.Alert:
		p.Title, p.Body, p.Tag, p.Thread = logging.NewSecret("Asha"), logging.NewSecret("hi <3"), "m1", "direct:1"
		p.Data = map[string]string{"type": "message"}
	case notification.Silent:
		p.Data = map[string]string{"type": "retract"}
	case notification.Ring:
		p.Data, p.Expires = map[string]string{"type": "ring"}, start.Add(45*time.Second)
	}
	return p
}

func TestRequests(t *testing.T) {
	s, got := newApple(t, func() time.Time { return start }, nil)
	for kind, headers := range map[notification.PushKind]map[string]string{
		notification.Alert:  {"apns-push-type": "alert", "apns-topic": "app.chat", "apns-priority": "10", "apns-collapse-id": "m1"},
		notification.Silent: {"apns-push-type": "background", "apns-topic": "app.chat", "apns-priority": "5"},
		notification.Ring:   {"apns-push-type": "voip", "apns-topic": "app.chat.voip", "apns-priority": "10", "apns-expiration": "1700000045"},
	} {
		if err := s.Send(t.Context(), push(kind)); err != nil {
			t.Fatal(err)
		}
		r := <-got
		if r.path != "/3/device/aabb01" {
			t.Errorf("%s: path %s", kind, r.path)
		}
		headers["apns-id"] = "5b1e0c7d-0000-4000-8000-000000000001"
		sent := map[string]string{}
		for name, values := range r.header {
			if name = strings.ToLower(name); strings.HasPrefix(name, "apns-") {
				sent[name] = strings.Join(values, ",")
			}
		}
		if !maps.Equal(sent, headers) {
			t.Errorf("%s: headers %v", kind, sent)
		}
		golden, err := os.ReadFile("testdata/" + string(kind) + ".json")
		if err != nil {
			t.Fatal(err)
		}
		var body, want any
		if json.Unmarshal(r.body, &body) != nil || json.Unmarshal(golden, &want) != nil || !reflect.DeepEqual(body, want) {
			t.Errorf("%s: got %s", kind, r.body)
		}
	}
}

func TestAnswers(t *testing.T) {
	for name, tt := range map[string]struct {
		status     int
		reason     string
		retryAfter string
		bad, later bool
		onePhone   bool
		after      time.Duration
	}{
		"gone":            {status: 410, reason: "Unregistered", bad: true},
		"no token":        {status: 400, reason: "BadDeviceToken", bad: true},
		"other app":       {status: 400, reason: "DeviceTokenNotForTopic"},
		"too large":       {status: 413, reason: "PayloadTooLarge"},
		"phone gets many": {status: 429, reason: "TooManyRequests", retryAfter: "9", later: true, onePhone: true, after: 9 * time.Second},
		"old login":       {status: 403, reason: "ExpiredProviderToken", later: true},
		"wrong login":     {status: 403, reason: "InvalidProviderToken", later: true},
		"broken":          {status: 500, reason: "InternalServerError", later: true},
		"stopping":        {status: 503, reason: "aabb01 is odd", later: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := newApple(t, func() time.Time { return start }, func(w http.ResponseWriter, _ *http.Request) {
				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}
				w.WriteHeader(tt.status)
				_ = json.NewEncoder(w).Encode(map[string]any{"reason": tt.reason})
			})
			err := s.Send(t.Context(), push(notification.Alert))
			var later *notification.TryLater
			if err == nil || errors.Is(err, notification.ErrBadToken) != tt.bad || errors.As(err, &later) != tt.later {
				t.Fatalf("got %v", err)
			}
			if tt.later && (later.After != tt.after || later.OnePhone != tt.onePhone) {
				t.Errorf("got %+v", later)
			}
			if strings.Contains(err.Error(), "aabb01") {
				t.Errorf("the error shows the token: %v", err)
			}
		})
	}
}

func TestNoAnswer(t *testing.T) {
	s, _ := newApple(t, time.Now, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	err := s.Send(ctx, push(notification.Alert))
	var later *notification.TryLater
	if !errors.As(err, &later) || later.Reason != "timeout" || strings.Contains(err.Error(), "aabb01") {
		t.Errorf("got %v", err)
	}
}

func TestLogin(t *testing.T) {
	clock := testkit.NewClock(start)
	refuse := false
	s, got := newApple(t, clock.Now, func(w http.ResponseWriter, _ *http.Request) {
		if refuse {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"reason":"ExpiredProviderToken"}`)
		}
	})
	send := func() received { _ = s.Send(t.Context(), push(notification.Silent)); return <-got }
	first := send()
	clock.Advance(39 * time.Minute)
	if again := send(); again.login != first.login {
		t.Error("a new login too early")
	}
	clock.Advance(time.Minute)
	refuse = true
	if renewed := send(); renewed.issued != first.issued+2400 {
		t.Errorf("issued %v", renewed.issued)
	}
	clock.Advance(time.Second)
	if after := send(); after.issued != first.issued+2401 {
		t.Error("the refused login was used again")
	}
}

func TestBadKey(t *testing.T) {
	if _, err := New(Options{Key: []byte("secret-key")}, http.DefaultClient, time.Now); err == nil || strings.Contains(err.Error(), "secret-key") {
		t.Errorf("got %v", err)
	}
}
