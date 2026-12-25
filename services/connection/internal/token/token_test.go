package token_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/token"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

var start = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

type user struct { // the User service
	mu       sync.Mutex
	keys     map[string]*ecdsa.PrivateKey
	down     bool
	requests atomic.Int32
}

func (u *user) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	u.requests.Add(1)
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.down {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	set := []map[string]string{{"kty": "RSA", "kid": "other"}}
	for kid, key := range u.keys {
		point, _ := key.PublicKey.Bytes()
		set = append(set, map[string]string{
			"kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig", "kid": kid,
			"x": base64.RawURLEncoding.EncodeToString(point[1:33]), "y": base64.RawURLEncoding.EncodeToString(point[33:]),
		})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"keys": set})
}

func (u *user) addKey(t *testing.T, kid string) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.keys[kid] = key
	return key
}

func (u *user) setDown(down bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.down = down
}

func claims() jwt.MapClaims {
	return jwt.MapClaims{
		"iss": "chat-user", "aud": "chat-api", "sub": uuid.NewString(), "did": uuid.NewString(), "dk": "web",
		"exp": start.Add(10 * time.Minute).Unix(),
	}
}

func sign(t *testing.T, method jwt.SigningMethod, kid string, key any, c jwt.MapClaims) logging.Token {
	t.Helper()
	tok := jwt.NewWithClaims(method, c)
	tok.Header["kid"] = kid
	text, err := tok.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return logging.NewSecret(text)
}

func setup(t *testing.T) (*user, *token.Verifier, *testkit.Clock) {
	t.Helper()
	u := &user{keys: map[string]*ecdsa.PrivateKey{}}
	server := httptest.NewServer(u)
	t.Cleanup(server.Close)
	clock := testkit.NewClock(start)
	return u, token.NewVerifier(server.URL, server.Client(), clock.Now), clock
}

func TestVerify(t *testing.T) {
	t.Parallel()
	u, v, _ := setup(t)
	key := u.addKey(t, "k1")
	good := claims()
	who, err := v.Verify(t.Context(), sign(t, jwt.SigningMethodES256, "k1", key, good))
	if err != nil {
		t.Fatal(err)
	}
	if who.User.String() != good["sub"] || who.Device.String() != good["did"] || who.Kind != connection.Web ||
		!who.Expires.Equal(start.Add(10*time.Minute)) {
		t.Errorf("identity %+v", who)
	}

	stranger, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	with := func(name string, value any) jwt.MapClaims {
		c := claims()
		c[name] = value
		if value == nil {
			delete(c, name)
		}
		return c
	}
	for name, bad := range map[string]logging.Token{
		"signed by someone else": sign(t, jwt.SigningMethodES256, "k1", stranger, claims()),
		"without a signature":    sign(t, jwt.SigningMethodNone, "k1", jwt.UnsafeAllowNoneSignatureType, claims()),
		"symmetric key":          sign(t, jwt.SigningMethodHS256, "k1", []byte("k"), claims()),
		"unknown key":            sign(t, jwt.SigningMethodES256, "k9", key, claims()),
		"expired":                sign(t, jwt.SigningMethodES256, "k1", key, with("exp", start.Add(-time.Minute).Unix())),
		"no end":                 sign(t, jwt.SigningMethodES256, "k1", key, with("exp", nil)),
		"other issuer":           sign(t, jwt.SigningMethodES256, "k1", key, with("iss", "x")),
		"other audience":         sign(t, jwt.SigningMethodES256, "k1", key, with("aud", "x")),
		"no device":              sign(t, jwt.SigningMethodES256, "k1", key, with("did", nil)),
		"rubbish":                logging.NewSecret("rubbish"),
	} {
		if _, err := v.Verify(t.Context(), bad); !errors.Is(err, connection.ErrBadToken) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if n := u.requests.Load(); n != 1 {
		t.Errorf("%d requests for keys, want 1", n)
	}
}

func TestKeysChange(t *testing.T) {
	t.Parallel()
	u, v, clock := setup(t)
	u.setDown(true)
	old := u.addKey(t, "k1")
	first := sign(t, jwt.SigningMethodES256, "k1", old, claims())
	if _, err := v.Verify(t.Context(), first); err == nil || errors.Is(err, connection.ErrBadToken) {
		t.Errorf("while User is down: %v, want an error that can be tried again", err)
	}
	u.setDown(false)
	clock.Advance(3 * time.Second)
	if _, err := v.Verify(t.Context(), first); err != nil {
		t.Fatal(err)
	}

	fresh := sign(t, jwt.SigningMethodES256, "k2", u.addKey(t, "k2"), claims())
	clock.Advance(3 * time.Second)
	if _, err := v.Verify(t.Context(), fresh); err != nil {
		t.Errorf("new key: %v", err)
	}
	u.setDown(true)
	clock.Advance(6 * time.Minute)
	if _, err := v.Verify(t.Context(), fresh); err != nil {
		t.Errorf("known key while User is down: %v", err)
	}
}

func TestManyTokensLoadTheKeysOnce(t *testing.T) {
	t.Parallel()
	u, v, _ := setup(t)
	tok := sign(t, jwt.SigningMethodES256, "k1", u.addKey(t, "k1"), claims())
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if _, err := v.Verify(t.Context(), tok); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := u.requests.Load(); n != 1 {
		t.Errorf("%d requests", n)
	}
}
