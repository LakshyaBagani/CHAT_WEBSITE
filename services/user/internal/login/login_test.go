package login

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

var start = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func TestWaitAfter(t *testing.T) {
	for round, want := range map[int]time.Duration{
		1: 5 * time.Minute, 2: time.Hour, 3: 12 * time.Hour, 4: 24 * time.Hour, 5: 24 * time.Hour, 100: 24 * time.Hour,
	} {
		if got := waitAfter(round); got != want {
			t.Errorf("waitAfter(%d) = %v, want %v", round, got, want)
		}
	}
}

func TestParseCode(t *testing.T) {
	for text, ok := range map[string]bool{
		"000000": true, "123456": true, "12345": false, "1234567": false, "12345a": false, "": false, "１２": false, "-12345": false,
	} {
		if _, err := ParseCode(text); (err == nil) != ok {
			t.Errorf("ParseCode(%q) error = %v, want ok = %v", text, err, ok)
		}
	}
}

func TestNewCodeKeepsLeadingZeros(t *testing.T) {
	seen := map[string]bool{}
	for range 2000 {
		code, err := newCode()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseCode(code.Reveal()); err != nil {
			t.Fatalf("newCode() made %q", code.Reveal())
		}
		seen[code.Reveal()[:1]] = true
	}
	if len(seen) != 10 {
		t.Errorf("first digits seen: %d of 10", len(seen))
	}
}

func TestJudge(t *testing.T) {
	s := NewSessions(nil, logging.NewSecret("server key"))
	d := user.DeviceID{UUID: uuid.New()}
	expires := start.Add(WebLife)
	phone := postgres.Session{Device: d, Salt: []byte("salt"), Generation: 5, RotatedAt: start}
	website := phone
	website.ExpiresAt = &expires
	token := func(generation int64) string { return s.refreshToken(d, generation, phone.Salt) }

	tests := map[string]struct {
		session postgres.Session
		token   string
		after   time.Duration
		want    verdict
	}{
		"current":                       {phone, token(5), 0, rotate},
		"current after a year":          {phone, token(5), 365 * 24 * time.Hour, rotate},
		"previous at once":              {phone, token(4), 0, repeat},
		"previous just in time":         {phone, token(4), time.Minute - time.Microsecond, repeat},
		"previous too late":             {phone, token(4), time.Minute, copied},
		"two before":                    {phone, token(3), 0, copied},
		"from the future":               {phone, token(6), 0, invalid},
		"website before its end":        {website, token(5), WebLife - time.Microsecond, rotate},
		"website at its end":            {website, token(5), WebLife, invalid},
		"old token of an ended website": {website, token(3), WebLife, invalid},
		"changed generation":            {phone, strings.Replace(token(3), ".3.", ".5.", 1), 0, invalid},
		"another salt":                  {phone, s.refreshToken(d, 5, []byte("other")), 0, invalid},
		"another key":                   {phone, NewSessions(nil, logging.NewSecret("other")).refreshToken(d, 5, phone.Salt), 0, invalid},
		"another device":                {phone, s.refreshToken(user.DeviceID{UUID: uuid.New()}, 5, phone.Salt), 0, invalid},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			secret := logging.NewSecret(tt.token)
			_, generation, err := parseRefresh(secret)
			if err != nil {
				t.Fatal(err)
			}
			if got := s.judge(secret, generation, tt.session, start.Add(tt.after)); got != tt.want {
				t.Errorf("judge() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestPreviousPhone(t *testing.T) {
	device := func(kind user.DeviceKind, state user.DeviceState, incoming bool) user.Device {
		return user.Device{ID: user.DeviceID{UUID: uuid.New()}, Kind: kind, State: state, Incoming: incoming}
	}
	main := device(user.Phone, user.DeviceActive, false)
	incoming := device(user.Phone, user.DeviceActive, true)
	firstOut, lastOut := device(user.Phone, user.DeviceLoggedOut, false), device(user.Phone, user.DeviceLoggedOut, false)
	pending := device(user.Phone, user.DevicePending, false)
	web := device(user.Web, user.DeviceActive, false)
	tests := map[string]struct {
		devices []user.Device
		want    *user.DeviceID
	}{
		"none":                  {nil, nil},
		"only a website":        {[]user.Device{web, pending}, nil},
		"the main one":          {[]user.Device{firstOut, incoming, main}, &main.ID},
		"one coming in":         {[]user.Device{firstOut, incoming}, &incoming.ID},
		"last to be logged out": {[]user.Device{firstOut, lastOut, web}, &lastOut.ID},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := previousPhone(tt.devices)
			if (got == nil) != (tt.want == nil) || got != nil && *got != *tt.want {
				t.Errorf("previousPhone() = %v, want %v", got, tt.want)
			}
		})
	}
}

// writeKey makes a key pair like deploy/scripts/generate-keys.sh.
func writeKey(t *testing.T, dir, kid string, curve elliptic.Curve, private bool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, kind string, der []byte, err error) {
		t.Helper()
		if err == nil {
			err = os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	write(kid+".pub.pem", "PUBLIC KEY", der, err)
	if private {
		der, err := x509.MarshalPKCS8PrivateKey(key)
		write(kid+".pem", "PRIVATE KEY", der, err)
	}
}

func TestAccessTokenCanBeCheckedWithJWKS(t *testing.T) {
	dir := t.TempDir()
	writeKey(t, dir, "20260101T000000Z", elliptic.P256(), true)
	writeKey(t, dir, "20260201T000000Z", elliptic.P256(), true)
	writeKey(t, dir, "20260301T000000Z", elliptic.P256(), false) // announced, not used yet
	keys, err := LoadKeys(dir, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.Unmarshal(keys.JWKS(), &set); err != nil {
		t.Fatal(err)
	}
	if len(set.Keys) != 3 {
		t.Fatalf("%d public keys, want 3", len(set.Keys))
	}
	caller := user.Caller{User: user.ID{UUID: uuid.New()}, Device: user.DeviceID{UUID: uuid.New()}, Kind: user.Web}
	token, expires, err := keys.access(caller, start)
	if err != nil {
		t.Fatal(err)
	}
	if want := start.Add(10 * time.Minute); !expires.Equal(want) {
		t.Errorf("expires %v, want %v", expires, want)
	}
	number := func(text string) *big.Int {
		b, err := base64.RawURLEncoding.DecodeString(text)
		if err != nil || len(b) != 32 {
			t.Fatalf("coordinate %q: %d bytes, %v", text, len(b), err)
		}
		return new(big.Int).SetBytes(b)
	}
	var got jwt.MapClaims
	parsed, err := jwt.ParseWithClaims(token.Reveal(), &got, func(tok *jwt.Token) (any, error) {
		for _, k := range set.Keys {
			if k.KeyID == tok.Header["kid"] {
				return &ecdsa.PublicKey{Curve: elliptic.P256(), X: number(k.X), Y: number(k.Y)}, nil
			}
		}
		return nil, jwt.ErrTokenUnverifiable
	}, jwt.WithValidMethods([]string{"ES256"}), jwt.WithIssuer("chat-user"), jwt.WithAudience("chat-api"),
		jwt.WithTimeFunc(func() time.Time { return start }))
	if err != nil {
		t.Fatal(err)
	}
	if kid := parsed.Header["kid"]; kid != "20260201T000000Z" {
		t.Errorf("signed with %v, want the newest private key", kid)
	}
	for claim, want := range map[string]any{"sub": caller.User.String(), "did": caller.Device.String(), "dk": "web"} {
		if got[claim] != want {
			t.Errorf("claim %s = %v, want %v", claim, got[claim], want)
		}
	}
	if got["jti"] == nil {
		t.Error("no jti")
	}
}

func TestLoadKeysRefusesBadDirectories(t *testing.T) {
	tests := map[string]func(t *testing.T, dir string){
		"empty":         func(*testing.T, string) {},
		"only public":   func(t *testing.T, dir string) { writeKey(t, dir, "a", elliptic.P256(), false) },
		"another curve": func(t *testing.T, dir string) { writeKey(t, dir, "a", elliptic.P384(), true) },
		"no public half": func(t *testing.T, dir string) {
			writeKey(t, dir, "a", elliptic.P256(), true)
			if err := os.Remove(filepath.Join(dir, "a.pub.pem")); err != nil {
				t.Fatal(err)
			}
		},
		"not PEM": func(t *testing.T, dir string) {
			if err := os.WriteFile(filepath.Join(dir, "a.pem"), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, fill := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			fill(t, dir)
			if _, err := LoadKeys(dir, time.Minute); err == nil {
				t.Error("LoadKeys() accepted it")
			}
		})
	}
}
