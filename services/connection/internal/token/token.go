// Package token reads access tokens. The gateway has checked the token of a new
// connection, so only its content is read. A token that comes later in a frame
// has passed no gateway, so its signature is checked here with User's keys.
package token

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	issuer   = "chat-user"
	audience = "chat-api"
	leeway   = 5 * time.Second // as in the gateway

	keysFor     = 5 * time.Minute
	fetchWithin = 2 * time.Second
	// fetchGap keeps tokens with invented key ids from causing many requests.
	fetchGap    = 2 * time.Second
	maxKeysSize = 64 << 10
)

type claims struct {
	jwt.RegisteredClaims
	Device string `json:"did"`
	Kind   string `json:"dk"`
}

func (c *claims) identity() (connection.Identity, error) {
	user, err1 := uuid.Parse(c.Subject)
	device, err2 := uuid.Parse(c.Device)
	kind, err3 := connection.ParseDeviceKind(c.Kind)
	if err1 != nil || err2 != nil || err3 != nil || c.ExpiresAt == nil {
		return connection.Identity{}, connection.ErrBadToken
	}
	return connection.Identity{
		User: connection.UserID(user), Device: connection.DeviceID(device), Kind: kind, Expires: c.ExpiresAt.Time,
	}, nil
}

// Read returns the content of a token that the gateway has checked.
func Read(token logging.Token) (connection.Identity, error) {
	var c claims
	if _, _, err := jwt.NewParser().ParseUnverified(token.Reveal(), &c); err != nil {
		return connection.Identity{}, connection.ErrBadToken // the library's error can show parts of it
	}
	return c.identity()
}

// Verifier checks tokens with the public keys that User serves.
type Verifier struct {
	url    string
	client *http.Client
	now    func() time.Time
	parser *jwt.Parser
	fetch  singleflight.Group

	mu      sync.Mutex
	keys    map[string]*ecdsa.PublicKey // by key id; replaced as a whole
	fetched time.Time                   // last success
	tried   time.Time
	failure error // of the last try
}

// NewVerifier makes a verifier. The keys are loaded when the first token comes.
func NewVerifier(jwksURL string, client *http.Client, now func() time.Time) *Verifier {
	return &Verifier{
		url: jwksURL, client: client, now: now,
		parser: jwt.NewParser(jwt.WithValidMethods([]string{"ES256"}), jwt.WithIssuer(issuer), jwt.WithAudience(audience),
			jwt.WithExpirationRequired(), jwt.WithLeeway(leeway), jwt.WithTimeFunc(now)),
	}
}

// Verify returns connection.ErrBadToken for a token that is not valid, and
// another error if the keys cannot be loaded.
func (v *Verifier) Verify(ctx context.Context, token logging.Token) (connection.Identity, error) {
	var c claims
	var loading error
	_, err := v.parser.ParseWithClaims(token.Reveal(), &c, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		var key *ecdsa.PublicKey
		if key, loading = v.key(ctx, kid); loading != nil {
			return nil, loading
		}
		if key == nil {
			return nil, connection.ErrBadToken
		}
		return key, nil
	})
	if loading != nil {
		return connection.Identity{}, fmt.Errorf("verify token: %w", loading)
	}
	if err != nil {
		return connection.Identity{}, connection.ErrBadToken // as in Read
	}
	return c.identity()
}

// key returns nil if User has no such key.
func (v *Verifier) key(ctx context.Context, kid string) (*ecdsa.PublicKey, error) {
	v.mu.Lock()
	key, now := v.keys[kid], v.now()
	fresh := v.keys != nil && now.Sub(v.fetched) < keysFor
	recent := !v.tried.IsZero() && now.Sub(v.tried) < fetchGap
	failure := v.failure
	v.mu.Unlock()
	switch {
	case key != nil && (fresh || recent):
		return key, nil
	case recent:
		return nil, failure
	}

	// One request for everyone who waits. It must not end with the first of them.
	done := v.fetch.DoChan("keys", func() (any, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fetchWithin)
		defer cancel()
		keys, err := v.load(ctx)
		v.mu.Lock()
		defer v.mu.Unlock()
		v.tried, v.failure = v.now(), err
		if err == nil {
			v.keys, v.fetched = keys, v.tried
		}
		return nil, err
	})
	select {
	case r := <-done:
		if r.Err != nil && key == nil { // an old key is better than none
			return nil, r.Err
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.keys[kid], nil
}

func (v *Verifier) load(ctx context.Context) (map[string]*ecdsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.url, nil)
	if err != nil {
		return nil, fmt.Errorf("load keys: %w", err)
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("load keys: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("load keys: status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxKeysSize))
	if err != nil {
		return nil, fmt.Errorf("load keys: %w", err)
	}
	keys, err := parseKeys(body)
	if err != nil {
		return nil, fmt.Errorf("load keys: %w", err)
	}
	return keys, nil
}

// parseKeys reads a JSON Web Key Set and skips keys of other kinds.
func parseKeys(body []byte) (map[string]*ecdsa.PublicKey, error) {
	var set struct {
		Keys []struct {
			Kty, Crv, Kid, X, Y string
		} `json:"keys"`
	}
	if err := json.Unmarshal(body, &set); err != nil {
		return nil, fmt.Errorf("not a key set: %w", err)
	}
	keys := map[string]*ecdsa.PublicKey{}
	for _, k := range set.Keys {
		if k.Kty != "EC" || k.Crv != "P-256" {
			continue
		}
		x, err1 := base64.RawURLEncoding.DecodeString(k.X)
		y, err2 := base64.RawURLEncoding.DecodeString(k.Y)
		if err1 != nil || err2 != nil || len(x) != 32 || len(y) != 32 {
			return nil, errors.New("a key has wrong coordinates")
		}
		key, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), append(append([]byte{4}, x...), y...))
		if err != nil {
			return nil, fmt.Errorf("a key is not valid: %w", err)
		}
		keys[k.Kid] = key
	}
	if len(keys) == 0 {
		return nil, errors.New("no keys")
	}
	return keys, nil
}
