package login

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	issuer   = "chat-user"
	audience = "chat-api"
)

// Keys sign access tokens. Only the gateway checks them.
type Keys struct {
	kid  string
	key  *ecdsa.PrivateKey
	jwks []byte
	life time.Duration // of an access token
}

// LoadKeys reads <kid>.pem (private) and <kid>.pub.pem from a directory. The
// private key whose name sorts last signs. All public keys are published, also
// one whose private key is not there yet: the gateway must know a key before the
// first token that uses it.
func LoadKeys(dir string, life time.Duration) (*Keys, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.pem"))
	if err != nil {
		return nil, fmt.Errorf("signing keys: %w", err)
	}
	slices.Sort(files)
	k := &Keys{life: life}
	public := map[string]*ecdsa.PublicKey{}
	for _, file := range files {
		content, err := os.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("signing keys: %w", err)
		}
		block, _ := pem.Decode(content)
		if block == nil {
			return nil, fmt.Errorf("signing keys: %s is not a PEM file", file)
		}
		name := strings.TrimSuffix(filepath.Base(file), ".pem")
		if kid, isPublic := strings.CutSuffix(name, ".pub"); isPublic {
			parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
			if err != nil {
				return nil, fmt.Errorf("signing keys: %s: %w", file, err)
			}
			key, ok := parsed.(*ecdsa.PublicKey)
			if !ok || key.Curve != elliptic.P256() {
				return nil, fmt.Errorf("signing keys: %s is not a P-256 key", file)
			}
			public[kid] = key
			continue
		}
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("signing keys: %s is not a PKCS #8 key", file)
		}
		key, ok := parsed.(*ecdsa.PrivateKey)
		if !ok || key.Curve != elliptic.P256() {
			return nil, fmt.Errorf("signing keys: %s is not a P-256 key", file)
		}
		if name >= k.kid {
			k.kid, k.key = name, key
		}
	}
	if k.key == nil {
		return nil, fmt.Errorf("signing keys: no private key in %s", dir)
	}
	if published, ok := public[k.kid]; !ok || !published.Equal(&k.key.PublicKey) {
		return nil, fmt.Errorf("signing keys: %s has no matching public key", k.kid)
	}
	k.jwks, err = encodeJWKS(public)
	return k, err
}

type jwk struct {
	KeyType   string `json:"kty"`
	Curve     string `json:"crv"`
	X         string `json:"x"`
	Y         string `json:"y"`
	KeyID     string `json:"kid"`
	Algorithm string `json:"alg"`
	Use       string `json:"use"`
}

func encodeJWKS(keys map[string]*ecdsa.PublicKey) ([]byte, error) {
	list := make([]jwk, 0, len(keys))
	for kid, key := range keys {
		point, err := key.Bytes() // 4, then X and Y with 32 bytes each
		if err != nil {
			return nil, fmt.Errorf("signing keys: %s: %w", kid, err)
		}
		list = append(list, jwk{
			KeyType: "EC", Curve: "P-256", Algorithm: "ES256", Use: "sig", KeyID: kid,
			X: base64.RawURLEncoding.EncodeToString(point[1:33]),
			Y: base64.RawURLEncoding.EncodeToString(point[33:]),
		})
	}
	slices.SortFunc(list, func(a, b jwk) int { return strings.Compare(a.KeyID, b.KeyID) })
	body, err := json.Marshal(map[string][]jwk{"keys": list})
	if err != nil {
		return nil, fmt.Errorf("signing keys: %w", err)
	}
	return body, nil
}

// JWKS is the JSON document with all public keys.
func (k *Keys) JWKS() []byte { return slices.Clone(k.jwks) }

type claims struct {
	jwt.RegisteredClaims
	Device string `json:"did"`
	Kind   string `json:"dk"`
}

// access makes a token that the gateway accepts until expires.
func (k *Keys) access(c user.Caller, now time.Time) (token logging.Token, expires time.Time, err error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return token, expires, fmt.Errorf("access token: %w", err)
	}
	expires = now.Add(k.life).Truncate(time.Second) // the claim has whole seconds
	t := jwt.NewWithClaims(jwt.SigningMethodES256, claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: issuer, Audience: jwt.ClaimStrings{audience}, Subject: c.User.String(), ID: id.String(),
			IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(expires),
		},
		Device: c.Device.String(), Kind: string(c.Kind),
	})
	t.Header["kid"] = k.kid
	signed, err := t.SignedString(k.key)
	if err != nil {
		return token, expires, errors.New("access token: signing failed")
	}
	return logging.NewSecret(signed), expires, nil
}
