package testkit

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
)

// Redis starts Redis without a password and returns host:port.
func Redis(t testing.TB) (addr string) {
	t.Helper()
	return start(t, redisImage, "6379/tcp",
		testcontainers.WithCmd("redis-server", "--save", "", "--appendonly", "no"),
		redisReady(),
	)
}

func redisReady() testcontainers.CustomizeRequestOption {
	return testcontainers.WithWaitStrategyAndDeadline(startWithin, wait.ForLog("Ready to accept connections").WithStartupTimeout(startWithin))
}

// RedisWithStandby starts Redis and a standby that already copies it. They are
// in one container, where the first one is at 127.0.0.1:6379.
func RedisWithStandby(t testing.TB) (addr, standby string) {
	t.Helper()
	const command = `redis-server --port 6380 --replicaof 127.0.0.1 6379 --save "" &
		exec redis-server --save "" --repl-diskless-sync-delay 0`
	c := run(t, redisImage, []string{"6379/tcp", "6380/tcp"},
		testcontainers.WithCmd("sh", "-c", command),
		testcontainers.WithWaitStrategyAndDeadline(startWithin,
			wait.ForLog("MASTER <-> REPLICA sync: Finished with success").WithStartupTimeout(startWithin)),
	)
	return address(t, c, "6379/tcp"), address(t, c, "6380/tcp")
}

// RedisWithTLS starts a Redis that accepts only TLS and returns host:port. Its
// certificate is for that host. caFile has the CA that signed it.
func RedisWithTLS(t testing.TB, password string) (addr, caFile string) {
	t.Helper()
	ca := newCA(t)
	return redisWithTLS(t, ca, password), ca.file
}

func redisWithTLS(t testing.TB, ca *authority, password string) (addr string) {
	t.Helper()
	const certFile, keyFile = "/etc/redis-tls/cert.pem", "/etc/redis-tls/key.pem"
	cert, key := ca.sign(t, "localhost") // where Docker publishes the port
	file := func(path string, content []byte) testcontainers.ContainerFile {
		return testcontainers.ContainerFile{Reader: bytes.NewReader(content), ContainerFilePath: path, FileMode: 0o444}
	}
	return start(t, redisImage, "6379/tcp",
		testcontainers.WithFiles(file(certFile, cert), file(keyFile, key)),
		testcontainers.WithCmd("redis-server", "--save", "", "--requirepass", password, "--port", "0", "--tls-port", "6379",
			"--tls-cert-file", certFile, "--tls-key-file", keyFile, "--tls-auth-clients", "no"),
		redisReady(),
	)
}

// CheckRedisTLS tests that a service connects to a Redis with TLS, and to no
// other server than the right one. use must make the service's own client, run a
// command and close the client.
func CheckRedisTLS(t *testing.T, use func(ctx context.Context, addr, password string, tlsConfig *tls.Config) error) {
	t.Helper()
	const password = "test-password"
	right, wrong := newCA(t), newCA(t)
	addr := redisWithTLS(t, right, password)
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	works := func(err error) bool { return err == nil }
	refused := func(err error) bool { _, ok := errors.AsType[*tls.CertificateVerificationError](err); return ok }
	wrongName := func(err error) bool { _, ok := errors.AsType[x509.HostnameError](err); return ok }
	for name, tt := range map[string]struct {
		addr     string
		settings config.RedisTLS
		want     func(error) bool
	}{
		"right CA":    {addr, config.RedisTLS{On: true, CAFile: right.file}, works},
		"wrong CA":    {addr, config.RedisTLS{On: true, CAFile: wrong.file}, refused},
		"no CA":       {addr, config.RedisTLS{On: true}, refused},
		"wrong name":  {net.JoinHostPort("127.0.0.1", port), config.RedisTLS{On: true, CAFile: right.file}, wrongName},
		"without TLS": {addr, config.RedisTLS{}, func(err error) bool { return !works(err) }},
	} {
		t.Run(name, func(t *testing.T) {
			tlsConfig, err := tt.settings.Config(tt.addr)
			if err != nil {
				t.Fatal(err)
			}
			// A busy computer can need longer for a handshake than a command waits.
			for range 10 {
				if err = use(t.Context(), tt.addr, password, tlsConfig); works(err) || tt.want(err) {
					break
				}
			}
			if !tt.want(err) {
				t.Errorf("the command ended with: %v", err)
			}
		})
	}
}

// authority is a CA. Only who has its file trusts the certificates that it signs.
type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	file string // PEM
}

func newCA(t testing.TB) *authority {
	t.Helper()
	c := &authority{key: newKey(t), file: filepath.Join(t.TempDir(), "ca.pem")}
	c.cert = &x509.Certificate{
		Subject: pkix.Name{CommonName: "test CA"}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	if err := os.WriteFile(c.file, c.certificate(t, c.cert, &c.key.PublicKey), 0o600); err != nil {
		t.Fatal(err)
	}
	return c
}

// sign makes a key for host and its certificate, both PEM.
func (c *authority) sign(t testing.TB, host string) (cert, key []byte) {
	t.Helper()
	private := newKey(t)
	der, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	cert = c.certificate(t, &x509.Certificate{
		DNSNames: []string{host}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, &private.PublicKey)
	return cert, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func (c *authority) certificate(t testing.TB, template *x509.Certificate, public *ecdsa.PublicKey) []byte {
	t.Helper()
	now := time.Now()
	template.SerialNumber, template.NotBefore, template.NotAfter = big.NewInt(now.UnixNano()), now.Add(-time.Hour), now.Add(24*time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, template, c.cert, public, c.key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func newKey(t testing.TB) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}
