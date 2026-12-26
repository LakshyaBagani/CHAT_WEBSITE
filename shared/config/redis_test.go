package config_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
)

// tlsServer has a certificate for example.com and 127.0.0.1 that no system
// trusts. caFile makes a client trust it.
func tlsServer(t *testing.T) (addr string, certificate []byte, caFile string) {
	t.Helper()
	server := httptest.NewUnstartedServer(nil)
	server.Config.ErrorLog = log.New(io.Discard, "", 0) // refused handshakes
	server.StartTLS()
	t.Cleanup(server.Close)
	certificate = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	caFile = filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, certificate, 0o600); err != nil {
		t.Fatal(err)
	}
	return server.Listener.Addr().String(), certificate, caFile
}

func TestRedisTLSChecksTheServer(t *testing.T) {
	server, certificate, caFile := tlsServer(t)
	good := func(err error) bool { return err == nil }
	unknownCA := func(err error) bool {
		_, refused := errors.AsType[*tls.CertificateVerificationError](err)
		_, name := errors.AsType[x509.HostnameError](err)
		return refused && !name
	}
	wrongName := func(err error) bool { _, ok := errors.AsType[x509.HostnameError](err); return ok }
	for name, tt := range map[string]struct {
		addr, caFile string
		want         func(error) bool
	}{
		"right name":               {"example.com:6379", caFile, good},
		"address without a name":   {"127.0.0.1:6379", caFile, good},
		"wrong name":               {"redis.example.org:6379", caFile, wrongName},
		"CA unknown to the system": {"example.com:6379", "", unknownCA},
	} {
		t.Run(name, func(t *testing.T) {
			c, err := config.RedisTLS{On: true, CAFile: tt.caFile}.Config(tt.addr)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := tls.Dial("tcp", server, c)
			if err == nil {
				conn.Close()
			}
			if !tt.want(err) {
				t.Errorf("the connection ended with: %v", err)
			}
		})
	}

	t.Run("CAs of the system stay", func(t *testing.T) {
		c, err := config.RedisTLS{On: true, CAFile: caFile}.Config("example.com:6379")
		if err != nil {
			t.Fatal(err)
		}
		want, err := x509.SystemCertPool()
		if err != nil {
			t.Fatal(err)
		}
		if want.AppendCertsFromPEM(certificate); !c.RootCAs.Equal(want) {
			t.Error("the trusted CAs are not those of the system and the one in the file")
		}
	})
}

func TestRedisTLSSettings(t *testing.T) {
	_, _, caFile := tlsServer(t)
	noCertificate := filepath.Join(t.TempDir(), "empty.pem")
	if err := os.WriteFile(noCertificate, []byte("nothing"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		on, caFile, addr string
		tls              bool
		problem          string // the variable that the error names
	}{
		"nothing set":            {"", "", "redis:6379", false, ""},
		"off":                    {"false", "", "redis:6379", false, ""},
		"on":                     {"true", "", "redis:6379", true, ""},
		"with a CA":              {"true", caFile, "redis:6379", true, ""},
		"not true or false":      {"maybe", "", "redis:6379", false, "REDIS_TLS"},
		"CA without TLS":         {"", caFile, "redis:6379", false, "REDIS_CA_FILE"},
		"no such file":           {"true", caFile + ".old", "redis:6379", false, "REDIS_CA_FILE"},
		"file has no CA":         {"true", noCertificate, "redis:6379", false, "REDIS_CA_FILE"},
		"address without a port": {"true", "", "redis", false, "REDIS_ADDR"},
		"address without a host": {"true", "", ":6379", false, "REDIS_ADDR"},
	} {
		t.Run(name, func(t *testing.T) {
			var s struct{ RedisTLS config.RedisTLS }
			err := config.LoadFrom(env(map[string]string{"REDIS_TLS": tt.on, "REDIS_CA_FILE": tt.caFile}), &s)
			var c *tls.Config
			if err == nil {
				c, err = s.RedisTLS.Config(tt.addr)
			}
			if tt.problem == "" && err != nil || tt.problem != "" && (err == nil || !strings.Contains(err.Error(), tt.problem+":")) {
				t.Fatalf("error %v, want one about %q", err, tt.problem)
			}
			if (c != nil) != tt.tls {
				t.Errorf("TLS: %v, want %v", c != nil, tt.tls)
			}
		})
	}
}
