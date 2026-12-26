package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
)

// RedisTLS says whether connections to Redis use TLS. A service has a field of
// this type next to the address and the password.
type RedisTLS struct {
	On     bool   `env:"REDIS_TLS" default:"false"`
	CAFile string `env:"REDIS_CA_FILE" default:""` // PEM; for a CA that the system does not know
}

// Config returns the settings for connections to addr, which is REDIS_ADDR. It
// is nil if they are made without TLS. The certificate of the server must have
// the host of addr as a name.
func (r RedisTLS) Config(addr string) (*tls.Config, error) {
	if !r.On {
		if r.CAFile != "" {
			// Whoever gives a CA expects TLS. Do not send the password without it.
			return nil, errors.New("REDIS_CA_FILE: needs REDIS_TLS=true")
		}
		return nil, nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return nil, errors.New("REDIS_ADDR: must be host:port")
	}
	c := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	if r.CAFile == "" {
		return c, nil // the CAs of the system
	}
	pem, err := os.ReadFile(r.CAFile)
	if err != nil {
		return nil, fmt.Errorf("REDIS_CA_FILE: %w", err)
	}
	if c.RootCAs, err = x509.SystemCertPool(); err != nil {
		return nil, fmt.Errorf("REDIS_CA_FILE: read the CAs of the system: %w", err)
	}
	if !c.RootCAs.AppendCertsFromPEM(pem) {
		return nil, errors.New("REDIS_CA_FILE: has no certificate")
	}
	return c, nil
}
