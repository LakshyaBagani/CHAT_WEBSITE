package main

import (
	"errors"
	"net/url"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

type settings struct {
	config.Common

	PostgresDSN    logging.Secret `env:"POSTGRES_DSN"`
	KafkaBrokers   []string       `env:"KAFKA_BROKERS"`
	UserAddr       string         `env:"USER_ADDR"`
	ConnectionAddr string         `env:"CONNECTION_ADDR"`

	S3Endpoint       string         `env:"S3_ENDPOINT"`        // host:port inside the network
	S3PublicEndpoint string         `env:"S3_PUBLIC_ENDPOINT"` // what the apps use, with http or https
	S3Region         string         `env:"S3_REGION" default:"us-east-1"`
	S3AccessKey      string         `env:"S3_ACCESS_KEY"`
	S3SecretKey      logging.Secret `env:"S3_SECRET_KEY"`
	S3UseTLS         bool           `env:"S3_USE_TLS" default:"false"`

	URLTTL       time.Duration `env:"URL_TTL" default:"15m"`
	FileTTL      time.Duration `env:"FILE_TTL" default:"720h"`
	UnlinkedWait time.Duration `env:"UNLINKED_WAIT" default:"1h"`

	publicEndpoint *url.URL // S3PublicEndpoint, set by check
}

const longestURL = 7 * 24 * time.Hour // the limit of S3

// check finds what the type of a variable cannot tell. It lists all problems.
func (s *settings) check() error {
	var problems []error
	wrong := func(bad bool, text string) {
		if bad {
			problems = append(problems, errors.New(text))
		}
	}
	u, err := url.Parse(s.S3PublicEndpoint)
	valid := err == nil && u.Host != "" && (u.Scheme == "http" || u.Scheme == "https") && (u.Path == "" || u.Path == "/")
	wrong(!valid, "S3_PUBLIC_ENDPOINT: must be like https://files.example.com")
	wrong(valid && s.Env == config.Prod && u.Scheme != "https", "S3_PUBLIC_ENDPOINT: must use https in prod")
	s.publicEndpoint = u
	wrong(s.URLTTL < time.Minute || s.URLTTL > longestURL, "URL_TTL: must be 1m to 168h")
	wrong(s.FileTTL <= 0, "FILE_TTL: must be positive")
	wrong(s.UnlinkedWait <= 0, "UNLINKED_WAIT: must be positive")
	return errors.Join(problems...)
}
