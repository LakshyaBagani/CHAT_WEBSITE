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

	PostgresDSN   logging.Secret `env:"POSTGRES_DSN"`
	RedisAddr     string         `env:"REDIS_ADDR"`
	RedisPassword logging.Secret `env:"REDIS_PASSWORD"`
	WaitReplicas  int            `env:"REDIS_WAIT_REPLICAS"` // no default: 0 is unsafe in production
	KafkaBrokers  []string       `env:"KAFKA_BROKERS"`
	MediaAddr     string         `env:"MEDIA_ADDR"`
	ChatAddr      string         `env:"CHAT_ADDR" default:""` // empty: a stand-in, only in dev

	JWTKeysDir     string         `env:"JWT_KEYS_DIR"`
	AccessTokenTTL time.Duration  `env:"ACCESS_TOKEN_TTL" default:"10m"`
	RefreshKey     logging.Secret `env:"REFRESH_KEY"`
	OTPPepper      logging.Secret `env:"OTP_PEPPER"`
	CookieSecure   bool           `env:"COOKIE_SECURE" default:"true"`

	SMSSender        string         `env:"SMS_SENDER"` // dev or twilio
	TwilioBaseURL    string         `env:"TWILIO_BASE_URL" default:"https://api.twilio.com"`
	TwilioAccountSID string         `env:"TWILIO_ACCOUNT_SID" default:""`
	TwilioAuthToken  logging.Secret `env:"TWILIO_AUTH_TOKEN" default:""`
	TwilioFrom       string         `env:"TWILIO_FROM" default:""`

	ContactChecksPerDay int `env:"CONTACT_CHECKS_PER_DAY" default:"5000"`
}

const (
	smsDev    = "dev"
	smsTwilio = "twilio"

	minSecret = 32 // characters
)

// check finds what the type of a variable cannot tell. It lists all problems.
func (s *settings) check() error {
	var problems []error
	wrong := func(bad bool, text string) {
		if bad {
			problems = append(problems, errors.New(text))
		}
	}
	prod := s.Env == config.Prod
	wrong(len(s.RefreshKey.Reveal()) < minSecret, "REFRESH_KEY: shorter than 32 characters")
	wrong(len(s.OTPPepper.Reveal()) < minSecret, "OTP_PEPPER: shorter than 32 characters")
	wrong(s.AccessTokenTTL < time.Minute || s.AccessTokenTTL > time.Hour, "ACCESS_TOKEN_TTL: must be 1m to 1h")
	wrong(s.WaitReplicas < 0, "REDIS_WAIT_REPLICAS: is negative")
	wrong(s.ContactChecksPerDay < 1, "CONTACT_CHECKS_PER_DAY: must be positive")
	wrong(s.ChatAddr == "" && prod, "CHAT_ADDR: missing")
	wrong(!s.CookieSecure && prod, "COOKIE_SECURE: must be true in prod")
	switch s.SMSSender {
	case smsDev:
		wrong(prod, "SMS_SENDER: dev is not allowed in prod")
	case smsTwilio:
		wrong(s.TwilioAccountSID == "" || s.TwilioAuthToken.IsZero() || s.TwilioFrom == "",
			"TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN and TWILIO_FROM: must all be set")
		u, err := url.Parse(s.TwilioBaseURL)
		wrong(err != nil || u.Host == "" || prod && u.Scheme != "https", "TWILIO_BASE_URL: not valid")
	default:
		wrong(true, "SMS_SENDER: must be dev or twilio")
	}
	return errors.Join(problems...)
}
