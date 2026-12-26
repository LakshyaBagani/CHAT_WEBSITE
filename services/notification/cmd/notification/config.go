package main

import (
	"errors"
	"net/url"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

type settings struct {
	config.Common
	RedisTLS config.RedisTLS

	PostgresDSN   logging.Secret `env:"POSTGRES_DSN"`
	RedisAddr     string         `env:"REDIS_ADDR"`
	RedisPassword logging.Secret `env:"REDIS_PASSWORD"`
	KafkaBrokers  []string       `env:"KAFKA_BROKERS"`
	UserAddr      string         `env:"USER_ADDR"`
	GroupAddr     string         `env:"GROUP_ADDR"`
	ChatAddr      string         `env:"CHAT_ADDR"`

	PushSender         string `env:"PUSH_SENDER"`
	FCMBaseURL         string `env:"FCM_BASE_URL" default:"https://fcm.googleapis.com"`
	FCMCredentialsFile string `env:"FCM_CREDENTIALS_FILE" default:""`
	APNSBaseURL        string `env:"APNS_BASE_URL" default:"https://api.push.apple.com"`
	APNSKeyFile        string `env:"APNS_KEY_FILE" default:""`
	APNSKeyID          string `env:"APNS_KEY_ID" default:""`
	APNSTeamID         string `env:"APNS_TEAM_ID" default:""`
	APNSTopic          string `env:"APNS_TOPIC" default:""`
}

const (
	pushDev  = "dev"
	pushReal = "real"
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
	switch s.PushSender {
	case pushDev:
		wrong(prod, "PUSH_SENDER: dev is not allowed in prod")
	case pushReal:
		wrong(s.FCMCredentialsFile == "", "FCM_CREDENTIALS_FILE: missing")
		wrong(s.APNSKeyFile == "" || s.APNSKeyID == "" || s.APNSTeamID == "" || s.APNSTopic == "",
			"APNS_KEY_FILE, APNS_KEY_ID, APNS_TEAM_ID and APNS_TOPIC: must all be set")
		badURL := func(text string) bool {
			u, err := url.Parse(text)
			return err != nil || u.Host == "" || u.Scheme != "https" && (prod || u.Scheme != "http")
		}
		wrong(badURL(s.FCMBaseURL), "FCM_BASE_URL: not valid")
		wrong(badURL(s.APNSBaseURL), "APNS_BASE_URL: not valid")
	default:
		wrong(true, "PUSH_SENDER: must be dev or real")
	}
	return errors.Join(problems...)
}
