package main

import (
	"errors"
	"fmt"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// refreshEvery is how often Connection refreshes its devices.
const refreshEvery = 30 * time.Second

type settings struct {
	config.Common
	RedisTLS       config.RedisTLS
	KafkaBrokers   []string       `env:"KAFKA_BROKERS"`
	RedisAddr      string         `env:"REDIS_ADDR"`
	RedisPassword  logging.Secret `env:"REDIS_PASSWORD" default:""`
	UserAddr       string         `env:"USER_ADDR" default:"dns:///user:9090"`
	GroupAddr      string         `env:"GROUP_ADDR" default:"dns:///group:9090"`
	ConnectionAddr string         `env:"CONNECTION_ADDR" default:"dns:///connection:9090"`

	TTL               time.Duration `env:"PRESENCE_TTL" default:"90s"`
	TypingMaxInFlight int           `env:"TYPING_MAX_IN_FLIGHT" default:"1000"`
}

func (s settings) check() error {
	var problems []error
	if s.TTL <= refreshEvery {
		problems = append(problems, fmt.Errorf("PRESENCE_TTL: must be more than %v, the time between two refreshes", refreshEvery))
	}
	if s.TypingMaxInFlight <= 0 {
		problems = append(problems, errors.New("TYPING_MAX_IN_FLIGHT: must be more than 0"))
	}
	return errors.Join(problems...)
}
