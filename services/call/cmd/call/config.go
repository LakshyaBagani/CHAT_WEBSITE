package main

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const maxPeople = 32 // the most that the design allows in one group call

type settings struct {
	config.Common
	RedisTLS       config.RedisTLS
	KafkaBrokers   []string       `env:"KAFKA_BROKERS"`
	RedisAddr      string         `env:"REDIS_ADDR"`
	RedisPassword  logging.Secret `env:"REDIS_PASSWORD" default:""`
	UserAddr       string         `env:"USER_ADDR" default:"dns:///user:9090"`
	GroupAddr      string         `env:"GROUP_ADDR" default:"dns:///group:9090"`
	ConnectionAddr string         `env:"CONNECTION_ADDR" default:"dns:///connection:9090"`
	ChatAddr       string         `env:"CHAT_ADDR" default:"dns:///chat:9090"`

	RingFor        time.Duration `env:"RING_FOR" default:"45s"`
	MaxCallPeople  int           `env:"MAX_CALL_PEOPLE" default:"32"`
	MaxRingMembers int           `env:"MAX_RING_MEMBERS" default:"32"`

	TurnURLs   []string       `env:"TURN_URLS"`
	TurnSecret logging.Secret `env:"TURN_SECRET"`

	LiveKitURL       string         `env:"LIVEKIT_URL"`
	LiveKitPublicURL string         `env:"LIVEKIT_PUBLIC_URL" default:"ws://localhost:17880"`
	LiveKitKey       string         `env:"LIVEKIT_API_KEY"`
	LiveKitSecret    logging.Secret `env:"LIVEKIT_API_SECRET"`
}

// check never puts a value into its errors.
func (s settings) check() error {
	var problems []error
	if s.RingFor < time.Second || s.RingFor > 5*time.Minute {
		problems = append(problems, errors.New("RING_FOR: must be from 1s to 5m"))
	}
	if s.MaxCallPeople < 2 || s.MaxCallPeople > maxPeople {
		problems = append(problems, fmt.Errorf("MAX_CALL_PEOPLE: must be from 2 to %d", maxPeople))
	}
	if s.MaxRingMembers < 0 || s.MaxRingMembers > maxPeople {
		problems = append(problems, fmt.Errorf("MAX_RING_MEMBERS: must be from 0 to %d", maxPeople))
	}
	for _, u := range s.TurnURLs {
		scheme, _, _ := strings.Cut(u, ":")
		if !slices.Contains([]string{"turn", "turns", "stun", "stuns"}, scheme) {
			problems = append(problems, errors.New("TURN_URLS: each must start with turn:, turns:, stun: or stuns:"))
			break
		}
	}
	for _, server := range []struct {
		name, value string
		schemes     []string
	}{
		{"LIVEKIT_URL", s.LiveKitURL, []string{"http", "https"}},
		{"LIVEKIT_PUBLIC_URL", s.LiveKitPublicURL, []string{"ws", "wss"}},
	} {
		if u, err := url.Parse(server.value); err != nil || u.Host == "" || !slices.Contains(server.schemes, u.Scheme) {
			problems = append(problems, fmt.Errorf("%s: must start with %s://", server.name, server.schemes[0]))
		}
	}
	return errors.Join(problems...)
}
