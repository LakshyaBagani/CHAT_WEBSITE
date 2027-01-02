package main

import (
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

type settings struct {
	config.Common
	RedisTLS      config.RedisTLS
	Advertise     string         `env:"ADVERTISE_ADDR"`
	KafkaBrokers  []string       `env:"KAFKA_BROKERS"`
	RedisAddr     string         `env:"REDIS_ADDR"`
	RedisPassword logging.Secret `env:"REDIS_PASSWORD" default:""`
	ZooKeeper     []string       `env:"ZOOKEEPER_SERVERS"`
	PresenceAddr  string         `env:"PRESENCE_ADDR" default:"dns:///presence:9090"`
	CallAddr      string         `env:"CALL_ADDR" default:"dns:///call:9090"`
	// Where User serves its public keys, for the tokens in auth.refresh.
	JWKSURL string `env:"JWKS_URL" default:"http://user:8080/.well-known/jwks.json"`

	AllowedOrigins    []string      `env:"ALLOWED_ORIGINS"`
	MaxConns          int           `env:"CONN_MAX" default:"20000"`
	SendQueue         int           `env:"CONN_SEND_QUEUE" default:"256"`
	PingEvery         time.Duration `env:"CONN_PING_EVERY" default:"25s"`
	PongWait          time.Duration `env:"CONN_PONG_WAIT" default:"10s"`
	WriteTimeout      time.Duration `env:"CONN_WRITE_TIMEOUT" default:"5s"`
	MessagesPerMinute int           `env:"MESSAGES_PER_MINUTE" default:"60"`

	// Lanes: the calls to one Chat server travel together, see package lane. An ack
	// waits up to LanesAckWait for others.
	Lanes        bool          `env:"CONN_LANES" default:"false"`
	LanesAckWait time.Duration `env:"CONN_LANES_ACK_WAIT" default:"20ms"`
}

// maxAckWait is far below the time that a call has.
const maxAckWait = 100 * time.Millisecond

func (s settings) check() error {
	var problems []error
	if s.LanesAckWait < 0 || s.LanesAckWait > maxAckWait {
		problems = append(problems, fmt.Errorf("CONN_LANES_ACK_WAIT: must be from 0 to %v", maxAckWait))
	}
	for name, ok := range map[string]bool{
		"CONN_MAX":            s.MaxConns > 0,
		"CONN_SEND_QUEUE":     s.SendQueue > 0,
		"CONN_PING_EVERY":     s.PingEvery > 0,
		"CONN_PONG_WAIT":      s.PongWait > 0,
		"CONN_WRITE_TIMEOUT":  s.WriteTimeout > 0,
		"MESSAGES_PER_MINUTE": s.MessagesPerMinute > 0,
	} {
		if !ok {
			problems = append(problems, fmt.Errorf("%s: must be more than 0", name))
		}
	}
	for _, origin := range s.AllowedOrigins {
		u, err := url.Parse(origin)
		if err != nil || u.Host == "" || origin != u.Scheme+"://"+u.Host {
			problems = append(problems, errors.New("ALLOWED_ORIGINS: each must be like https://chat.example.com"))
		}
	}
	if u, err := url.Parse(s.JWKSURL); err != nil || u.Host == "" {
		problems = append(problems, errors.New("JWKS_URL: not an address"))
	}
	return errors.Join(problems...)
}

func (s settings) connection() connection.Config {
	return connection.Config{
		Advertise: s.Advertise, SendQueue: s.SendQueue, PingEvery: s.PingEvery, PongWait: s.PongWait,
		WriteTimeout: s.WriteTimeout, MessagesPerMinute: s.MessagesPerMinute,
	}
}
