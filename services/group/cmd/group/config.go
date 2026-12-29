package main

import (
	"errors"
	"fmt"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

type settings struct {
	config.Common
	RedisTLS config.RedisTLS

	PostgresDSN   logging.Secret `env:"POSTGRES_DSN"`
	RedisAddr     string         `env:"REDIS_ADDR"`
	RedisPassword logging.Secret `env:"REDIS_PASSWORD"`
	WaitReplicas  int            `env:"REDIS_WAIT_REPLICAS"` // no default: 0 is unsafe in production
	KafkaBrokers  []string       `env:"KAFKA_BROKERS"`
	UserAddr      string         `env:"USER_ADDR"`

	MaxGroupMembers int `env:"MAX_GROUP_MEMBERS" default:"1024"`
	// JoinTimes tells the apps and the Chat service when each member joined, so that
	// a new one gets no older message and does not count for its ticks. All servers
	// of this service must have this version first.
	JoinTimes bool `env:"GROUP_SEND_JOIN_TIMES" default:"false"`
}

// check finds what the type of a variable cannot tell. It lists all problems.
func (s *settings) check() error {
	var problems []error
	if s.WaitReplicas < 0 {
		problems = append(problems, errors.New("REDIS_WAIT_REPLICAS: is negative"))
	}
	if s.MaxGroupMembers < 2 || s.MaxGroupMembers > group.MaxMembers {
		problems = append(problems, fmt.Errorf("MAX_GROUP_MEMBERS: must be 2 to %d", group.MaxMembers))
	}
	return errors.Join(problems...)
}
