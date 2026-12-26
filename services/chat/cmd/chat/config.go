package main

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

type cassandraSettings struct {
	Hosts    []string `env:"CASSANDRA_HOSTS"`
	Keyspace string   `env:"CASSANDRA_KEYSPACE" default:"chat"`
}

type zooKeeperSettings struct {
	Servers []string      `env:"ZOOKEEPER_SERVERS"`
	Timeout time.Duration `env:"ZK_SESSION_TIMEOUT" default:"10s"`
}

type settings struct {
	config.Common
	RedisTLS  config.RedisTLS
	Cassandra cassandraSettings
	ZooKeeper zooKeeperSettings

	Advertise     string         `env:"ADVERTISE_ADDR"`
	RedisAddr     string         `env:"REDIS_ADDR"`
	RedisPassword logging.Secret `env:"REDIS_PASSWORD" default:""`
	KafkaBrokers  []string       `env:"KAFKA_BROKERS"`
	UserAddr      string         `env:"USER_ADDR" default:"dns:///user:9090"`
	GroupAddr     string         `env:"GROUP_ADDR" default:"dns:///group:9090"`

	CassandraCalls int `env:"CHAT_CASSANDRA_CALLS" default:"128"`
	FanoutCalls    int `env:"CHAT_FANOUT_CALLS" default:"16"`
	EventLanes     int `env:"CHAT_EVENT_LANES" default:"64"`

	Shards     []string      `env:"CHAT_SHARDS" default:"s0,s1"`
	Inbox      int           `env:"CHAT_ACTOR_INBOX" default:"256"`
	Idle       time.Duration `env:"CHAT_ACTOR_IDLE" default:"5m"`
	CacheBytes int64         `env:"CHAT_CACHE_BYTES" default:"134217728"`
	FlushDelay time.Duration `env:"CHAT_FLUSH_DELAY" default:"200ms"`
	PushWait   time.Duration `env:"CHAT_PUSH_WAIT" default:"5s"`
	MaxTasks   int           `env:"CHAT_MAX_TASKS_PER_USER" default:"1000"`
	SweepEvery time.Duration `env:"CHAT_SWEEP_EVERY" default:"60s"`

	BalanceAfter time.Duration `env:"CHAT_BALANCE_AFTER" default:"30s"`
}

func (s *settings) check() error {
	var problems []error
	for _, c := range []struct {
		name string
		ok   bool
	}{
		{"CHAT_CASSANDRA_CALLS", s.CassandraCalls > 0},
		{"CHAT_FANOUT_CALLS", s.FanoutCalls > 0},
		{"CHAT_EVENT_LANES", s.EventLanes > 0},
		{"CHAT_ACTOR_INBOX", s.Inbox > 0},
		{"CHAT_ACTOR_IDLE", s.Idle > 0},
		{"CHAT_CACHE_BYTES", s.CacheBytes > 0},
		{"CHAT_FLUSH_DELAY", s.FlushDelay > 0},
		{"CHAT_PUSH_WAIT", s.PushWait > 0},
		{"CHAT_MAX_TASKS_PER_USER", s.MaxTasks > 0},
		{"CHAT_SWEEP_EVERY", s.SweepEvery > 0},
		{"ZK_SESSION_TIMEOUT", s.ZooKeeper.Timeout > 0},
	} {
		if !c.ok {
			problems = append(problems, fmt.Errorf("%s: must be more than 0", c.name))
		}
	}
	if s.BalanceAfter < 0 {
		problems = append(problems, errors.New("CHAT_BALANCE_AFTER: must not be negative"))
	}
	sorted := slices.Sorted(slices.Values(s.Shards))
	if len(slices.Compact(sorted)) != len(s.Shards) || slices.Contains(s.Shards, "") {
		problems = append(problems, errors.New("CHAT_SHARDS: a name is empty or there twice"))
	}
	return errors.Join(problems...)
}

func (s *settings) shards() []shardroute.ShardID { return shardIDs(s.Shards) }

func shardIDs(names []string) []shardroute.ShardID {
	ids := make([]shardroute.ShardID, len(names))
	for i, name := range names {
		ids[i] = shardroute.ShardID(name)
	}
	return ids
}

func (s *settings) actors() actor.Config {
	return actor.Config{Inbox: s.Inbox, Idle: s.Idle, FlushDelay: s.FlushDelay,
		Limits: userlog.Limits{MaxTasks: s.MaxTasks, PushWait: s.PushWait}}
}
