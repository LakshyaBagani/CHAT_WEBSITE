package main

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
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

// ackBatchSettings are for the acks of all shards of this process together. They
// work only with the journal, which saves acks by plain writes.
type ackBatchSettings struct {
	On     bool          `env:"CHAT_ACK_BATCH" default:"false"`
	Count  int           `env:"CHAT_ACK_BATCH_COUNT" default:"512"`
	Delay  time.Duration `env:"CHAT_ACK_BATCH_DELAY" default:"200ms"`
	Bytes  int64         `env:"CHAT_ACK_BATCH_BYTES" default:"67108864"`
	Writes int           `env:"CHAT_ACK_BATCH_WRITES" default:"64"`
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

	Split    splitSettings
	AckBatch ackBatchSettings
	Fixes    fixSettings

	GroupLog groupLog `env:"CHAT_GROUP_LOG" default:"off"`
	// KeepHistory: messages stay for 30 days, also after all devices have them.
	KeepHistory bool `env:"CHAT_KEEP_HISTORY" default:"false"`
}

// groupLog says what the logs of groups are used for. It works only with the journal,
// and all Chat servers must have the same value.
type groupLog string

const (
	groupLogOff    groupLog = "off"
	groupLogShadow groupLog = "shadow" // they are written, but the members still get copies
	// groupLogFull: the members read them and get no copies. There is no way back for a
	// database that was used with it.
	groupLogFull groupLog = "full"
)

// fixSettings turn on rules that correct wrong ticks. docs/lld/chat.md says which
// of them need a new version of Connection and of all Chat servers first.
type fixSettings struct {
	TickIDs       bool `env:"CHAT_FIX_TICK_IDS" default:"false"`
	LinkedWebsite bool `env:"CHAT_FIX_LINKED_WEBSITE" default:"false"`
	CopyOrder     bool `env:"CHAT_FIX_COPY_ORDER" default:"false"`
	ConfirmSkips  bool `env:"CHAT_FIX_CONFIRM_SKIPS" default:"false"`
	BlockedTicks  bool `env:"CHAT_FIX_BLOCKED_TICKS" default:"false"`
	ExpiredTicks  bool `env:"CHAT_FIX_EXPIRED_TICKS" default:"false"`
}

// splitSettings say what is saved by plain writes. See
// docs/contracts/storage.md, section 1.3, before changing them.
type splitSettings struct {
	Read     bool `env:"CHAT_SPLIT_READ" default:"false"`
	Receipts bool `env:"CHAT_SPLIT_RECEIPTS" default:"false"`
	Tasks    bool `env:"CHAT_SPLIT_TASKS" default:"false"`
	Progress bool `env:"CHAT_SPLIT_PROGRESS" default:"false"`
	// Journal saves everything but what a user sends with plain writes. It turns
	// on what it needs, see loadSettings.
	Journal bool `env:"CHAT_JOURNAL" default:"false"`
}

// journalNeeds are the settings without which the journal would be wrong.
var journalNeeds = []struct {
	name string
	on   func(*settings) bool
}{
	{"CHAT_SPLIT_READ", func(s *settings) bool { return s.Split.Read }},
	{"CHAT_SPLIT_RECEIPTS", func(s *settings) bool { return s.Split.Receipts }},
	{"CHAT_SPLIT_TASKS", func(s *settings) bool { return s.Split.Tasks }},
	{"CHAT_SPLIT_PROGRESS", func(s *settings) bool { return s.Split.Progress }},
	{"CHAT_FIX_TICK_IDS", func(s *settings) bool { return s.Fixes.TickIDs }},
	{"CHAT_FIX_LINKED_WEBSITE", func(s *settings) bool { return s.Fixes.LinkedWebsite }},
	{"CHAT_FIX_CONFIRM_SKIPS", func(s *settings) bool { return s.Fixes.ConfirmSkips }},
	{"CHAT_FIX_COPY_ORDER", func(s *settings) bool { return s.Fixes.CopyOrder }},
}

// loadSettings reads and checks the settings. With the journal, what it needs is
// on unless it is set to false, which check refuses.
func loadSettings(lookup func(string) (string, bool)) (settings, error) {
	defaults := map[string]string{}
	text, _ := lookup("CHAT_JOURNAL")
	if on, err := strconv.ParseBool(text); err == nil && on {
		defaults["CHAT_FANOUT_CALLS"] = "256"       // most copies are plain writes, which wait more than they work
		defaults["CHAT_FIX_BLOCKED_TICKS"] = "true" // not needed, but no tick is false with both
		defaults["CHAT_FIX_EXPIRED_TICKS"] = "true"
		for _, need := range journalNeeds {
			defaults[need.name] = "true"
		}
	}
	var s settings
	err := config.LoadFrom(func(name string) (string, bool) {
		if text, ok := lookup(name); text != "" {
			return text, ok
		}
		text, ok := defaults[name]
		return text, ok
	}, &s)
	if err != nil {
		return settings{}, err
	}
	if err := s.check(); err != nil {
		return settings{}, fmt.Errorf("config:\n%w", err)
	}
	return s, nil
}

func (s splitSettings) actors() userlog.Split {
	return userlog.Split{Read: s.Read, Receipts: s.Receipts, Tasks: s.Tasks, Progress: s.Progress, Journal: s.Journal}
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
		{"CHAT_ACK_BATCH_COUNT", s.AckBatch.Count > 0},
		{"CHAT_ACK_BATCH_DELAY", s.AckBatch.Delay > 0},
		{"CHAT_ACK_BATCH_BYTES", s.AckBatch.Bytes > 0},
		{"CHAT_ACK_BATCH_WRITES", s.AckBatch.Writes > 0},
	} {
		if !c.ok {
			problems = append(problems, fmt.Errorf("%s: must be more than 0", c.name))
		}
	}
	if s.BalanceAfter < 0 {
		problems = append(problems, errors.New("CHAT_BALANCE_AFTER: must not be negative"))
	}
	if s.Split != (splitSettings{}) && !s.Split.Read {
		problems = append(problems, errors.New("CHAT_SPLIT_READ: must be on with any other CHAT_SPLIT setting"))
	}
	if s.Split.Journal {
		var off []string
		for _, need := range journalNeeds {
			if !need.on(s) {
				off = append(off, need.name)
			}
		}
		if len(off) > 0 {
			problems = append(problems, fmt.Errorf("CHAT_JOURNAL: needs %s, which must not be false", strings.Join(off, ", ")))
		}
	}
	if s.AckBatch.On {
		if !s.Split.Journal {
			problems = append(problems, errors.New("CHAT_ACK_BATCH: works only with CHAT_JOURNAL"))
		}
		if s.AckBatch.Bytes < ackbatch.MinBytes || s.AckBatch.Bytes > ackbatch.MaxBytes {
			problems = append(problems, fmt.Errorf("CHAT_ACK_BATCH_BYTES: must be from %d to %d", ackbatch.MinBytes, ackbatch.MaxBytes))
		}
		// Messages and reads need calls too, also while many acks are saved.
		if s.AckBatch.Writes >= s.CassandraCalls {
			problems = append(problems, errors.New("CHAT_ACK_BATCH_WRITES: must be less than CHAT_CASSANDRA_CALLS"))
		}
	}
	switch s.GroupLog {
	case groupLogOff:
	case groupLogShadow, groupLogFull:
		if !s.Split.Journal {
			problems = append(problems, errors.New("CHAT_GROUP_LOG: works only with CHAT_JOURNAL"))
		}
	default:
		problems = append(problems, fmt.Errorf("CHAT_GROUP_LOG: must be off, shadow or full, not %q", s.GroupLog))
	}
	if s.KeepHistory && !s.Split.Journal {
		problems = append(problems, errors.New("CHAT_KEEP_HISTORY: works only with CHAT_JOURNAL"))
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

func (s *ackBatchSettings) config() ackbatch.Config {
	return ackbatch.Config{Acks: s.Count, Delay: s.Delay, Bytes: s.Bytes, Writes: s.Writes}
}

func (s *settings) actors() actor.Config {
	return actor.Config{Inbox: s.Inbox, Idle: s.Idle, FlushDelay: s.FlushDelay,
		Limits: userlog.Limits{MaxTasks: s.MaxTasks, PushWait: s.PushWait, Split: s.Split.actors(),
			Fixes: userlog.Fixes(s.Fixes), Shared: s.GroupLog == groupLogFull, KeepHistory: s.KeepHistory}}
}

// groupActors are the settings of the actors for the logs of groups.
func (s *settings) groupActors() actor.Config {
	c := s.actors()
	c.Limits.Group, c.Limits.Shared, c.Limits.KeepHistory = true, false, false // they always stay
	return c
}
