package main

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// bookKeeperSettings are for the logs of the shards, see package bkstore.
type bookKeeperSettings struct {
	Bridge    string `env:"BK_BRIDGE"`    // host:port of the program in services/chat/bridge
	Namespace string `env:"BK_NAMESPACE"` // the first part of all paths and labels; another one means other data
	Single    bool   `env:"BK_SINGLE_CHANGES" default:"false"`

	RotateBytes     int64         `env:"BK_ROTATE_BYTES" default:"268435456"`
	RotateEvery     time.Duration `env:"BK_ROTATE_EVERY" default:"1h"`
	CheckpointBytes int64         `env:"BK_CHECKPOINT_BYTES" default:"268435456"`
	CheckpointEvery time.Duration `env:"BK_CHECKPOINT_EVERY" default:"6h"`
	CheckpointRatio float64       `env:"BK_CHECKPOINT_RATIO" default:"0"` // see bkstore.Options
	CopyRate        int64         `env:"BK_COPY_RATE" default:"0"`        // bytes a second
	CopyFollow      float64       `env:"BK_COPY_FOLLOW" default:"0"`      // times the growth of the log; 0: always BK_COPY_RATE
	CheckRate       int64         `env:"BK_CHECK_RATE" default:"16000000"`
	CacheBytes      int64         `env:"BK_CACHE_BYTES" default:"67108864"`
	// IndexDir is a folder in which each server has one with the name of its instance. With it the rows of all shards are on
	// this disk and not in memory. It is a copy that is built again at each start.
	IndexDir        string `env:"BK_INDEX_DIR" default:""`
	IndexCacheBytes int64  `env:"BK_INDEX_CACHE_BYTES" default:"67108864"` // of all shards together
	IndexTableBytes int64  `env:"BK_INDEX_TABLE_BYTES" default:"33554432"` // up to four of them
	InFlight        int    `env:"BK_IN_FLIGHT" default:"32"`               // entries of a range without an answer; fewer make bigger entries
}

type zooKeeperSettings struct {
	Servers []string      `env:"ZOOKEEPER_SERVERS"`
	Timeout time.Duration `env:"ZK_SESSION_TIMEOUT" default:"10s"`
}

// ackBatchSettings are for the acks of all shards of this process together.
type ackBatchSettings struct {
	On     bool          `env:"CHAT_ACK_BATCH" default:"false"`
	Count  int           `env:"CHAT_ACK_BATCH_COUNT" default:"512"`
	Delay  time.Duration `env:"CHAT_ACK_BATCH_DELAY" default:"200ms"`
	Bytes  int64         `env:"CHAT_ACK_BATCH_BYTES" default:"67108864"`
	Writes int           `env:"CHAT_ACK_BATCH_WRITES" default:"64"`
}

// laneSettings are for the calls to other servers, see package lane.
type laneSettings struct {
	On bool `env:"CHAT_LANES" default:"false"`
	// Wait is how long a push, a copy or a tick waits for others to the same server.
	Wait time.Duration `env:"CHAT_LANES_WAIT" default:"5ms"`
}

// namespace is what a name can be that is a part of paths in ZooKeeper and of labels.
var namespace = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// maxLanesWait is far below the time that a call has.
const maxLanesWait = 100 * time.Millisecond

type settings struct {
	config.Common
	RedisTLS   config.RedisTLS
	BookKeeper bookKeeperSettings
	ZooKeeper  zooKeeperSettings

	Advertise     string         `env:"ADVERTISE_ADDR"`
	RedisAddr     string         `env:"REDIS_ADDR"`
	RedisPassword logging.Secret `env:"REDIS_PASSWORD" default:""`
	KafkaBrokers  []string       `env:"KAFKA_BROKERS"`
	UserAddr      string         `env:"USER_ADDR" default:"dns:///user:9090"`
	GroupAddr     string         `env:"GROUP_ADDR" default:"dns:///group:9090"`

	FanoutCalls int `env:"CHAT_FANOUT_CALLS" default:"256"` // they wait more than they work
	EventLanes  int `env:"CHAT_EVENT_LANES" default:"64"`

	Shards     []string      `env:"CHAT_SHARDS" default:"s0,s1"`
	Inbox      int           `env:"CHAT_ACTOR_INBOX" default:"256"`
	Idle       time.Duration `env:"CHAT_ACTOR_IDLE" default:"5m"`
	CacheBytes int64         `env:"CHAT_CACHE_BYTES" default:"134217728"`
	FlushDelay time.Duration `env:"CHAT_FLUSH_DELAY" default:"200ms"`
	PushWait   time.Duration `env:"CHAT_PUSH_WAIT" default:"5s"`
	MaxTasks   int           `env:"CHAT_MAX_TASKS_PER_USER" default:"1000"`
	SweepEvery time.Duration `env:"CHAT_SWEEP_EVERY" default:"60s"`

	BalanceAfter time.Duration `env:"CHAT_BALANCE_AFTER" default:"30s"`

	// PlainProves: a plain write in BookKeeper shows that this server is still the
	// master, so nobody asks ZooKeeper, see actor.Deps.Proves.
	PlainProves bool `env:"CHAT_PLAIN_PROVES" default:"true"`
	// Relay: this server gives copies and ticks to the other logs itself. Kafka gets
	// them only when there are too many.
	Relay bool `env:"CHAT_RELAY" default:"true"`

	AckBatch ackBatchSettings
	Lanes    laneSettings

	// KeepHistory: messages stay for 30 days, also after all devices have them.
	KeepHistory bool `env:"CHAT_KEEP_HISTORY" default:"false"`
}

// What the actors can do in more than one way is done in only one here: everything but
// what a user sends is saved by plain writes, and all rules for correct ticks are on.
var (
	split = userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}
	fixes = userlog.Fixes{TickIDs: true, LinkedWebsite: true, CopyOrder: true, ConfirmSkips: true, BlockedTicks: true, ExpiredTicks: true}
)

// loadSettings reads and checks the settings.
func loadSettings(lookup func(string) (string, bool)) (settings, error) {
	var s settings
	if err := config.LoadFrom(lookup, &s); err != nil {
		return settings{}, err
	}
	if err := s.check(); err != nil {
		return settings{}, fmt.Errorf("config:\n%w", err)
	}
	return s, nil
}

func (s *settings) check() error {
	var problems []error
	for _, c := range []struct {
		name string
		ok   bool
	}{
		{"BK_ROTATE_BYTES", s.BookKeeper.RotateBytes > 0},
		{"BK_IN_FLIGHT", s.BookKeeper.InFlight > 0},
		{"BK_CHECKPOINT_RATIO", s.BookKeeper.CheckpointRatio >= 0},
		{"BK_COPY_RATE", s.BookKeeper.CopyRate >= 0},
		// Below 1 the log grows faster than the checkpoint that should replace it.
		{"BK_COPY_FOLLOW", s.BookKeeper.CopyFollow == 0 || s.BookKeeper.CopyFollow >= 1},
		{"BK_CHECK_RATE", s.BookKeeper.CheckRate >= 0},
		{"BK_ROTATE_EVERY", s.BookKeeper.RotateEvery > 0},
		{"BK_CHECKPOINT_BYTES", s.BookKeeper.CheckpointBytes > 0},
		{"BK_CHECKPOINT_EVERY", s.BookKeeper.CheckpointEvery > 0},
		{"BK_CACHE_BYTES", s.BookKeeper.CacheBytes > 0},
		{"BK_INDEX_CACHE_BYTES", s.BookKeeper.IndexCacheBytes > 0},
		{"BK_INDEX_TABLE_BYTES", s.BookKeeper.IndexTableBytes > 0},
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
	if s.BookKeeper.IndexDir != "" && !filepath.IsLocal(s.Instance) {
		problems = append(problems, errors.New("BK_INDEX_DIR: the name of the instance is not the name of a folder"))
	}
	if s.Lanes.Wait < 0 || s.Lanes.Wait > maxLanesWait {
		problems = append(problems, fmt.Errorf("CHAT_LANES_WAIT: must be from 0 to %v", maxLanesWait))
	}
	if s.BalanceAfter < 0 {
		problems = append(problems, errors.New("CHAT_BALANCE_AFTER: must not be negative"))
	}
	if s.AckBatch.On && (s.AckBatch.Bytes < ackbatch.MinBytes || s.AckBatch.Bytes > ackbatch.MaxBytes) {
		problems = append(problems, fmt.Errorf("CHAT_ACK_BATCH_BYTES: must be from %d to %d", ackbatch.MinBytes, ackbatch.MaxBytes))
	}
	problems = append(problems, checkNamespace(s.BookKeeper.Namespace))
	sorted := slices.Sorted(slices.Values(s.Shards))
	if len(slices.Compact(sorted)) != len(s.Shards) || slices.Contains(s.Shards, "") {
		problems = append(problems, errors.New("CHAT_SHARDS: a name is empty or there twice"))
	}
	return errors.Join(problems...)
}

func checkNamespace(name string) error {
	if !namespace.MatchString(name) {
		return errors.New("BK_NAMESPACE: must have only small letters, digits and -, at most 64")
	}
	return nil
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
		Limits: userlog.Limits{MaxTasks: s.MaxTasks, PushWait: s.PushWait, Split: split, Fixes: fixes, KeepHistory: s.KeepHistory}}
}
