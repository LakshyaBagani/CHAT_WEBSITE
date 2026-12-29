package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/config"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

func TestSettings(t *testing.T) {
	t.Parallel()
	required := map[string]string{
		"APP_ENV": "dev", "SERVICE_NAME": "chat", "INSTANCE_ID": "chat-1", "ADVERTISE_ADDR": "chat-1:9090",
		"CASSANDRA_HOSTS": "a:9042,b:9042", "ZOOKEEPER_SERVERS": "z:2181", "REDIS_ADDR": "r:6379", "KAFKA_BROKERS": "k:9092",
	}
	load := func(name, value string) (settings, error) {
		var s settings
		err := config.LoadFrom(func(key string) (string, bool) {
			if key == name {
				return value, true
			}
			v, ok := required[key]
			return v, ok
		}, &s)
		if err == nil {
			err = s.check()
		}
		return s, err
	}
	s, err := load("", "")
	if err != nil {
		t.Fatal(err)
	}
	a := s.actors()
	if !slices.Equal(s.shards(), []shardroute.ShardID{"s0", "s1"}) || len(s.Cassandra.Hosts) != 2 || s.ZooKeeper.Timeout != 10*time.Second ||
		a.Inbox != 256 || a.Idle != 5*time.Minute || a.FlushDelay != 200*time.Millisecond || a.Limits.MaxTasks != 1000 ||
		a.Limits.PushWait != 5*time.Second || s.CacheBytes != 128<<20 || s.SweepEvery != time.Minute ||
		s.BalanceAfter != 30*time.Second || s.CassandraCalls != 128 || s.FanoutCalls != 16 || s.EventLanes != 64 {
		t.Errorf("defaults %+v", s)
	}
	for name, value := range map[string]string{
		"CHAT_SHARDS": "s0,s0", "CHAT_ACTOR_INBOX": "0", "CHAT_ACTOR_IDLE": "-1s", "CHAT_CACHE_BYTES": "0", "CHAT_FLUSH_DELAY": "0s",
		"CHAT_PUSH_WAIT": "0s", "CHAT_MAX_TASKS_PER_USER": "0", "CHAT_SWEEP_EVERY": "0s", "ZK_SESSION_TIMEOUT": "0s",
		"CHAT_BALANCE_AFTER": "-1s", "CHAT_CASSANDRA_CALLS": "0", "CHAT_FANOUT_CALLS": "0", "CHAT_EVENT_LANES": "0",
	} {
		if _, err := load(name, value); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s=%s: %v", name, value, err)
		}
	}
	if a.Limits.Split != (userlog.Split{}) {
		t.Errorf("new storage paths are on by default: %+v", a.Limits.Split)
	}
	for _, name := range []string{"CHAT_SPLIT_RECEIPTS", "CHAT_SPLIT_TASKS", "CHAT_SPLIT_PROGRESS"} {
		if _, err := load(name, "true"); err == nil || !strings.Contains(err.Error(), "CHAT_SPLIT_READ") {
			t.Errorf("%s without CHAT_SPLIT_READ: %v", name, err)
		}
	}
	if s, err := load("CHAT_SPLIT_READ", "true"); err != nil || s.actors().Limits.Split != (userlog.Split{Read: true}) {
		t.Errorf("reading: %+v, %v", s.Split, err)
	}
	if s, err := load("CHAT_BALANCE_AFTER", "0s"); err != nil || s.BalanceAfter != 0 {
		t.Errorf("no balancing: %v, %v", s.BalanceAfter, err)
	}
}

func TestRingChanges(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		shards []shardroute.ShardID
		action string
		shard  shardroute.ShardID
		want   []shardroute.ShardID // nil: an error
	}{
		{[]shardroute.ShardID{"s0"}, "add", "s1", []shardroute.ShardID{"s0", "s1"}},
		{[]shardroute.ShardID{"s0"}, "add", "s0", nil},
		{[]shardroute.ShardID{"s0", "s1"}, "remove", "s0", []shardroute.ShardID{"s1"}},
		{[]shardroute.ShardID{"s0", "s1"}, "remove", "s2", nil},
		{[]shardroute.ShardID{"s0"}, "remove", "s0", nil},
	} {
		got, err := withChange(tt.shards, tt.action, tt.shard)
		if !slices.Equal(got, tt.want) || (err == nil) != (tt.want != nil) {
			t.Errorf("%s %s to %v: %v, %v", tt.action, tt.shard, tt.shards, got, err)
		}
	}
}
