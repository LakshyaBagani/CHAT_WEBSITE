package main

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

func TestSettings(t *testing.T) {
	t.Parallel()
	required := map[string]string{
		"APP_ENV": "dev", "SERVICE_NAME": "chat", "INSTANCE_ID": "chat-1", "ADVERTISE_ADDR": "chat-1:9090",
		"CASSANDRA_HOSTS": "a:9042,b:9042", "ZOOKEEPER_SERVERS": "z:2181", "REDIS_ADDR": "r:6379", "KAFKA_BROKERS": "k:9092",
	}
	load := func(name, value string) (settings, error) {
		return loadSettings(func(key string) (string, bool) {
			if key == name {
				return value, true
			}
			v, ok := required[key]
			return v, ok
		})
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

func TestJournalSettings(t *testing.T) {
	t.Parallel()
	load := func(changes map[string]string) (settings, error) {
		env := map[string]string{
			"APP_ENV": "dev", "SERVICE_NAME": "chat", "INSTANCE_ID": "chat-1", "ADVERTISE_ADDR": "chat-1:9090",
			"CASSANDRA_HOSTS": "a:9042", "ZOOKEEPER_SERVERS": "z:2181", "REDIS_ADDR": "r:6379", "KAFKA_BROKERS": "k:9092",
		}
		maps.Copy(env, changes)
		return loadSettings(func(key string) (string, bool) { v, ok := env[key]; return v, ok })
	}
	split := userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}
	fixes := userlog.Fixes{TickIDs: true, LinkedWebsite: true, ConfirmSkips: true, CopyOrder: true, BlockedTicks: true, ExpiredTicks: true}
	needed := fixes
	needed.BlockedTicks, needed.ExpiredTicks = false, false
	for _, tt := range []struct {
		name   string
		env    map[string]string
		split  userlog.Split
		fixes  userlog.Fixes
		fanout int
	}{
		{"off", map[string]string{"CHAT_JOURNAL": "false"}, userlog.Split{}, userlog.Fixes{}, 16},
		{"empty is off", map[string]string{"CHAT_JOURNAL": ""}, userlog.Split{}, userlog.Fixes{}, 16},
		{"on alone", map[string]string{"CHAT_JOURNAL": "true"}, split, fixes, 256},
		{"empty is not false", map[string]string{"CHAT_JOURNAL": "1", "CHAT_SPLIT_TASKS": "", "CHAT_FANOUT_CALLS": ""}, split, fixes, 256},
		{"set by hand", map[string]string{"CHAT_JOURNAL": "true", "CHAT_SPLIT_READ": "true", "CHAT_FIX_BLOCKED_TICKS": "false",
			"CHAT_FIX_EXPIRED_TICKS": "false",
			"CHAT_FANOUT_CALLS":      "8"}, split, needed, 8},
	} {
		s, err := load(tt.env)
		if l := s.actors().Limits; err != nil || l.Split != tt.split || l.Fixes != tt.fixes || s.FanoutCalls != tt.fanout {
			t.Errorf("%s: %+v, %+v, %d calls, %v", tt.name, l.Split, l.Fixes, s.FanoutCalls, err)
		}
	}

	refused := func(env map[string]string, named ...string) {
		t.Helper()
		env["CHAT_JOURNAL"] = "true"
		_, err := load(env)
		if err == nil {
			t.Errorf("%v was accepted", env)
			return
		}
		for _, name := range append(named, "CHAT_JOURNAL") {
			if !strings.Contains(err.Error(), name) {
				t.Errorf("%v: %v does not name %s", env, err, name)
			}
		}
	}
	all := map[string]string{}
	var names []string
	for _, name := range []string{"CHAT_SPLIT_READ", "CHAT_SPLIT_RECEIPTS", "CHAT_SPLIT_TASKS", "CHAT_SPLIT_PROGRESS",
		"CHAT_FIX_TICK_IDS", "CHAT_FIX_LINKED_WEBSITE", "CHAT_FIX_CONFIRM_SKIPS", "CHAT_FIX_COPY_ORDER"} {
		refused(map[string]string{name: "false"}, name)
		all[name] = "false"
		names = append(names, name)
	}
	refused(all, names...)
	if _, err := load(map[string]string{"CHAT_JOURNAL": "perhaps"}); err == nil || !strings.Contains(err.Error(), "CHAT_JOURNAL") {
		t.Errorf("a wrong value: %v", err)
	}
}

func TestAckBatchSettings(t *testing.T) {
	t.Parallel()
	load := func(changes ...string) (settings, error) {
		env := map[string]string{
			"APP_ENV": "dev", "SERVICE_NAME": "chat", "INSTANCE_ID": "chat-1", "ADVERTISE_ADDR": "chat-1:9090",
			"CASSANDRA_HOSTS": "a:9042", "ZOOKEEPER_SERVERS": "z:2181", "REDIS_ADDR": "r:6379", "KAFKA_BROKERS": "k:9092",
		}
		for i := 0; i < len(changes); i += 2 {
			env[changes[i]] = changes[i+1]
		}
		return loadSettings(func(key string) (string, bool) { v, ok := env[key]; return v, ok })
	}
	usual := ackbatch.Config{Acks: 512, Delay: 200 * time.Millisecond, Bytes: 64 << 20, Writes: 64}
	if s, err := load(); err != nil || s.AckBatch.On || s.AckBatch.config() != usual {
		t.Errorf("defaults %+v, %v", s.AckBatch, err)
	}
	if s, err := load("CHAT_JOURNAL", "true"); err != nil || s.AckBatch.On {
		t.Errorf("the journal alone: %+v, %v", s.AckBatch, err)
	}
	if s, err := load("CHAT_JOURNAL", "true", "CHAT_ACK_BATCH", "true"); err != nil || !s.AckBatch.On {
		t.Errorf("both: %+v, %v", s.AckBatch, err)
	}
	if _, err := load("CHAT_CASSANDRA_CALLS", "8"); err != nil {
		t.Errorf("few calls, and no batches: %v", err)
	}
	for _, tt := range []struct {
		names string // that the error has
		env   []string
	}{
		{"CHAT_ACK_BATCH CHAT_JOURNAL", []string{"CHAT_ACK_BATCH", "true"}},
		{"CHAT_ACK_BATCH_COUNT", []string{"CHAT_ACK_BATCH_COUNT", "0"}},
		{"CHAT_ACK_BATCH_DELAY", []string{"CHAT_ACK_BATCH_DELAY", "-200ms"}},
		{"CHAT_ACK_BATCH_BYTES", []string{"CHAT_ACK_BATCH_BYTES", "0"}},
		{"CHAT_ACK_BATCH_WRITES", []string{"CHAT_ACK_BATCH_WRITES", "0"}},
		{"CHAT_ACK_BATCH_BYTES", []string{"CHAT_JOURNAL", "true", "CHAT_ACK_BATCH", "true", "CHAT_ACK_BATCH_BYTES", "1000"}},
		{"CHAT_ACK_BATCH_WRITES", []string{"CHAT_JOURNAL", "true", "CHAT_ACK_BATCH", "true", "CHAT_CASSANDRA_CALLS", "64"}},
	} {
		_, err := load(tt.env...)
		for _, name := range strings.Fields(tt.names) {
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("%v: %v does not name %s", tt.env, err, name)
			}
		}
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

func TestGroupLogSettings(t *testing.T) {
	t.Parallel()
	load := func(changes map[string]string) (settings, error) {
		env := map[string]string{
			"APP_ENV": "dev", "SERVICE_NAME": "chat", "INSTANCE_ID": "chat-1", "ADVERTISE_ADDR": "chat-1:9090",
			"CASSANDRA_HOSTS": "a:9042", "ZOOKEEPER_SERVERS": "z:2181", "REDIS_ADDR": "r:6379", "KAFKA_BROKERS": "k:9092",
		}
		maps.Copy(env, changes)
		return loadSettings(func(key string) (string, bool) { v, ok := env[key]; return v, ok })
	}
	for _, tt := range []struct {
		log, history string
		shared, kept bool
	}{
		{"", "", false, false}, {"off", "false", false, false}, {"shadow", "", false, false}, {"full", "", true, false}, {"full", "true", true, true}, {"off", "true", false, true},
	} {
		s, err := load(map[string]string{"CHAT_JOURNAL": "true", "CHAT_GROUP_LOG": tt.log, "CHAT_KEEP_HISTORY": tt.history})
		if l := s.actors().Limits; err != nil || l.Group || l.Shared != tt.shared || l.KeepHistory != tt.kept {
			t.Errorf("%+v: %+v, %v", tt, l, err)
		}
		if l := s.groupActors().Limits; !l.Group || l.Shared || l.KeepHistory {
			t.Errorf("%+v: the logs of groups: %+v", tt, l)
		}
	}
	if s, err := load(nil); err != nil || s.GroupLog != groupLogOff || s.KeepHistory {
		t.Errorf("defaults: %q, %t, %v", s.GroupLog, s.KeepHistory, err)
	}
	for name, env := range map[string]map[string]string{
		"CHAT_GROUP_LOG":    {"CHAT_GROUP_LOG": "full"},
		"CHAT_KEEP_HISTORY": {"CHAT_KEEP_HISTORY": "true"},
		"must be off":       {"CHAT_JOURNAL": "true", "CHAT_GROUP_LOG": "on"},
	} {
		if _, err := load(env); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%v: %v", env, err)
		}
	}
}
