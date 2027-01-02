package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// load reads the settings that are needed and these changes, which are names and values.
func load(changes ...string) (settings, error) {
	env := map[string]string{
		"APP_ENV": "dev", "SERVICE_NAME": "chat", "INSTANCE_ID": "chat-1", "ADVERTISE_ADDR": "chat-1:9090",
		"BK_BRIDGE": "b:9500", "BK_NAMESPACE": "chat", "ZOOKEEPER_SERVERS": "z:2181", "REDIS_ADDR": "r:6379", "KAFKA_BROKERS": "k:9092",
	}
	for i := 0; i < len(changes); i += 2 {
		env[changes[i]] = changes[i+1]
	}
	return loadSettings(func(name string) (string, bool) { v, ok := env[name]; return v, ok })
}

func TestDefaults(t *testing.T) {
	t.Parallel()
	s, err := load()
	if err != nil {
		t.Fatal(err)
	}
	a := s.actors()
	if !slices.Equal(s.shards(), []shardroute.ShardID{"s0", "s1"}) || s.ZooKeeper.Timeout != 10*time.Second ||
		a.Inbox != 256 || a.Idle != 5*time.Minute || a.FlushDelay != 200*time.Millisecond || a.Limits.MaxTasks != 1000 ||
		a.Limits.PushWait != 5*time.Second || s.CacheBytes != 128<<20 || s.SweepEvery != time.Minute ||
		s.BalanceAfter != 30*time.Second || s.FanoutCalls != 256 || s.EventLanes != 64 {
		t.Errorf("%+v", s)
	}
	if want := (bookKeeperSettings{Bridge: "b:9500", Namespace: "chat", RotateBytes: 256 << 20, RotateEvery: time.Hour,
		CheckpointBytes: 256 << 20, CheckpointEvery: 6 * time.Hour, CheckRate: 16_000_000, CacheBytes: 64 << 20,
		IndexCacheBytes: 64 << 20, IndexTableBytes: 32 << 20, InFlight: 32}); s.BookKeeper != want {
		t.Errorf("BookKeeper %+v, want %+v", s.BookKeeper, want)
	}
	// Anything else would save less, or show false ticks.
	if l := a.Limits; l.Split != (userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}) ||
		l.Fixes != (userlog.Fixes{TickIDs: true, LinkedWebsite: true, CopyOrder: true, ConfirmSkips: true, BlockedTicks: true, ExpiredTicks: true}) {
		t.Errorf("limits %+v", l)
	}
	if a.Limits.KeepHistory || !s.Relay || !s.PlainProves || s.Lanes.On || s.Lanes.Wait != 5*time.Millisecond || s.AckBatch.On ||
		s.AckBatch.config() != (ackbatch.Config{Acks: 512, Delay: 200 * time.Millisecond, Bytes: 64 << 20, Writes: 64}) {
		t.Errorf("history %t, relay %t, proves %t, lanes %+v, acks %+v", a.Limits.KeepHistory, s.Relay, s.PlainProves, s.Lanes, s.AckBatch)
	}
}

func TestSettingsThatAreTaken(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		env []string
		is  func(settings) bool
	}{
		"history":          {[]string{"CHAT_KEEP_HISTORY", "true"}, func(s settings) bool { return s.actors().Limits.KeepHistory }},
		"no balancing":     {[]string{"CHAT_BALANCE_AFTER", "0s"}, func(s settings) bool { return s.BalanceAfter == 0 }},
		"few calls":        {[]string{"CHAT_FANOUT_CALLS", "8"}, func(s settings) bool { return s.FanoutCalls == 8 }},
		"acks together":    {[]string{"CHAT_ACK_BATCH", "true"}, func(s settings) bool { return s.AckBatch.On }},
		"no relay":         {[]string{"CHAT_RELAY", "false"}, func(s settings) bool { return !s.Relay }},
		"ask ZooKeeper":    {[]string{"CHAT_PLAIN_PROVES", "false"}, func(s settings) bool { return !s.PlainProves }},
		"lanes, no wait":   {[]string{"CHAT_LANES", "true", "CHAT_LANES_WAIT", "0s"}, func(s settings) bool { return s.Lanes.On && s.Lanes.Wait == 0 }},
		"the longest":      {[]string{"CHAT_LANES_WAIT", "100ms"}, func(s settings) bool { return s.Lanes.Wait == maxLanesWait }},
		"a run of a test":  {[]string{"BK_NAMESPACE", "bkexp-live-1"}, func(s settings) bool { return s.BookKeeper.Namespace == "bkexp-live-1" }},
		"even checkpoints": {[]string{"BK_COPY_FOLLOW", "1.25"}, func(s settings) bool { return s.BookKeeper.CopyFollow == 1.25 }},
		"index":            {[]string{"BK_INDEX_DIR", "/index"}, func(s settings) bool { return s.BookKeeper.IndexDir == "/index" }},
	} {
		if s, err := load(tt.env...); err != nil || !tt.is(s) {
			t.Errorf("%s: %+v, %v", name, s, err)
		}
	}
}

func TestSettingsThatAreRefused(t *testing.T) {
	t.Parallel()
	for name, values := range map[string][]string{
		"CHAT_SHARDS":             {"s0,s0"},
		"CHAT_ACTOR_INBOX":        {"0"},
		"CHAT_ACTOR_IDLE":         {"-1s"},
		"CHAT_CACHE_BYTES":        {"0"},
		"CHAT_FLUSH_DELAY":        {"0s"},
		"CHAT_PUSH_WAIT":          {"0s"},
		"CHAT_MAX_TASKS_PER_USER": {"0"},
		"CHAT_SWEEP_EVERY":        {"0s"},
		"ZK_SESSION_TIMEOUT":      {"0s"},
		"CHAT_BALANCE_AFTER":      {"-1s"},
		"CHAT_FANOUT_CALLS":       {"0"},
		"CHAT_EVENT_LANES":        {"0"},
		"CHAT_KEEP_HISTORY":       {"perhaps"},
		"CHAT_ACK_BATCH_COUNT":    {"0"},
		"CHAT_ACK_BATCH_DELAY":    {"-200ms"},
		"CHAT_ACK_BATCH_BYTES":    {"0"},
		"CHAT_ACK_BATCH_WRITES":   {"0"},
		"CHAT_LANES_WAIT":         {"-1ms", "101ms"},
		"BK_ROTATE_BYTES":         {"0"},
		"BK_ROTATE_EVERY":         {"0s"},
		"BK_CHECKPOINT_BYTES":     {"0"},
		"BK_CHECKPOINT_EVERY":     {"0s"},
		"BK_CHECKPOINT_RATIO":     {"-1"},
		"BK_COPY_RATE":            {"-1"},
		"BK_COPY_FOLLOW":          {"-1", "0.9"},
		"BK_CHECK_RATE":           {"-1"},
		"BK_CACHE_BYTES":          {"0"},
		"BK_INDEX_CACHE_BYTES":    {"0"},
		"BK_INDEX_TABLE_BYTES":    {"0"},
		"BK_IN_FLIGHT":            {"0"},
		"BK_BRIDGE":               {""},
		"BK_NAMESPACE":            {"", "a/b", "Chat", "-chat", "chat space", strings.Repeat("a", 65)},
	} {
		for _, value := range values {
			if _, err := load(name, value); err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("%s=%q: %v", name, value, err)
			}
		}
	}
	for name, env := range map[string][]string{
		"CHAT_ACK_BATCH_BYTES": {"CHAT_ACK_BATCH", "true", "CHAT_ACK_BATCH_BYTES", "1000"},
		"BK_INDEX_DIR":         {"BK_INDEX_DIR", "/index", "INSTANCE_ID", "../chat-1"},
	} {
		if _, err := load(env...); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%v: %v", env, err)
		}
	}
}

// The users of a shard are in the ledgers of that shard, and nothing moves them.
func TestTheRingIsMadeOnce(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"ring", "add", "s2"}, {"ring", "remove", "s0"}, {"ring", "init"}, {"migrate"}} {
		if run, err := command(args); err == nil || run != nil {
			t.Errorf("%v is accepted", args)
		}
	}
	for _, args := range [][]string{nil, {"ring", "init", "s0", "s1"}} {
		if run, err := command(args); err != nil || run == nil {
			t.Errorf("%v: %v", args, err)
		}
	}
}
