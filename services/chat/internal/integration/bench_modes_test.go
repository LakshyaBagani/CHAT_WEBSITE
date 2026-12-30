//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"
	"github.com/twmb/franz-go/pkg/kadm"
)

// mode is one way of saving that is compared.
type mode struct {
	Name   string   `json:"name"`
	Binary string   `json:"binary"` // of Chat; empty: built from this tree
	Env    []string `json:"env"`
	Writes int      `json:"writes"` // concurrent_writes of Cassandra; 0: 32, its default
}

// same is what all modes have in common. An actor lives as long as in
// production, so nobody is loaded again in the middle of a load.
var same = []string{"CHAT_ACTOR_IDLE=5m", "CHAT_SWEEP_EVERY=60s", "CHAT_PUSH_WAIT=5s", "CHAT_BALANCE_AFTER=30s", "ZK_SESSION_TIMEOUT=10s"}

// Each of these has all settings of the one before it. The fixes are those that
// the journal needs or turns on. The journal also sets CHAT_FANOUT_CALLS to 256 (16
// without it), so what it does alone is the difference between G and F.
var (
	split    = []string{"CHAT_SPLIT_READ=true", "CHAT_SPLIT_RECEIPTS=true", "CHAT_SPLIT_TASKS=true", "CHAT_SPLIT_PROGRESS=true"}
	repaired = slices.Concat(split, []string{"CHAT_FIX_TICK_IDS=true", "CHAT_FIX_LINKED_WEBSITE=true", "CHAT_FIX_CONFIRM_SKIPS=true", "CHAT_FIX_COPY_ORDER=true",
		"CHAT_FIX_BLOCKED_TICKS=true"})
	journal = slices.Concat(repaired, []string{"CHAT_JOURNAL=true"})
)

var modes = map[string]mode{
	"A": {Name: "original"},
	"B": {Name: "split tables, first version", Binary: os.Getenv("COMPARE_OLD_CHAT"), Env: split},
	"C": {Name: "split tables, repaired", Env: repaired},
	"D": {Name: "journal, each confirmation saved at once", Env: slices.Concat(journal, []string{"CHAT_FLUSH_DELAY=1ms"})},
	"E": {Name: "journal, confirmations of all users together", Env: slices.Concat(journal, []string{"CHAT_ACK_BATCH=true"})},
	"F": {Name: "journal", Env: journal},
	"G": {Name: "split tables, repaired, with the calls of the journal", Env: slices.Concat(repaired, []string{"CHAT_FANOUT_CALLS=256"})},

	"S": {Name: "journal, and the group log beside the copies", Env: slices.Concat(journal, []string{"CHAT_GROUP_LOG=shadow"})},
	"L": {Name: "journal, and the group log instead of the copies", Env: slices.Concat(journal, []string{"CHAT_GROUP_LOG=full"})},
	"H": {Name: "journal, history kept", Env: slices.Concat(journal, []string{"CHAT_KEEP_HISTORY=true"})},
	"K": {Name: "journal, group log instead of the copies, history kept", Env: slices.Concat(journal, []string{"CHAT_GROUP_LOG=full", "CHAT_KEEP_HISTORY=true"})},

	// Only for the experiment with the write threads.
	"P": {Name: "original, 128 write threads", Writes: 128},
	"Q": {Name: "original, 256 write threads", Writes: 256},
}

// checkModes returns why a round of order cannot run: before the databases
// start, and not after an hour. built is the program of this tree.
func checkModes(ctx context.Context, order, built string) error {
	var problems []error
	for _, letter := range slices.Compact(slices.Sorted(slices.Values(strings.Split(strings.ToUpper(order), "")))) {
		m, ok := modes[letter]
		switch {
		case !ok:
			problems = append(problems, fmt.Errorf("there is no mode %q", letter))
			continue
		case letter == "B" && m.Binary == "":
			problems = append(problems, errors.New("mode B is an older server: set COMPARE_OLD_CHAT to its program"))
			continue
		case m.Binary == "":
			m.Binary = built
		}
		if err := m.check(ctx); err != nil {
			problems = append(problems, fmt.Errorf("mode %s (%s): %w", letter, m.Name, err))
		}
	}
	return errors.Join(problems...)
}

// check asks the program of the mode whether it takes the settings.
func (m mode) check(ctx context.Context) error {
	program, err := os.ReadFile(m.Binary)
	if err != nil {
		return err
	}
	settings := slices.Concat(same, m.Env)
	for _, s := range settings { // the program says nothing about a name that it does not know
		name, _, _ := strings.Cut(s, "=")
		if !strings.Contains(string(program), `env:"`+name+`"`) {
			return fmt.Errorf("its program does not know %s", name)
		}
	}
	// One setting is wrong on purpose. So the program only checks its settings
	// and ends, and it must complain about nothing else.
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, m.Binary)
	cmd.Env = slices.Concat([]string{"APP_ENV=dev", "SERVICE_NAME=chat", "INSTANCE_ID=check", "ADVERTISE_ADDR=nobody:1", "CASSANDRA_HOSTS=nobody:1",
		"ZOOKEEPER_SERVERS=nobody:1", "REDIS_ADDR=nobody:1", "KAFKA_BROKERS=nobody:1"}, settings, []string{"CHAT_SHARDS=twice,twice"})
	out, err := cmd.CombinedOutput()
	if err == nil {
		return errors.New("its program takes a wrong CHAT_SHARDS")
	}
	asked := false
	for line := range strings.Lines(string(out)) {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "CHAT_SHARDS:") {
			asked = true
		} else if line != "config:" {
			return fmt.Errorf("its program refuses the settings: %s", out)
		}
	}
	if !asked {
		return fmt.Errorf("its program did not check the settings: %w: %s", err, out)
	}
	return nil
}

func buildChat(t *testing.T) string {
	path := filepath.Join(t.TempDir(), "chat")
	if out, err := exec.Command("go", "build", "-o", path, "../../cmd/chat").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return path
}

// TestModes needs no servers.
func TestModes(t *testing.T) {
	built := buildChat(t)
	if err := checkModes(t.Context(), "ACcaGPQSLHK", built); err != nil {
		t.Error(err)
	}
	if err := checkModes(t.Context(), "AX", built); err == nil {
		t.Error("an unknown mode was taken")
	}
	for name, env := range map[string][]string{
		"an unknown name":       {"CHAT_THAT_NOBODY_KNOWS=true"},
		"a wrong value":         {"CHAT_FLUSH_DELAY=soon"},
		"a refused combination": {"CHAT_SPLIT_TASKS=true"},
	} {
		err := mode{Binary: built, Env: env}.check(t.Context())
		if err == nil {
			t.Errorf("%s was taken", name)
		}
		t.Log(name, "gives:", err)
	}
}

// change stops all servers and starts them in another mode. In between nothing
// of the last round stays that a server would work on: its people are gone, and
// a server of another mode may not understand their work.
func (c *cluster) change(t *testing.T, m mode, env []string, binary string) {
	for _, s := range c.servers {
		s.signal(syscall.SIGTERM)
	}
	for _, s := range c.servers {
		if err := s.wait(); err != nil {
			t.Errorf("%s: %v", s.name, err)
		}
	}
	c.binary, c.env = binary, slices.Concat(env, same, m.Env)
	if m.Binary != "" {
		c.binary = m.Binary
		c.run("migrate") // it has tables of its own beside those of today
	}
	c.empty(t.Context(), "task_hints", "plain_tasks")
	c.skipRecords(t)
	c.bareNumber(t)
	for _, s := range c.servers {
		c.start(s)
	}
	c.waitForMasters()
	time.Sleep(2 * time.Second)
}

func (c *cluster) empty(ctx context.Context, tables ...string) {
	for _, table := range tables {
		check(c.t, c.awake(ctx).Query("TRUNCATE "+keyspace+"."+table).ExecContext(ctx))
	}
}

// skipRecords moves Chat's groups to the end of all topics. Kafka takes this
// only while no server is in the group.
func (c *cluster) skipRecords(t *testing.T) {
	admin := kadm.NewClient(c.kafka)
	groups, err := admin.Lag(t.Context())
	check(t, err)
	for _, g := range groups {
		if !strings.Contains(g.Group, "chat") {
			continue
		}
		ends := kadm.Offsets{}
		for _, l := range g.Lag.Sorted() {
			if l.End.Err == nil && l.End.Offset >= 0 {
				ends.AddOffset(l.Topic, l.Partition, l.End.Offset, -1)
			}
		}
		if len(ends) == 0 {
			continue
		}
		if n := g.Lag.Total(); n > 0 {
			t.Logf("%s: %d records of the last round are skipped", g.Group, n)
		}
		check(t, admin.CommitAllOffsets(t.Context(), g.Group, ends))
	}
}

// bareNumber leaves only the number in the node that counts the masters. A newer
// server may write more there, and then an older one never becomes master.
func (c *cluster) bareNumber(t *testing.T) {
	conn, _, err := zk.Connect([]string{c.zooKeeper}, 10*time.Second, zk.WithLogger(log.New(io.Discard, "", 0)))
	check(t, err)
	defer conn.Close()
	const path = "/chat/epoch"
	data, stat, err := conn.Get(path)
	check(t, err)
	if number, _, more := strings.Cut(string(data), " "); more {
		_, err = conn.Set(path, []byte(number), stat.Version)
		check(t, err)
	}
}
