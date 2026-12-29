//go:build integration

package integration

import (
	"context"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// These parts of testChat run only with the journal.

// markRead says that this device has shown a message and all before it.
func (d *device) markRead(m *chatv1.Message) error {
	_, err := call(d.c, d.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.MarkReadResponse, error) {
		return chat.MarkRead(ctx, &chatv1.MarkReadRequest{UserId: d.user, DeviceId: d.id, Chat: m.Chat,
			Read: []*chatv1.ReadUpTo{{SenderId: m.SenderId, UpTo: &commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId}}}})
	})
	return err
}

// last returns the newest message that this device has for which want is true.
func (d *device) last(want func(*chatv1.Message) bool) *chatv1.Message {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, e := range slices.Backward(d.log) {
		if m := e.GetMessage(); m != nil && m.SenderId != d.user && want(m) {
			return m
		}
	}
	return nil
}

// read lets somebody open the chat with the newest message now and then.
func (l *load) read(d *device) {
	for {
		select {
		case <-l.stop:
			return
		case <-time.After(rand.N(600 * time.Millisecond)):
		}
		m := d.last(func(*chatv1.Message) bool { return true })
		if m == nil {
			continue
		}
		if err := d.markRead(m); err != nil {
			d.problem("read: " + err.Error())
		}
		l.reads.Add(1)
	}
}

// checkReads lets everybody read everything, and wants that each sender sees it.
func (l *load) checkReads(t *testing.T) {
	t.Helper()
	type tick struct {
		from       *device
		user, chat string
		id         string
	}
	var ticks []tick
	var all sync.WaitGroup
	for _, from := range l.people {
		for id, chain := range from.chains {
			chat := id
			if chain.chat.Kind == commonv1.ChatKind_CHAT_KIND_DIRECT {
				chat = from.user // what the receiver calls it
			}
			for _, to := range l.people {
				if to == from || chat == id && !slices.Contains(l.members[id], to) || chat != id && to.user != id {
					continue
				}
				m := to.last(func(m *chatv1.Message) bool { return m.SenderId == from.user && m.Chat.Id == chat })
				if m == nil {
					continue // finish has complained
				}
				ticks = append(ticks, tick{from, to.user, id, m.MessageId})
				all.Go(func() {
					if err := to.markRead(m); err != nil {
						t.Errorf("read: %v", err)
					}
				})
			}
		}
	}
	all.Wait()
	missing := 0
	deadline := time.Now().Add(90 * time.Second)
	for _, k := range ticks {
		for k.from.ticked(k.user, k.chat, read) != k.id && time.Now().Before(deadline) {
			time.Sleep(50 * time.Millisecond)
		}
		if k.from.ticked(k.user, k.chat, read) != k.id {
			missing++
		}
	}
	t.Logf("%d blue ticks were checked after %d reads, %d are missing", len(ticks), l.reads.Load(), missing)
	if missing > 0 {
		t.Errorf("%d blue ticks are missing", missing)
	}
}

// total adds up a metric of all servers.
func (c *cluster) total(name, label string) (sum float64) {
	for _, s := range c.servers {
		sum += max(0, c.metric(s, name, label))
	}
	return sum
}

// conditionalWrites is how many Cassandra has done: batches and claims, also those
// that it refused, and those of servers that are gone.
func (c *cluster) conditionalWrites(t *testing.T) (n float64) {
	t.Helper()
	nodes := []string{c.cassandraAddr}
	if len(c.cassandra) > 0 {
		nodes = nil
		for _, node := range c.cassandra {
			nodes = append(nodes, node.Addr)
		}
	}
	for _, addr := range nodes {
		for _, b := range beans(t, addr, "org.apache.cassandra.metrics:type=ClientRequest,scope=CASWrite,name=Latency") {
			n += b.Count
		}
	}
	return n
}

// testConditionalWrites counts them while everybody writes, reads and confirms.
func testConditionalWrites(t *testing.T, c *cluster) {
	l := startLoad(t, c, 24, 4)
	time.Sleep(5 * time.Second) // new users and devices need some of their own
	messages, heavy, plain := l.sends.Load(), c.conditionalWrites(t), c.total("chat_plain_write_total", "")
	time.Sleep(20 * time.Second)
	n := float64(l.sends.Load() - messages)
	heavy, plain = c.conditionalWrites(t)-heavy, c.total("chat_plain_write_total", "")-plain
	t.Logf("%.0f messages: %.3f conditional writes and %.2f plain ones for each", n, heavy/n, plain/n)
	if n < 100 || heavy > 1.05*n || heavy < n/2 {
		t.Errorf("%.0f conditional writes for %.0f messages", heavy, n)
	}
	l.finish(t)
}

// sentToGroups returns what everybody has sent to the groups and has an answer for.
func (l *load) sentToGroups() map[*device]map[string][]string {
	all := map[*device]map[string][]string{}
	for _, d := range l.people {
		all[d] = map[string][]string{}
		for _, chat := range l.groups {
			if !slices.Contains(l.members[chat.Id], d) {
				continue
			}
			chain := d.chain(chat)
			chain.mu.Lock() // so nothing is on its way
			all[d][chat.Id] = slices.Clone(chain.ids)
			chain.mu.Unlock()
		}
	}
	return all
}

// testMinuteWithoutKafka stops Kafka during the traffic of groups. The servers
// bring the copies to each other themselves.
func testMinuteWithoutKafka(t *testing.T, c *cluster) {
	l := startTraffic(t, c, 12, 4, 1)
	time.Sleep(2 * time.Second)
	brokers := strings.Split(c.brokers, ",")
	for _, addr := range brokers {
		container(t, "pause", addr)
	}
	start, direct := time.Now(), c.total("chat_direct_tasks_total", "")
	time.Sleep(20 * time.Second)
	sent := l.sentToGroups()
	messages, late := 0, 0
	for from, chats := range sent {
		for chat, ids := range chats {
			messages += len(ids)
			for _, to := range l.members[chat] {
				if to == from || len(ids) == 0 {
					continue
				}
				for !has(to, ids[len(ids)-1]) && time.Since(start) < 55*time.Second {
					time.Sleep(50 * time.Millisecond)
				}
				if !has(to, ids[len(ids)-1]) {
					late++
				}
			}
		}
	}
	t.Logf("without Kafka %d messages of groups were everywhere %v after the last one, %.0f copies and ticks went directly",
		messages, (time.Since(start) - 20*time.Second).Round(time.Millisecond), c.total("chat_direct_tasks_total", "")-direct)
	if late > 0 {
		t.Errorf("without Kafka, %d members do not have a message of the first 20 s", late)
	}
	time.Sleep(time.Until(start.Add(time.Minute)))
	for _, addr := range brokers {
		container(t, "unpause", addr)
	}
	l.finish(t)
}

// testZooKeeperAway stops ZooKeeper for 15 s. Until a server notices it, single
// ticks go on and copies wait. Then it stops all work, because it cannot know
// whether there is another master.
func testZooKeeperAway(t *testing.T, c *cluster) {
	l := startTraffic(t, c, 12, 4, 2)
	alice, bob := c.user(t), c.user(t)
	chat := c.team(t, alice, bob)
	first := alice.mustSend(chat, text())
	eventually(t, "the first message", func() bool { return has(bob, first) })
	time.Sleep(2 * time.Second)
	container(t, "pause", c.zooKeeper)
	start := time.Now()
	id := alice.mustSend(chat, text())
	took := time.Since(start)
	time.Sleep(time.Until(start.Add(5 * time.Second)))
	before := l.sends.Load()
	time.Sleep(time.Until(start.Add(15 * time.Second)))
	stopped, early := l.sends.Load()-before, has(bob, id)
	container(t, "unpause", c.zooKeeper)
	t.Logf("the single tick of a group message needed %v; %d messages were confirmed from second 5 to 15", took.Round(time.Millisecond), stopped)
	if took > 3*time.Second {
		t.Error("the single tick waited for ZooKeeper")
	}
	if early {
		t.Error("a copy arrived that ZooKeeper had not confirmed")
	}
	if stopped > 0 {
		t.Errorf("%d messages were confirmed by servers without ZooKeeper", stopped)
	}
	testkit.Eventually(t, 40*time.Second, "the copy after new masters are there", func() bool { return has(bob, id) })
	l.finish(t)
	if err := bob.healthy(); err != nil {
		t.Error(err)
	}
}

// testKilledServer kills the same server ten times during the traffic of groups.
func testKilledServer(t *testing.T, c *cluster) {
	l := startTraffic(t, c, 24, 6, 1)
	victim := c.servers[rand.N(len(c.servers))]
	for range 10 {
		time.Sleep(time.Second + rand.N(3*time.Second))
		victim.signal(syscall.SIGKILL)
		_ = victim.wait() // "killed"
		time.Sleep(rand.N(2 * time.Second))
		c.start(victim)
	}
	c.waitForMasters()
	l.finish(t)
}

// testNothingIsLeft looks at the tables of all users after everything else. All
// devices are away by then.
func testNothingIsLeft(t *testing.T, c *cluster) {
	var problems []string
	finishedTicks, tasks, hints := 0, 0, 0
	// Hints go when an actor stops, which is after 5 minutes without work.
	for deadline := time.Now().Add(8 * time.Minute); ; time.Sleep(5 * time.Second) {
		problems = nil
		finishedTicks, tasks = c.plainTasks(t, func(problem string) { problems = append(problems, problem) })
		check(t, c.db.Query(`SELECT COUNT(*) FROM `+keyspace+`.task_hints`).ScanContext(t.Context(), &hints))
		if len(problems) == 0 && hints == 0 || time.Now().After(deadline) {
			break
		}
	}
	t.Logf("%d rows are in plain_tasks, %d of them are ticks that are finished; %d hints", tasks, finishedTicks, hints)
	if len(problems) > 0 {
		t.Errorf("%d tasks are left in plain_tasks:\n%s", len(problems), strings.Join(problems[:min(10, len(problems))], "\n"))
	}
	if hints > 0 {
		t.Errorf("%d hints are left", hints)
	}
}

// plainTasks looks at all rows of plain_tasks. Only one kind may stay for a while:
// after a change of the master, a finished tick above the highest entry. It goes
// with the next entry.
func (c *cluster) plainTasks(t *testing.T, problem func(string)) (finishedTicks, all int) {
	t.Helper()
	type user struct{ finished, highest int64 }
	users := map[gocql.UUID]user{}
	of := func(id gocql.UUID) user {
		u, known := users[id]
		if known {
			return u
		}
		numbers := func(query string) (n int64) {
			var found *int64
			check(t, c.db.Query(strings.ReplaceAll(query, "KS", keyspace), id).ScanContext(t.Context(), &found))
			if found != nil {
				n = *found
			}
			return n
		}
		u.finished = numbers(`SELECT MAX(up_to) FROM KS.finished_tasks WHERE user_id = ? AND work = 'receipts'`)
		u.highest = max(numbers(`SELECT MAX(up_to) FROM KS.finished_tasks WHERE user_id = ? AND work = 'real'`),
			numbers(`SELECT MAX(up_to) FROM KS.receipt_progress WHERE user_id = ?`))
		users[id] = u
		return u
	}
	rows := c.db.Query(`SELECT user_id, task_key, body FROM ` + keyspace + `.plain_tasks`).IterContext(t.Context())
	var id gocql.UUID
	var key string
	var body []byte
	for rows.Scan(&id, &key, &body) {
		all++
		row := &chatv1.TaskRow{}
		check(t, proto.Unmarshal(body, row))
		seq, err := strconv.ParseInt(key[:min(16, len(key))], 16, 64)
		check(t, err)
		u := of(id)
		if row.GetReceipts() != nil && seq <= u.finished && seq > u.highest {
			finishedTicks++
			continue
		}
		problem(id.String() + " has " + key + ", finished up to " + strconv.FormatInt(u.finished, 10) + ", highest entry " + strconv.FormatInt(u.highest, 10))
	}
	check(t, rows.Close())
	return finishedTicks, all
}
