//go:build integration

package integration

import (
	"context"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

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
	for _, broker := range c.kafkas {
		container(t, "pause", broker)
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
	for _, broker := range c.kafkas {
		container(t, "unpause", broker)
	}
	l.finish(t)
}

// testZooKeeperAway stops ZooKeeper for 15 s. Until a server notices it, single ticks go
// on. Copies wait, unless a write in BookKeeper shows who the master is: then they go on
// too. Then the server stops all work, because it cannot know whether there is another
// master.
func testZooKeeperAway(t *testing.T, c *cluster) {
	l := startTraffic(t, c, 12, 4, 2)
	alice, bob := c.user(t), c.user(t)
	chat := c.team(t, alice, bob)
	first := alice.mustSend(chat, text())
	eventually(t, "the first message", func() bool { return has(bob, first) })
	time.Sleep(2 * time.Second)
	master, _ := c.masterOf(bob.user)
	writes := c.metric(master, "chat_plain_write_total", `result="saved"`)
	container(t, "pause", c.bookKeeper.ZooKeeper)
	start := time.Now()
	id := alice.mustSend(chat, text())
	took := time.Since(start)
	time.Sleep(time.Until(start.Add(5 * time.Second)))
	before := l.sends.Load()
	time.Sleep(time.Until(start.Add(15 * time.Second)))
	stopped, early := l.sends.Load()-before, has(bob, id)
	container(t, "unpause", c.bookKeeper.ZooKeeper)
	t.Logf("the single tick of a group message needed %v; %d messages were confirmed from second 5 to 15", took.Round(time.Millisecond), stopped)
	if took > 3*time.Second {
		t.Error("the single tick waited for ZooKeeper")
	}
	if early && !c.on("CHAT_PLAIN_PROVES") {
		t.Error("a copy arrived that ZooKeeper had not confirmed")
	}
	if early && c.metric(master, "chat_plain_write_total", `result="saved"`) <= writes {
		t.Error("a copy arrived, but its server had saved nothing")
	}
	if stopped > 0 {
		t.Errorf("%d messages were confirmed by servers without ZooKeeper", stopped)
	}
	testkit.Eventually(t, 40*time.Second, "the copy after new masters are there", func() bool { return has(bob, id) })
	l.finish(t)
	// What came early stays where it was, and the next one comes after it.
	next := alice.mustSend(chat, text())
	eventually(t, "the next message", func() bool { return has(bob, next) })
	if got, want := bob.messagesFrom(alice, chat.Id), []string{first, id, next}; !slices.Equal(got, want) {
		t.Errorf("the messages %v, want %v", got, want)
	}
	if err := bob.healthy(); err != nil {
		t.Error(err)
	}
}

// testNoCopyWithoutWrite takes the bridge away from the server that gets a copy. This
// server has the copy in its memory then, but not in the log, so nobody may see it. It
// does not matter whether ZooKeeper is there.
func testNoCopyWithoutWrite(t *testing.T, c *cluster) {
	for _, tt := range []struct {
		name              string
		bridge, zooKeeper bool // away
	}{
		{"no bridge", true, false},
		{"no bridge and no ZooKeeper", true, true},
		{"no ZooKeeper", false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.bridge && !c.on("CHAT_PLAIN_PROVES") {
				t.Log("nothing to see: the copy waits for ZooKeeper, see ZooKeeper away")
				return
			}
			alice, bob := c.apart(t)
			chat := c.team(t, alice, bob)
			first := alice.mustSend(chat, text())
			eventually(t, "the first message", func() bool { return has(bob, first) })
			time.Sleep(time.Second) // for the acks
			master, _ := c.masterOf(bob.user)
			writes := c.metric(master, "chat_plain_write_total", `result="saved"`)
			var away []testkit.Node
			if tt.bridge {
				away = append(away, c.bridgeOf(master))
			}
			if tt.zooKeeper {
				away = append(away, c.bookKeeper.ZooKeeper)
			}
			resume := pause(t, away...)
			start := time.Now()
			id := alice.mustSend(chat, text())
			if took := time.Since(start); took > 3*time.Second {
				t.Errorf("the single tick needed %v; the server of the sender has all it needs", took)
			}
			if !tt.bridge {
				testkit.Eventually(t, 2*time.Second, "the copy, which its log has", func() bool { return has(bob, id) })
				if c.metric(master, "chat_plain_write_total", `result="saved"`) <= writes {
					t.Error("a copy arrived, but its server had saved nothing")
				}
			}
			taken := false
			for tt.bridge && time.Since(start) < 5*time.Second {
				if has(bob, id) {
					t.Errorf("a copy arrived after %v that its log cannot have", time.Since(start).Round(time.Millisecond))
					break
				}
				taken = taken || c.metric(master, "chat_entries_taken", `kind="`+metrics.EntryOther+`"`) > 0
				time.Sleep(20 * time.Millisecond)
			}
			// Without a proof by a write, the copy waits for ZooKeeper already at the sender.
			if tt.bridge && !taken && (!tt.zooKeeper || c.on("CHAT_PLAIN_PROVES")) {
				t.Error("the server never had the copy; the test has shown nothing")
			}
			resume()
			testkit.Eventually(t, time.Minute, "the copy", func() bool { return has(bob, id) })
			c.waitForMasters()
			next := alice.mustSend(chat, text())
			testkit.Eventually(t, time.Minute, "the next message", func() bool { return has(bob, next) })
			if got, want := bob.messagesFrom(alice, chat.Id), []string{first, id, next}; !slices.Equal(got, want) {
				t.Errorf("the messages %v, want %v", got, want)
			}
			testkit.Eventually(t, time.Minute, "the ticks", func() bool { return alice.ticked(bob.user, chat.Id, delivered) == next })
			for _, d := range []*device{alice, bob} {
				if err := d.healthy(); err != nil {
					t.Error(err)
				}
			}
		})
	}
}

// testReplacedWhilePaused stops a server with SIGSTOP when it has taken a copy and a tick
// for somebody and cannot save them, until he has another master. When the old one goes
// on, it must not show him anything of this: only the log of the new master counts.
func testReplacedWhilePaused(t *testing.T, c *cluster) {
	alice, bob := c.apart(t)
	chat := c.team(t, alice, bob)
	alice.mu.Lock()
	alice.silent = true // so the tick for bob can begin later
	alice.mu.Unlock()
	his := bob.mustSend(chat, text())
	eventually(t, "bob's message", func() bool { return has(alice, his) })
	time.Sleep(time.Second) // for everything that goes along with it
	old, epoch := c.masterOf(bob.user)
	resume := pause(t, c.bridgeOf(old))

	hers := alice.mustSend(chat, text())
	alice.mu.Lock()
	seq, conn := alice.saved, alice.conn
	alice.mu.Unlock()
	_, err := call(c, alice.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.AckLogResponse, error) {
		return chat.AckLog(ctx, &chatv1.AckLogRequest{UserId: alice.user, DeviceId: alice.id, Seq: seq, ConnId: conn})
	})
	check(t, err)
	eventually(t, "a copy and a tick in the memory of the old master", func() bool {
		return c.metric(old, "chat_entries_taken", `kind="`+metrics.EntryOther+`"`) > 0 &&
			c.metric(old, "chat_entries_taken", `kind="`+metrics.EntryTicks+`"`) > 0
	})
	old.signal(syscall.SIGSTOP)
	t.Cleanup(func() { old.signal(syscall.SIGCONT) })
	if has(bob, hers) || bob.ticked(alice.user, chat.Id, delivered) == his {
		t.Error("bob has a copy or a tick that his log cannot have")
	}
	testkit.Eventually(t, 40*time.Second, "another master", func() bool {
		s, now := c.masterOf(bob.user)
		return s != nil && s != old && now > epoch
	})
	bob.mu.Lock()
	before := bob.conn // the only connection that the old master knows
	bob.mu.Unlock()
	bob.disconnect()
	bob.connect()
	testkit.Eventually(t, time.Minute, "the copy and the tick from the new master", func() bool {
		return has(bob, hers) && bob.ticked(alice.user, chat.Id, delivered) == his
	})
	resume() // the new master has closed the ledger of the old one by now

	late := c.devices.watch(before)
	lost := func() float64 {
		return c.refused(old) + c.metric(old, "chat_plain_write_total", `result="not_confirmed"`) + c.metric(old, "chat_plain_write_total", `result="unknown"`)
	}
	old.signal(syscall.SIGCONT)
	eventually(t, "the old master to answer", func() bool { return c.metric(old, "chat_actors", "") >= 0 })
	time.Sleep(5 * time.Second)
	t.Logf("after the change the old master showed %d entries; it has %.0f writes that were refused or have no answer", late(), lost())
	if late() > 0 {
		t.Error("the old master showed something after it was replaced")
	}
	alice.disconnect()
	alice.connect()
	next := alice.mustSend(chat, text())
	testkit.Eventually(t, time.Minute, "the next message", func() bool { return has(bob, next) })
	if got, want := bob.messagesFrom(alice, chat.Id), []string{hers, next}; !slices.Equal(got, want) {
		t.Errorf("the messages %v, want %v", got, want)
	}
	if got := bob.ticked(alice.user, chat.Id, delivered); got != his {
		t.Errorf("the tick is at %s, want %s", got, his)
	}
	for _, d := range []*device{alice, bob} {
		if err := d.healthy(); err != nil {
			t.Error(err)
		}
	}
	c.waitForBookies()
	c.waitForMasters()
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
	// Hints go when an actor stops, which is after 5 minutes without work. An actor that a
	// request has started does not know of a hint that an earlier master has left, so that one
	// stays. The next sweep, 5 seconds later at most, starts another actor, which deletes it
	// after 5 more minutes: see TestAHintWithoutWorkGoesAfterTheNextSweep.
	const idle, sweep, reserve = 5 * time.Minute, 5 * time.Second, 2 * time.Minute
	for deadline := time.Now().Add(2*idle + sweep + reserve); ; time.Sleep(5 * time.Second) {
		problems = nil
		finishedTicks, tasks, hints = c.plainTasks(func(problem string) { problems = append(problems, problem) })
		if len(problems) == 0 && hints == 0 || time.Now().After(deadline) {
			break
		}
	}
	t.Logf("%d plain tasks are there, %d of them are ticks that are finished; %d hints", tasks, finishedTicks, hints)
	if len(problems) > 0 {
		t.Errorf("%d plain tasks are left:\n%s", len(problems), strings.Join(problems[:min(10, len(problems))], "\n"))
	}
	if hints > 0 {
		t.Errorf("%d hints are left", hints)
	}
}
