//go:build integration

package integration

import (
	"errors"
	"log/slog"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// views reads what is in the ledgers. If that does not work at once, for example
// while a master changes, it tries again.
func (c *cluster) views() (all []*bkstore.View) {
	c.t.Helper()
	testkit.Eventually(c.t, time.Minute, "an answer from the ledgers", func() bool {
		all = nil
		var errs []error
		for _, shard := range []string{"s0", "s1"} {
			v, err := bkstore.Look(c.t.Context(), c.bridges, c.namespace, shard)
			errs = append(errs, err)
			all = append(all, v)
		}
		err := errors.Join(errs...)
		if err != nil {
			c.t.Logf("look at the ledgers: %v", err)
		}
		return err == nil
	})
	return all
}

// look reads what a user has from the ledgers, not from the memory of a server.
func (c *cluster) look(user string) bkstore.UserView { return find(c.views(), user) }

func find(views []*bkstore.View, user string) bkstore.UserView {
	id := userlog.UserID(uuid.MustParse(user))
	for _, v := range views {
		if slices.Contains(v.Users(), id) {
			return v.User(id)
		}
	}
	return bkstore.UserView{}
}

// rows counts the rows of a user.
func (c *cluster) rows(user, kind string) int { return len(c.look(user).Rows[userlog.Kind(kind)]) }

// left is what waits for a user.
type left struct {
	messages, ticks, tasks int // that a new master would give to a device or to Kafka; ticks also are copies
	late                   int // rows that every device has: the next write of the user or their time limit removes them
}

func (l left) waiting() int { return l.messages + l.ticks + l.tasks }

func (c *cluster) left(user string) left { return c.countRows(c.look(user)) }

// leftNow returns left for many users. The ledgers are read only once for all of
// them, so the answers belong to one moment.
func (c *cluster) leftNow() func(user string) left {
	views := c.views()
	return func(user string) left { return c.countRows(find(views, user)) }
}

func (c *cluster) countRows(u bkstore.UserView) (l left) {
	lowest := int64(math.MaxInt64)
	for id, body := range u.Rows[userlog.KindDevice] {
		row := &chatv1.DeviceRow{}
		check(c.t, proto.Unmarshal(body, row))
		if row.State != chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED {
			lowest = min(lowest, max(row.AckedSeq, u.Confirmed[id]))
		}
	}
	entries := func(rows map[string][]byte, plain bool) {
		for _, body := range rows {
			row := &chatv1.LogEntry{}
			check(c.t, proto.Unmarshal(body, row))
			switch {
			case row.Seq <= lowest:
				l.late++
			case !plain && row.GetReceipts() == nil:
				l.messages++
			default:
				l.ticks++
			}
		}
	}
	entries(u.Rows[userlog.KindMessage], false)
	entries(u.Entries, true)
	for _, rows := range []map[string][]byte{u.Rows[userlog.KindTask], u.PlainTasks} {
		for key, body := range rows {
			row := &chatv1.TaskRow{}
			check(c.t, proto.Unmarshal(body, row))
			field := row.ProtoReflect().WhichOneof(row.ProtoReflect().Descriptor().Oneofs().ByName("work"))
			if field == nil || key[:16] > userlog.SeqKey(u.Finished[string(field.Name())]) {
				l.tasks++
			}
		}
	}
	return l
}

// plainTasks looks at the plain tasks and the hints of all users. Only one kind of
// task may stay for a while: after a change of the master, a finished tick above the
// highest entry. It goes with the next entry.
func (c *cluster) plainTasks(problem func(string)) (finishedTicks, all, hints int) {
	for _, v := range c.views() {
		for _, id := range v.Users() {
			u := v.User(id)
			hints += u.Hints
			highest := u.Finished["real"]
			for _, seq := range u.Confirmed {
				highest = max(highest, seq)
			}
			for key, body := range u.PlainTasks {
				all++
				row := &chatv1.TaskRow{}
				check(c.t, proto.Unmarshal(body, row))
				if seq := key[:min(16, len(key))]; row.GetReceipts() != nil && seq <= userlog.SeqKey(u.Finished["receipts"]) && seq > userlog.SeqKey(highest) {
					finishedTicks++
					continue
				}
				problem(id.String() + " has " + key)
			}
		}
	}
	return finishedTicks, all, hints
}

// testBookKeeperDown stops all bookies while people write. Nobody gets a single
// tick then, and nothing that was confirmed may be lost.
func testBookKeeperDown(t *testing.T, c *cluster) {
	l := startLoad(t, c, 12, 2)
	time.Sleep(2 * time.Second)
	for _, b := range c.bookKeeper.Bookies {
		container(t, "pause", b)
	}
	time.Sleep(3 * time.Second) // what was on its way is over
	before := l.sends.Load()
	time.Sleep(12 * time.Second)
	during := l.sends.Load() - before
	for _, b := range c.bookKeeper.Bookies {
		container(t, "unpause", b)
	}
	if during > 0 {
		t.Errorf("%d messages were confirmed without a database", during)
	}
	time.Sleep(3 * time.Second)
	l.finish(t)
}

// testBookieAway stops each bookie in turn, and with it a Kafka broker if there are
// enough of them. The others go on, and nobody may notice. A bookie that comes back
// has lost its session and starts again, which takes up to 15 s. The next one waits
// for it: with two of the four away nobody can write three copies.
func testBookieAway(t *testing.T, c *cluster) {
	l := startLoad(t, c, 12, 2)
	for i, b := range c.bookKeeper.Bookies {
		c.waitForBookies()
		time.Sleep(10 * time.Second)
		gone := []testkit.Node{b}
		if len(c.kafkas) > 1 {
			gone = append(gone, c.kafkas[i%len(c.kafkas)])
		}
		for _, n := range gone {
			container(t, "pause", n)
		}
		before := l.sends.Load()
		time.Sleep(15 * time.Second)
		during := l.sends.Load() - before
		for _, n := range gone {
			container(t, "unpause", n)
		}
		t.Logf("bookie %d away: %d messages were confirmed in 15 s", i+1, during)
		if during == 0 {
			t.Error("nobody could write")
		}
		time.Sleep(time.Second) // it must notice first that its session is over
	}
	c.waitForBookies()
	l.finish(t)
}

// testKilledBookKeeper kills each bridge while its server works, and two bookies one
// after the other, as a crash would. Docker does not start a killed container again,
// so the test does it, after some time.
func testKilledBookKeeper(t *testing.T, c *cluster) {
	l := startLoad(t, c, 12, 2)
	for _, n := range slices.Concat(c.bookKeeper.Bridges, c.bookKeeper.Bookies[:2]) {
		time.Sleep(3 * time.Second)
		container(t, "kill", n)
		time.Sleep(4 * time.Second)
		container(t, "start", n)
		c.waitForBookies()
	}
	before := l.sends.Load()
	testkit.Eventually(t, time.Minute, "messages to be confirmed again", func() bool { return l.sends.Load() > before+50 })
	l.finish(t)
}

// testShardsStay tries to slip another list of shards in. Each try must end with a
// clear error, and no message may be confirmed or lost by it.
func testShardsStay(t *testing.T, c *cluster) {
	alice, bob := c.user(t), c.user(t)
	id := alice.mustSend(direct(bob), text())
	eventually(t, "a message before", func() bool { return has(bob, id) })
	said := func(what, out, want string) {
		t.Helper()
		if !strings.Contains(out, want) {
			t.Errorf("%s: the program does not say %q:\n%s", what, want, out)
		}
	}
	const made = `["s0" "s1"] with 128 places each`

	said("one shard more", c.refuses(nil, "ring", "init", "s0", "s1", "s2"), "the ring is "+made)
	said("one shard less", c.refuses(nil, "ring", "init", "s0"), "the ring is "+made)
	c.run("ring", "init", "s0", "s1")
	another := []string{"INSTANCE_ID=chat-other", "ADVERTISE_ADDR=" + freeAddr(t), "GRPC_ADDR=127.0.0.1:0", "ADMIN_ADDR=127.0.0.1:0", "CHAT_SHARDS=s2"}
	said("a server with an unknown shard", c.refuses(another), `s2 is not in `+made)
	id = alice.mustSend(direct(bob), text())
	eventually(t, "a message after the refusals", func() bool { return has(bob, id) })

	// Somebody writes another list by hand, past the program.
	session := must[*shardroute.Session](t)(shardroute.Dial([]string{c.bookKeeper.ZooKeeper.Addr}, 5*time.Second, slog.New(slog.DiscardHandler)))
	defer session.Close()
	ring := must[*shardroute.Ring](t)(shardroute.ReadRing(t.Context(), session))
	check(t, shardroute.ReplaceShards(t.Context(), session, ring, []shardroute.ShardID{"s0", "s1", "s2"}))
	for _, s := range c.servers {
		err := s.wait()
		t.Logf("%s ends: %v", s.name, err)
		if err == nil {
			t.Errorf("%s ends without an error", s.name)
		}
	}
	all := c.logs()
	said("the servers", all+c.refuses(another), "the data was made with another list of shards")
	said("the list again", c.refuses(nil, "ring", "init", "s0", "s1", "s2"), "the data was made with another list of shards")

	// With the right list everything is there again.
	ring = must[*shardroute.Ring](t)(shardroute.ReadRing(t.Context(), session))
	check(t, shardroute.ReplaceShards(t.Context(), session, ring, []shardroute.ShardID{"s0", "s1"}))
	for _, s := range c.servers {
		c.start(s)
	}
	c.waitForMasters()
	before := alice.chain(direct(bob)).ids
	last := alice.mustSend(direct(bob), text())
	eventually(t, "a message at the end", func() bool { return has(bob, last) })
	if got := bob.messagesFrom(alice, alice.user); !slices.Equal(got, append(slices.Clone(before), last)) {
		t.Errorf("%d messages arrived, want %d in order", len(got), len(before)+1)
	}
}
