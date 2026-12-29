package onelog

import (
	"context"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// one runs a world in which nothing fails by itself, with a connected phone.
func one(t *testing.T, test func(w *world, r *rand.Rand)) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, 1, journal)
		defer w.end()
		r := rand.New(rand.NewPCG(1, 100))
		w.serve(false)
		w.register(r, false)
		w.connect(w.phone)
		time.Sleep(time.Second)
		test(w, r)
	})
}

func (w *world) somebody(group string) *person {
	p := &person{user: w.uuid().String(), device: w.uuid().String()}
	p.chat = userlog.Direct(p.user)
	if group != "" {
		p.chat = userlog.Group(group)
	}
	return p
}

func (w *world) set(change func()) { w.mu.Lock(); defer w.mu.Unlock(); change() }

// The logs of a sender and of a group member cannot be written for a while, and the
// master dies meanwhile. The next one must still know who waits.
func TestOpenWorkOutlivesItsMaster(t *testing.T) {
	one(t, func(w *world, r *rand.Rand) {
		away, other := w.somebody(""), w.somebody("")
		w.set(func() {
			for _, id := range []string{away.user, w.members[1]} {
				w.neighbour(id).away = time.Now().Add(3 * time.Minute)
			}
		})
		mine := &person{user: w.owner.String(), device: w.phone.id.String(), chat: userlog.Group(w.uuid().String())}
		for range 3 { // what is finished later must not hide what is open
			w.send(r, away)
			w.send(r, other)
			w.send(r, mine)
			w.oneCopy(r, w.somebody("g"))
			time.Sleep(time.Second)
			w.markRead(r, w.phone)
			time.Sleep(10 * time.Second)
		}
		w.disconnect(w.phone)
		w.newestNow().kill()
		time.Sleep(10 * time.Second)
		w.serve(false)
		time.Sleep(6 * time.Minute)
		w.checkUntouched(w.cursors())
		w.finish(r)
	})
}

// A replaced master saves an ack, and does not know yet that it was replaced. The new
// one has loaded before that, and gives what only the phone has to a new website. The
// old one must not delete it.
func TestAReplacedMasterDeletesNothing(t *testing.T) {
	one(t, func(w *world, r *rand.Rand) {
		w.send(r, w.somebody(""))
		time.Sleep(5 * time.Second)
		w.set(func() { w.phone.silent = true })
		old := w.newestNow()
		before := w.phone.saved
		for range 4 {
			w.send(r, w.somebody(""))
			w.oneCopy(r, w.somebody("g"))
		}
		time.Sleep(time.Second)
		w.set(func() { w.cut(w.phone); w.phone.silent = false })
		next := w.serve(false)
		next.load()
		for seq := before + 1; seq <= w.phone.saved; seq++ {
			old.actors.Tell(w.owner, actor.Ack{Device: w.phone.id, Seq: seq})
			time.Sleep(time.Second)
		}
		web := w.register(r, true) // it starts where the new master believes that the phone is
		time.Sleep(3 * time.Minute)
		var log, plain int
		w.db(time.Now(), func(m *storetest.Memory) { log, plain = len(m.InLog(w.owner)), len(m.Ticking(w.owner)) })
		if log < 4 || plain < 4 {
			t.Errorf("%d messages and %d copies are left for the website, which needs 4 of each", log, plain)
		}
		old.close()
		next.kill()
		w.serve(false)
		w.connect(web)
		time.Sleep(time.Minute)
		w.set(func() { w.checkDevices() })
		w.finish(r)
	})
}

// The same with entries that nobody gets a tick for: then no tick has to be told
// before the delete, and only the look into ZooKeeper protects them.
func TestAReplacedMasterDeletesNoEvents(t *testing.T) {
	one(t, func(w *world, r *rand.Rand) {
		w.groupEvent(r, "g")
		time.Sleep(5 * time.Second)
		w.set(func() { w.phone.silent = true })
		old := w.newestNow()
		for range 8 {
			w.groupEvent(r, "g")
		}
		time.Sleep(time.Second)
		w.set(func() { w.cut(w.phone); w.phone.silent = false })
		next := w.serve(false)
		next.load()
		old.actors.Tell(w.owner, actor.Ack{Device: w.phone.id, Seq: w.phone.saved})
		time.Sleep(70 * time.Second) // it has saved the ack, and that no tick is open
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// Only a write with something new goes out without a look before it.
		_, err := old.actors.Do(ctx, w.owner, actor.Append{Entry: &chatv1.LogEntry{EntryId: w.uuid().String(),
			Body: &chatv1.LogEntry_GroupEvent{GroupEvent: &groupv1.GroupEvent{GroupId: "g"}}}})
		if err == nil {
			t.Error("the replaced master says that an entry is saved")
		}
		web := w.register(r, true)
		time.Sleep(3 * time.Minute)
		var left int
		w.db(time.Now(), func(m *storetest.Memory) { left = len(m.InLog(w.owner)) + len(m.Ticking(w.owner)) })
		if left < 8 {
			t.Errorf("%d events are left for the website, which needs 8", left)
		}
		w.connect(web)
		time.Sleep(time.Minute)
		w.set(func() { w.checkDevices() })
		w.finish(r)
	})
}
