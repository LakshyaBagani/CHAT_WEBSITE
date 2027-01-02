package simulation

import (
	"flag"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

var (
	rounds     = flag.Uint64("rounds", 12, "random worlds for each setting")
	firstSeed  = flag.Uint64("seed", 1, "seed of the first of them")
	pointSeeds = flag.Uint64("pointseeds", 3, "worlds for each crash point")
	relayed    = flag.Bool("relay", true, "the servers give copies and ticks themselves, without Kafka")
	proves     = flag.Bool("proves", true, "a write in BookKeeper proves who the master is, not ZooKeeper")
	links      = flag.Int("links", 2, "people of a random world who link a website in between")
)

type mode struct {
	name string
	setting
}

// modes are the settings that a cluster is started with. The others are for the
// parts of the split tables alone.
var modes = func() []mode {
	list := []mode{{"today", today}, {"split", split}}
	if journalWritten() {
		list = append(list, mode{"journal", journal}, mode{"journal on BookKeeper", setting{Split: journal.Split, bk: true}})
	}
	return list
}()

var settings = append(slices.Clone(modes), []mode{
	{"journal and batcher for acks", setting{Split: journal.Split, acks: true}},
	{"history kept with a journal", setting{Split: journal.Split, history: true}},
	{"history kept on BookKeeper", setting{Split: journal.Split, history: true, bk: true}},
	{"receipts only", setting{Split: userlog.Split{Read: true, Receipts: true}}},
	{"tasks only", setting{Split: userlog.Split{Read: true, Tasks: true}}},
	{"progress only", setting{Split: userlog.Split{Read: true, Progress: true}}},
	{"read only", setting{Split: userlog.Split{Read: true}}},
	{"receipts and tasks", setting{Split: userlog.Split{Read: true, Receipts: true, Tasks: true}}},
	{"receipts and progress", setting{Split: userlog.Split{Read: true, Receipts: true, Progress: true}}},
	{"tasks and progress", setting{Split: userlog.Split{Read: true, Tasks: true, Progress: true}}},
}...)

// TestWhateverFails lets people write in chats and groups while masters are
// killed, paused and replaced, consumers start again, connections break, and
// calls to the store, Kafka and ZooKeeper are lost, late, slow or not answered. In
// the end everybody must have every message, and every tick must be true and there.
func TestWhateverFails(t *testing.T) {
	t.Parallel()
	for _, s := range settings {
		for seed := *firstSeed; seed < *firstSeed+*rounds; seed++ {
			t.Run(fmt.Sprintf("%s/%d", s.name, seed), func(t *testing.T) {
				t.Parallel()
				tel()
				synctest.Test(t, func(t *testing.T) { whateverFails(t, seed, s.setting, nil) })
			})
		}
	}
}

// whateverFails is one world. also, if set, does something more while the trouble
// lasts.
func whateverFails(t testing.TB, seed uint64, s setting, also func(w *world)) {
	w := newWorld(t, seed, s, 25)
	w.reads = .3
	const people, each = 8, 5
	var users []string
	var persons []*person
	ack := delay{10 * time.Millisecond, 400 * time.Millisecond}
	for i := range people {
		p := w.person(true, i%3 == 0, ack)
		persons, users = append(persons, p), append(users, p.user)
	}
	small, all := w.group(users[:3]...), w.group(users...)
	for i, p := range persons {
		for _, chat := range []*commonv1.ChatRef{
			userlog.Direct(users[(i+1)%people]), userlog.Direct(users[(i+2)%people]), userlog.Group(all), userlog.Group(small),
		} {
			if chat.Id == small && i >= 3 {
				continue
			}
			var ids []string
			for range each {
				ids = append(ids, w.newID())
			}
			w.calls.Go(func() {
				w.sleep(0, 10*time.Second)
				w.outbox(p.phone, chat, ids, func() time.Duration { return w.between(0, 12*time.Second) })
			})
		}
	}
	// Two people link a website in between, and one of them removes it again.
	for i, p := range persons[1 : 1+*links] {
		w.calls.Go(func() {
			w.sleep(5*time.Second, 40*time.Second)
			d := w.addDevice(p.user, true, w.delays(ack))
			w.connect(d)
			if i == 1 {
				w.sleep(5*time.Second, 30*time.Second)
				w.remove(d)
			}
		})
	}
	over := make(chan struct{})
	w.calls.Go(func() { w.trouble(); close(over) })
	done := make(chan struct{})
	w.calls.Go(func() {
		defer close(done)
		if also != nil {
			also(w)
		}
	})
	time.Sleep(70 * time.Second)
	<-done
	w.heal()
	<-over
	time.Sleep(30 * time.Second) // paused masters go on, late writes arrive
	for _, d := range w.usable() {
		w.connectIfOffline(d)
	}
	time.Sleep(5 * time.Minute)
	if !w.settled() {
		t.Error("Kafka still has work")
	}
	w.check()
	if s.history {
		w.checkHistory(users)
	}
	time.Sleep(2 * idleOut)
	w.checkRows()
	w.report()
	w.end()
	if t.Failed() {
		t.Logf("again: go test ./internal/simulation -run 'TestWhateverFails' -seed %d -rounds 1", seed)
	}
}

// checkRows is called when all devices have everything and all actors are gone.
func (w *world) checkRows() {
	w.t.Helper()
	w.mu.Lock()
	users := slices.Collect(maps.Keys(w.owned))
	users = slices.DeleteFunc(users, func(u userlog.UserID) bool { return w.groups[u.String()] != nil })
	confirmed := map[string]int64{} // by all devices of a user
	for _, d := range w.devices {
		if at, known := confirmed[d.user]; !d.removed && (!known || d.saved < at) {
			confirmed[d.user] = d.saved
		}
	}
	w.mu.Unlock()
	if w.setting.Journal {
		w.checkJournal(users)
	}
	unfinished, hints, ticks, messages, late := 0, 0, 0, 0, 0
	for _, u := range users {
		if n := w.look.Rows(u, userlog.KindTask); n > 0 { // they have the text of messages
			w.t.Errorf("%d task rows are left, %d hints", n, w.look.Hints(u))
		}
		unfinished += w.look.Unfinished(u)
		hints += w.look.Hints(u)
		for _, e := range w.look.Ticking(u) {
			if e.Seq <= confirmed[u.String()] {
				late++
			} else {
				ticks++
			}
		}
		for _, e := range w.look.InLog(u) {
			if e.GetReceipts() == nil {
				messages++
			}
		}
	}
	split := w.setting.Split
	if split.Progress && !split.Receipts {
		ticks = 0 // confirmed ticks go with the next batch
	} else if late > 0 {
		// The first tick at a new master is in a batch, and stays until the next one.
		// Or an old master has written it after the new one loaded the log. No device
		// gets it any more, and a later delete or its TTL removes it.
		// After a way back to one table, nobody reads the other one: only the TTL is left.
		w.add("late ticks left", late)
		if !split.Receipts {
			w.t.Errorf("%d confirmed ticks are left", late)
		}
	}
	if w.setting.history { // they wait for their TTL
		if messages == 0 {
			w.t.Error("no message was kept")
		}
		w.add("messages kept", messages)
		messages, ticks = 0, 0
	}
	if unfinished+hints+ticks+messages > 0 {
		w.t.Errorf("left in the end: %d unfinished tasks, %d hints, %d ticks, %d messages", unfinished, hints, ticks, messages)
	}
}

// report logs what went wrong in this world, so that nobody takes a quiet run for
// a proof.
func (w *world) report() {
	w.mu.Lock()
	defer w.mu.Unlock()
	var parts []string
	for _, what := range slices.Sorted(maps.Keys(w.n)) {
		for _, prefix := range []string{"store ", "kafka ", "zookeeper ", "found out", "peer ", "connection ", "master ", "server ", "report ", "redis ", "forgotten", "direct ", "heavy: other", "consumer ", "tick for", "waited", "late ticks", "oracle "} {
			if strings.HasPrefix(what, prefix) && !strings.HasPrefix(what, "kafka chat.") && !strings.HasPrefix(what, "kafka notify.") {
				parts = append(parts, fmt.Sprintf("%s %d", what, w.n[what]))
			}
		}
	}
	w.t.Logf("%d messages; %s", len(w.sent), strings.Join(parts, ", "))
}
