package simulation

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// A shard gets a new master, and the old one does not notice it for some
// seconds. In that time a user links a website and writes from the phone. The
// website must get these messages, whoever gets their copies.
func TestAWebsiteLinkedWhileAMasterIsReplaced(t *testing.T) {
	t.Parallel()
	for _, s := range settings {
		for seed := *firstSeed; seed < *firstSeed+*rounds; seed++ {
			t.Run(fmt.Sprintf("%s/%d", s.name, seed), func(t *testing.T) {
				t.Parallel()
				tel()
				synctest.Test(t, func(t *testing.T) { linkWhileReplaced(t, seed, s.setting) })
			})
		}
	}
}

func linkWhileReplaced(t *testing.T, seed uint64, s setting) {
	w := newWorld(t, seed, s, 1<<30)
	w.heal()
	quick := delay{20 * time.Millisecond, 40 * time.Millisecond}
	ravi := w.person(true, false, quick)
	for range 6 {
		shardOf := func(p *person) shardroute.ShardID { return w.shardOf(must(userlog.ParseID[userlog.UserID](p.user))) }
		asha := w.person(true, false, quick)
		for shardOf(asha) == shardOf(ravi) { // only the copies go to the replaced master
			asha = w.person(true, false, quick)
		}
		id := shardOf(asha)
		w.say(asha, userlog.Direct(ravi.user)) // its copy loads her log
		time.Sleep(time.Second)
		w.calls.Go(func() { w.faults.changeMaster(id, cutOff) })
		for old, ms := false, 0; !old && ms < 100; ms++ { // it can also notice at once
			time.Sleep(time.Millisecond)
			w.set(func() { old = w.old[id] != nil })
		}
		web := w.addDevice(asha.user, true, w.delays(quick))
		w.connect(web)
		time.Sleep(2 * time.Millisecond)
		for range 3 {
			w.say(asha, userlog.Direct(ravi.user))
		}
		time.Sleep(time.Minute)
	}
	if !w.settled() {
		t.Error("Kafka still has work")
	}
	n := w.counted()
	t.Logf("%d answers were confirmed, %d of a replaced master refused", n["confirmed"], n["found out that it was replaced"])
	w.check()
	time.Sleep(2 * idleOut)
	w.checkRows()
	w.end()
}
