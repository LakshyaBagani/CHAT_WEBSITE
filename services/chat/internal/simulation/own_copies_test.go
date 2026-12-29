package simulation

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// The shard of a sender is away for more than a minute, so the worker puts the
// copy of a direct message for the sender's website into the retry topic. Then
// the shard is back, and the sender writes again. The website must not get the
// second message before the first.
func TestNoOwnMessagePassesOneInTheRetryTopic(t *testing.T) {
	t.Parallel()
	for _, s := range settings {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			tel()
			synctest.Test(t, func(t *testing.T) {
				w := newWorld(t, 7, s.setting, 1<<30)
				w.faults.next = map[string]string{}
				w.heal()
				quick := delay{20 * time.Millisecond, 40 * time.Millisecond}
				sc := &scene{world: w, asha: w.person(true, true, quick), ravi: w.person(true, false, quick)}
				for w.masterOf(sc.ravi) == w.masterOf(sc.asha) {
					sc.ravi = w.person(true, false, quick)
				}
				w.say(sc.asha, userlog.Direct(sc.ravi.user))
				time.Sleep(time.Second)

				w.set(func() { w.holdBack = retries })
				away := w.masterOf(sc.asha)
				id := w.shardIDOf(away)
				w.set(func() { away.dead = true })
				w.calls.Go(away.registry.Close)
				first := w.say(sc.asha, userlog.Direct(sc.ravi.user)) // Ravi's shard saves it
				time.Sleep(100 * time.Second)
				moved := 1
				if s.Journal { // the master of the sender keeps it instead
					moved = 0
				}
				if n := w.counted()["kafka "+retries]; n != moved {
					t.Errorf("%d records in the retry topic, want %d", n, moved)
				}
				w.takeOver(id)
				time.Sleep(5 * time.Second)
				second := w.say(sc.asha, userlog.Direct(sc.ravi.user))
				time.Sleep(2 * time.Second)
				w.mu.Lock()
				t.Logf("the website has the first message: %t, the second: %t", sc.asha.web.came[first.id] > 0, sc.asha.web.came[second.id] > 0)
				w.mu.Unlock()
				if moved > 0 {
					sc.release()
				}
				time.Sleep(time.Minute)
				if !w.settled() {
					t.Error("Kafka still has work")
				}
				w.check()
				w.end()
			})
		})
	}
}
