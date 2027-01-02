package simulation

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// TestTheFlaggedSequence repeats what the run of 31 December 2026 has in its
// ledgers: seven messages of one phone in one group. The shard of a member is away
// for 90 seconds while the third is sent. It is back when the fourth and the fifth
// come, and only then the retry topic gives the third again. Without
// Fixes.CopyOrder the log of the member keeps 1 2 4 5 3 6 7, with any store.
// With it, and with the journal, he has them in order.
func TestTheFlaggedSequence(t *testing.T) {
	t.Parallel()
	without := func(f *userlog.Fixes) { f.CopyOrder = false }
	for _, c := range []struct {
		name string
		setting
		want string
	}{
		{"plain without the fix in memory", setting{off: without}, "1 2 4 5 3 6 7"},
		{"plain without the fix on BookKeeper", setting{off: without, bk: true}, "1 2 4 5 3 6 7"},
		{"plain with the fix in memory", setting{}, "1 2 3 4 5 6 7"},
		{"plain with the fix on BookKeeper", setting{bk: true}, "1 2 3 4 5 6 7"},
		{"journal with history in memory", setting{Split: journal.Split, history: true}, "1 2 3 4 5 6 7"},
		{"journal with history on BookKeeper", setting{Split: journal.Split, history: true, bk: true}, "1 2 3 4 5 6 7"},
	} {
		for seed := *firstSeed; seed < *firstSeed+*rounds; seed++ {
			t.Run(fmt.Sprintf("%s/%d", c.name, seed), func(t *testing.T) {
				t.Parallel()
				tel()
				synctest.Test(t, func(t *testing.T) { theFlaggedSequence(t, seed, c.setting, c.want) })
			})
		}
	}
}

func theFlaggedSequence(t *testing.T, seed uint64, s setting, want string) {
	w := newWorld(t, seed, s, 1<<30)
	w.faults.next = map[string]string{}
	w.heal()
	quick := delay{20 * time.Millisecond, 40 * time.Millisecond}
	sc := &scene{world: w, asha: w.person(true, false, quick), ravi: w.person(true, false, quick)}
	for w.masterOf(sc.ravi) == w.masterOf(sc.asha) {
		sc.ravi = w.person(true, false, quick)
	}
	group := w.group(sc.asha.user, sc.ravi.user)
	time.Sleep(time.Second)

	places := map[string]string{} // by message id
	say := func(n int) {
		places[w.say(sc.asha, userlog.Group(group)).id] = fmt.Sprint(n)
	}
	say(1)
	time.Sleep(time.Second)
	say(2)
	time.Sleep(5 * time.Second)
	w.set(func() { w.holdBack = retries })
	away := w.masterOf(sc.ravi)
	id := w.shardIDOf(away)
	w.set(func() { away.dead = true })
	w.calls.Go(away.registry.Close)
	say(3)
	time.Sleep(90 * time.Second)
	w.takeOver(id)
	time.Sleep(5 * time.Second)
	say(4)
	time.Sleep(50 * time.Millisecond)
	say(5)
	time.Sleep(1400 * time.Millisecond)
	if !s.Journal {
		sc.release()
	}
	time.Sleep(time.Minute)
	say(6)
	time.Sleep(6 * time.Second)
	say(7)
	time.Sleep(time.Minute)

	order := func(d *device) string {
		w.mu.Lock()
		defer w.mu.Unlock()
		ids := slices.SortedFunc(maps.Keys(places), func(a, b string) int { return cmp.Compare(d.number[a], d.number[b]) })
		var got []string
		for _, id := range ids {
			if d.came[id] > 0 {
				got = append(got, places[id])
			}
		}
		return strings.Join(got, " ")
	}
	if got := order(sc.ravi.phone); got != want {
		t.Errorf("the log of the member has %q, want %q", got, want)
	}
	if s.off == nil {
		if !w.settled() {
			t.Error("Kafka still has work")
		}
		w.check()
	}
	if s.history { // a new phone, after another master has read the log again
		w.takeOver(w.shardIDOf(w.masterOf(sc.ravi)))
		phone := w.addDevice(sc.ravi.user, false, w.delays(quick))
		w.connect(phone)
		time.Sleep(time.Minute)
		if got := order(phone); got != want {
			t.Errorf("a new phone gets %q, want %q", got, want)
		}
	}
	w.end()
}
