package onelog

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// cost is what some actions cost one user's log.
type cost struct{ heavy, claims, plain, reads, confirms, hints float64 }

func (w *world) costs(times int, action func()) cost {
	w.mu.Lock()
	before := maps.Clone(w.n)
	w.mu.Unlock()
	action()
	w.mu.Lock()
	defer w.mu.Unlock()
	n := func(whats ...string) (sum float64) {
		for _, what := range whats {
			sum += float64(w.n[what] - before[what])
		}
		return sum / float64(times)
	}
	return cost{heavy: n("write"), claims: n("claim"), plain: n("write_plain"), confirms: n("confirm"), hints: n("put_hint", "delete_hints"),
		reads: n("load", "load_finished", "load_entries", "load_progress", "load_tasks", "row", "messages", "entries", "ids")}
}

// TestCounts prints what the store has to do for each thing that happens to a log.
func TestCounts(t *testing.T) {
	one(t, func(w *world, r *rand.Rand) {
		var table strings.Builder
		fmt.Fprintf(&table, "%-60s %7s %7s %7s %7s %8s %6s\n", "per action, in one log", "heavy", "claims", "plain", "reads", "confirms", "hints")
		add := func(name string, c cost) {
			fmt.Fprintf(&table, "%-60s %7.2f %7.2f %7.2f %7.2f %8.2f %6.2f\n", name, c.heavy, c.claims, c.plain, c.reads, c.confirms, c.hints)
		}
		const times = 20
		steady := func(name string, heavy, plain float64, action func()) {
			action()
			time.Sleep(time.Minute) // nothing of before is left
			c := w.costs(times, func() {
				for range times {
					action()
					time.Sleep(3 * time.Second)
				}
				time.Sleep(time.Minute)
			})
			add(name, c)
			if c.heavy > heavy || c.claims > 0 || c.plain > plain || c.reads > 1 {
				t.Errorf("%s: %+v, want at most %.2f heavy writes, %.2f plain writes and 1 read", name, c, heavy, plain)
			}
		}
		friend, member := w.somebody(""), w.somebody("g")
		mine := &person{user: w.owner.String(), device: w.phone.id.String(), chat: userlog.Direct(friend.user)}
		toGroup := &person{user: w.owner.String(), device: w.phone.id.String(), chat: userlog.Group("g")}
		w.send(r, friend) // so that its log is known
		time.Sleep(10 * time.Second)
		all := func(kind string) {
			steady("a direct message, received"+kind, 1.05, 1.5, func() { w.send(r, friend) })
			steady("a direct message, received and read"+kind, 1.05, 2.6, func() {
				w.send(r, friend)
				time.Sleep(time.Second)
				w.markRead(r, w.phone)
			})
			steady("a group copy, received"+kind, 0, 2.5, func() { w.oneCopy(r, member) })
			steady("a direct message, sent: own copy, 2 ticks"+kind, 0, 4.5, func() {
				w.oneCopy(r, mine)
				time.Sleep(300 * time.Millisecond)
				w.tick(r, friend.user)
				time.Sleep(time.Second)
				w.tick(r, friend.user)
			})
			steady("a group message, sent, and 9 double ticks"+kind, 1.05, 4, func() {
				w.send(r, toGroup)
				var ticks sync.WaitGroup
				for range 9 {
					ticks.Go(func() { w.tick(rand.New(rand.NewPCG(1, 1)), friend.user) })
				}
				ticks.Wait()
			})
		}
		all("")
		w.connect(w.register(r, true))
		time.Sleep(time.Minute)
		all(", with a website")
		c := w.costs(1, func() {
			var copies sync.WaitGroup
			for i := range 100 {
				p := w.somebody(fmt.Sprint(i))
				copies.Go(func() { w.oneCopy(rand.New(rand.NewPCG(1, 1)), p) })
			}
			copies.Wait()
			time.Sleep(time.Minute)
		})
		add("100 copies at once, all together", c)
		if c.heavy > 0 || c.plain > 10 {
			t.Errorf("100 copies at once: %+v", c)
		}
		time.Sleep(10 * time.Minute)
		quiet := func(name string, action func()) {
			c := w.costs(1, func() { action(); time.Sleep(10 * time.Minute) })
			add(name, c)
			if c.claims > 1 || c.heavy > 1 {
				t.Errorf("%s: %+v", name, c)
			}
		}
		quiet("a message to a quiet user, until his actor stops", func() { w.send(r, friend) })
		quiet("a group copy for a quiet user, until his actor stops", func() { w.oneCopy(r, member) })
		w.newestNow().close()
		w.serve(false)
		time.Sleep(10 * time.Minute)
		quiet("the same after a new master", func() { w.oneCopy(r, member) })
		t.Logf("\n%s", table.String())
		w.finish(r)
	})
}
