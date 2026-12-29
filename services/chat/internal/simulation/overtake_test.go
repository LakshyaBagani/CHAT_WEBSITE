package simulation

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const retries = "chat.copies.retry"

// The shard of a group member is away for more than a minute, so the worker puts
// the member's copy of a message into the retry topic. Then the shard is back, and
// the sender writes again before the retry worker tries the first copy again. The
// member must not confirm the second message before it has the first: a tick counts
// for everything before it.
func TestNoGroupMessagePassesOneInTheRetryTopic(t *testing.T) {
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
				sc := &scene{world: w, asha: w.person(true, false, quick), ravi: w.person(true, false, quick)}
				for w.masterOf(sc.ravi) == w.masterOf(sc.asha) {
					sc.ravi = w.person(true, false, quick)
				}
				group := w.group(sc.asha.user, sc.ravi.user)
				time.Sleep(time.Second)

				w.set(func() { w.holdBack = retries }) // its worker waits up to 30 seconds between two tries
				away := w.masterOf(sc.ravi)
				id := w.shardIDOf(away)
				w.set(func() { away.dead = true })
				w.calls.Go(away.registry.Close)
				first := w.say(sc.asha, userlog.Group(group))
				time.Sleep(100 * time.Second)
				moved := 1
				if s.Journal { // the master of the sender keeps it instead
					moved = 0
				}
				if n := w.counted()["kafka "+retries]; n != moved {
					t.Fatalf("%d records in the retry topic, want %d", n, moved)
				}
				w.takeOver(id)
				time.Sleep(5 * time.Second)

				second := w.say(sc.asha, userlog.Group(group))
				time.Sleep(2 * time.Second)
				w.mu.Lock()
				hasFirst, hasSecond := sc.ravi.phone.came[first.id] > 0, sc.ravi.phone.came[second.id] > 0
				w.mu.Unlock()
				t.Logf("Ravi has the first message: %t, the second: %t", hasFirst, hasSecond)
				if hasSecond { // he opens the chat
					w.read(sc.ravi.phone, second)
					time.Sleep(2 * time.Second)
				}
				sc.wantTick(sc.asha.phone, first, sc.ravi, delivered, hasFirst)
				sc.wantTick(sc.asha.phone, first, sc.ravi, wasRead, hasFirst && hasSecond)

				if moved > 0 {
					sc.release()
				}
				time.Sleep(time.Minute)
				sc.wantMessage(sc.ravi, first, true)
				sc.wantMessage(sc.ravi, second, true)
				sc.wantTick(sc.asha.phone, second, sc.ravi, delivered, true)
				if !w.settled() {
					t.Error("Kafka still has work")
				}
				w.check() // also that messages come in order
				w.end()
			})
		})
	}
}

// Shards are away for one to four minutes, one after the other and at the same
// time, while three people write to a group and to one person each, from two
// devices each, and consumers start again. Nobody gets a message before an
// earlier one of the same person.
func TestGroupCopiesStayInOrder(t *testing.T) {
	t.Parallel()
	for _, s := range modes {
		for seed := *firstSeed; seed < *firstSeed+*rounds; seed++ {
			t.Run(fmt.Sprintf("%s/%d", s.name, seed), func(t *testing.T) {
				t.Parallel()
				tel()
				synctest.Test(t, func(t *testing.T) { copiesStayInOrder(t, seed, s.setting) })
			})
		}
	}
}

func copiesStayInOrder(t *testing.T, seed uint64, s setting) {
	w := newWorld(t, seed, s, 1<<30)
	w.faults.next = map[string]string{}
	w.heal()
	w.reads = .3
	ack := delay{10 * time.Millisecond, 400 * time.Millisecond}
	var people []*person
	var users []string
	for i := range 8 {
		p := w.person(true, i < 3, ack) // the first three also have a website
		people, users = append(people, p), append(users, p.user)
	}
	group := w.group(users...)
	time.Sleep(time.Second)
	for i, p := range people[:3] {
		for _, d := range p.devices {
			w.connectIfOffline(d)
			var ids []string
			for range 40 {
				ids = append(ids, w.newID())
			}
			w.calls.Go(func() {
				w.outbox(d, userlog.Group(group), ids, func() time.Duration { return w.between(0, 20*time.Second) })
			})
			var direct []string
			for range 40 {
				direct = append(direct, w.newID())
			}
			w.calls.Go(func() {
				w.outbox(d, userlog.Direct(people[3+i].user), direct, func() time.Duration { return w.between(0, 20*time.Second) })
			})
		}
	}
	busy := map[int]bool{} // guarded by w.mu
	for range 8 {
		w.calls.Go(func() {
			w.sleep(0, 5*time.Minute)
			i := w.random(shardCount)
			w.mu.Lock()
			skip := busy[i]
			busy[i] = true
			m := w.masters[shardID(i)]
			w.mu.Unlock()
			if skip {
				return
			}
			w.set(func() { m.dead = true })
			w.calls.Go(m.registry.Close)
			w.sleep(time.Minute, 4*time.Minute)
			w.takeOver(shardID(i))
			w.sleep(10*time.Second, 10*time.Second)
			w.set(func() { busy[i] = false })
		})
	}
	w.calls.Go(func() {
		for range 20 {
			w.sleep(0, 30*time.Second)
			topic := []string{copies, retries}[w.random(2)]
			w.mu.Lock()
			p := w.topics[topic].parts[w.rnd.IntN(partitions)]
			w.mu.Unlock()
			w.changeConsumer(p)
		}
	})
	time.Sleep(20 * time.Minute)
	for _, d := range w.usable() {
		w.connectIfOffline(d)
	}
	time.Sleep(10 * time.Minute)
	if !w.settled() {
		t.Error("Kafka still has work")
	}
	w.check()
	n := w.counted()
	t.Logf("%d messages, %d records in the retry topic, %d false ticks, waited %d times", len(w.sent), n["kafka "+retries],
		n["tick for a message that is not there"], n["waited 10 seconds"])
	w.end()
}
