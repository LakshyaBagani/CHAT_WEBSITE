package simulation

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit/oracle"
)

// People block each other and take it back while they write, are away and mark
// messages as read, and while Kafka gives records again. In the end each sender
// sees a tick exactly for the messages that a device of the other one has.
func TestTicksAreTrueWhilePeopleBlockEachOther(t *testing.T) {
	t.Parallel()
	for _, s := range settings {
		for seed := *firstSeed; seed < *firstSeed+*rounds; seed++ {
			t.Run(fmt.Sprintf("%s/%d", s.name, seed), func(t *testing.T) {
				t.Parallel()
				tel()
				synctest.Test(t, func(t *testing.T) { blockEachOther(t, seed, s.setting) })
			})
		}
	}
}

func blockEachOther(t *testing.T, seed uint64, s setting) {
	w := newWorld(t, seed, s, 1<<30)
	w.heal()
	w.reads = .4
	ack := delay{10 * time.Millisecond, 400 * time.Millisecond}
	var writers, readers, all []*person
	for range 2 { // who has blocked somebody cannot write to them, so nobody does both
		writers, readers = append(writers, w.person(true, true, ack)), append(readers, w.person(true, true, ack))
	}
	all = append(append(all, writers...), readers...)
	for _, p := range writers {
		for _, d := range p.devices {
			for _, to := range readers {
				var ids []string
				for range 30 {
					ids = append(ids, w.newID())
				}
				w.calls.Go(func() {
					w.outbox(d, userlog.Direct(to.user), ids, func() time.Duration { return w.between(0, 10*time.Second) })
				})
			}
		}
	}
	for end := time.Now().Add(3 * time.Minute); time.Now().Before(end); w.sleep(0, 4*time.Second) {
		switch w.random(4) {
		case 0, 1:
			key := [2]string{readers[w.random(2)].user, writers[w.random(2)].user}
			w.mu.Lock()
			on := !w.blocked[key]
			w.mu.Unlock()
			w.block(key[0], key[1], on)
		case 2:
			if d := all[w.random(4)].devices[w.random(2)]; w.offline(d) {
				w.connect(d)
			} else {
				w.disconnect(d)
			}
		case 3:
			w.mu.Lock()
			part := w.topics[receipts].parts[w.rnd.IntN(partitions)]
			w.mu.Unlock()
			w.changeConsumer(part)
		}
	}
	for _, r := range readers {
		for _, s := range writers {
			w.block(r.user, s.user, false)
		}
	}
	for _, p := range all {
		for _, d := range p.devices {
			w.connectIfOffline(d)
		}
	}
	time.Sleep(5 * time.Minute)
	if !w.settled() {
		t.Error("Kafka still has work")
	}
	w.judge(oracle.Rules{Deadline: time.Minute})
	hidden, false2, lost := 0, 0, 0
	w.mu.Lock()
	for _, m := range w.sent {
		there := !w.savedBy[got{m.id, m.chat}].IsZero()
		if !there {
			hidden++
		}
		for _, d := range w.devices {
			if d.user != m.sender {
				continue
			}
			switch has := d.ticks[tick{m.chat, m.chat, delivered}].Has(m.at); {
			case has && !there:
				false2++
			case !has && there:
				lost++
			}
		}
	}
	t.Logf("%d messages, %d of them hidden, %d false and %d lost ticks", len(w.sent), hidden, false2, lost)
	w.mu.Unlock()
	if false2+lost > 0 || hidden == 0 {
		t.Errorf("%d false and %d lost ticks, %d hidden messages", false2, lost, hidden)
	}
	time.Sleep(2 * idleOut)
	w.checkRows()
	w.end()
}
