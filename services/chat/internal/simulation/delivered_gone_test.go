package simulation

import (
	"testing"
	"testing/synctest"
	"time"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// texts counts the messages with their text that the server still has in the log of a person.
func (w *world) texts(user string, ids map[string]bool) (n int) {
	w.t.Helper()
	u := must(userlog.ParseID[userlog.UserID](user))
	seen := map[string]bool{} // the two tables can both have it
	for _, e := range append(w.look.InLog(u), w.look.Ticking(u)...) {
		if m := e.GetMessage(); m != nil && ids[m.MessageId] && m.GetContent().GetText().GetText() != "" && !seen[m.MessageId] {
			seen[m.MessageId] = true
			n++
		}
	}
	return n
}

func (w *world) came(d *device, id string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return d.came[id] > 0
}

// TestDeliveredMessagesGo follows the rule of docs/HLD.md 5.6 with the history off: the
// copy of a person goes when ALL devices of that person have it, or after 30 days. New
// masters, late retries and late "read" change nothing about it. The last mode keeps
// the history: there the same questions must have the other answer.
func TestDeliveredMessagesGo(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	for _, m := range []struct {
		name  string
		s     setting
		keeps bool
	}{
		{"journal in memory", setting{Split: journal.Split}, false},
		{"journal on BookKeeper", setting{Split: journal.Split, bk: true}, false},
		{"control: history kept on BookKeeper", setting{Split: journal.Split, bk: true, history: true}, true},
	} {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			tel()
			synctest.Test(t, func(t *testing.T) {
				w := newWorld(t, 1, m.s, 0)
				quick := delay{20 * time.Millisecond, 40 * time.Millisecond}
				asha, ravi, mira := w.person(true, false, quick), w.person(true, false, quick), w.person(true, false, quick)
				group := w.group(asha.user, ravi.user, mira.user)
				tablet := w.addDevice(ravi.user, true, w.delays(quick)) // linked, and never online until later
				time.Sleep(time.Second)
				everybodyNew := func() {
					for i := range shardCount {
						w.takeOver(shardID(i))
					}
					time.Sleep(10 * time.Second)
				}
				started := time.Now()
				until := func(age time.Duration) { time.Sleep(time.Until(started.Add(age))) }
				ids := map[string]bool{}
				direct := w.say(asha, userlog.Direct(ravi.user))
				common := w.say(asha, userlog.Group(group))
				ids[direct.id], ids[common.id] = true, true
				time.Sleep(time.Minute)

				// One device of ravi has everything, the other one nothing.
				if n := w.texts(ravi.user, map[string]bool{direct.id: true}); n != 1 {
					t.Errorf("a device still waits for the direct message, and the server has it %d times", n)
				}
				if n := w.texts(ravi.user, map[string]bool{common.id: true}); n != 1 {
					t.Errorf("a device still waits for the group message, and the server has it %d times", n)
				}
				// Mira has everything. The delete goes with her next write, so without one the
				// last message can wait on the disk. How long is measured here, not hidden.
				gone := func(limit time.Duration) (time.Duration, bool) {
					for began := time.Now(); time.Since(began) < limit; time.Sleep(time.Second) {
						if w.texts(mira.user, ids) == 0 {
							return time.Since(began), true
						}
					}
					return 0, false
				}
				if !m.keeps {
					took, ok := gone(6 * time.Hour)
					t.Logf("QUIET PERSON: everything is confirmed and nothing else happens: gone %t, after another %v", ok, took)
					w.say(asha, userlog.Direct(mira.user))
					w.say(asha, userlog.Direct(mira.user))
					if took, ok = gone(5 * time.Minute); !ok {
						t.Error("mira has everything and got new messages, and the server still has the old one")
					}
					t.Logf("QUIET PERSON: after her next messages: gone %t, after %v", ok, took)
				}
				everybodyNew()
				until(29 * day)
				w.connect(tablet) // the last one that waits comes on day 29
				time.Sleep(time.Minute)
				for id := range ids {
					if !w.came(tablet, id) {
						t.Errorf("message %s did not wait for the second device", short(id))
					}
				}
				everybodyNew()                         // each new master deletes what its rows allow
				w.say(asha, userlog.Direct(ravi.user)) // and the next write takes the delete along
				w.say(asha, userlog.Group(group))
				time.Sleep(time.Minute)
				left := w.texts(ravi.user, ids)
				if m.keeps && left != 2 {
					t.Errorf("the control lost its history: %d of 2", left)
				}
				if !m.keeps && left != 0 {
					t.Errorf("all devices have the messages, and the server still has %d", left)
				}

				// A phone that comes later gets nothing old (with the history: everything).
				everybodyNew()
				fresh := w.addDevice(ravi.user, false, w.delays(quick))
				w.connect(fresh)
				time.Sleep(time.Minute)
				if got := w.came(fresh, direct.id); got != m.keeps {
					t.Errorf("a new phone has the old direct message: %t, want %t", got, m.keeps)
				}
				if got := w.came(fresh, common.id); got != m.keeps {
					t.Errorf("a new phone has the old group message: %t, want %t", got, m.keeps)
				}
				// The app sends the message again, because it never saw the answer: the id is
				// known, also after the text is gone. send itself checks the time of the answer.
				for _, one := range []struct {
					m    *message
					chat *commonv1.ChatRef
				}{{direct, userlog.Direct(ravi.user)}, {common, userlog.Group(group)}} {
					if last, saved := w.send(asha.phone, one.chat, one.m.id, one.m.prev); !saved {
						t.Errorf("a late retry was refused, the last known one is %s", last)
					}
				}
				time.Sleep(time.Minute)
				if n := w.texts(ravi.user, ids); !m.keeps && n != 0 {
					t.Errorf("a late retry brought %d messages back", n)
				}
				// "Read" still reaches the sender when the text is gone.
				w.read(ravi.phone, direct)
				time.Sleep(time.Minute)
				w.mu.Lock()
				blue := asha.phone.ticks[tick{ravi.user, ravi.user, wasRead}].Has(direct.at)
				w.mu.Unlock()
				if !blue {
					t.Error("the late read did not reach the sender")
				}

				// What nobody fetches goes 30 days after it was saved, whoever is master.
				until(40 * day)
				w.disconnect(tablet)
				time.Sleep(time.Second)
				last := w.say(asha, userlog.Direct(ravi.user))
				until(70*day - 10*time.Minute)
				if n := w.texts(ravi.user, map[string]bool{last.id: true}); n != 1 {
					t.Errorf("just before the end the server has the message %d times", n)
				}
				everybodyNew()
				until(70*day + 10*time.Minute)
				everybodyNew()
				w.connect(tablet)
				time.Sleep(time.Minute)
				if n := w.texts(ravi.user, map[string]bool{last.id: true}); n != 0 {
					t.Errorf("after 30 days the server still has it %d times", n)
				}
				if w.came(tablet, last.id) {
					t.Error("after 30 days a device still got it")
				}
				if !w.look.Knows(must(userlog.ParseID[userlog.UserID](ravi.user)), last.id) {
					t.Error("the id must stay 30 days longer than the message")
				}
				w.end()
			})
		})
	}
}
