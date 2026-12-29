package simulation

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// person is somebody in a counted traffic, with one phone and perhaps a website.
type person struct {
	user    string
	phone   *device
	web     *device
	online  bool
	devices []*device
}

// delay makes the times that a phone takes to save entries and confirm them.
type delay struct{ low, high time.Duration }

func (w *world) delays(d delay) func() time.Duration {
	w.idsMu.Lock()
	defer w.idsMu.Unlock()
	rnd := rand.New(rand.NewPCG(w.ids.Uint64(), 3)) // each phone has its own, the same for every setting
	return func() time.Duration { return d.low + time.Duration(rnd.Int64N(int64(d.high-d.low)+1)) }
}

func (w *world) person(online, web bool, ack delay) *person {
	p := &person{user: w.newID(), online: online}
	p.phone = w.addDevice(p.user, false, w.delays(ack))
	p.devices = []*device{p.phone}
	if web {
		p.web = w.addDevice(p.user, true, w.delays(ack))
		p.devices = append(p.devices, p.web)
	}
	if online {
		for _, d := range p.devices {
			w.connect(d)
		}
	}
	return p
}

// say sends the next message of a person's phone in a chat.
func (w *world) say(p *person, chat *commonv1.ChatRef) *message {
	id := w.newID()
	if last, saved := w.send(p.phone, chat, id, p.phone.last[chat.Id]); !saved {
		if !w.replacedMasters() {
			w.t.Errorf("message %s has nothing before it", id)
		}
		// A master that does not know that it was replaced has not seen the last
		// messages. The app sends everything after the last one that it knows again.
		// If one of them was really gone, it would get a second time now.
		w.add("sent again to an old master", 1)
		ids := append(w.sentBy(p.phone, chat), id)
		w.sendFrom(p.phone, chat, ids, slices.Index(ids, last)+1, func() time.Duration { return 100 * time.Millisecond })
	}
	p.phone.last[chat.Id] = id
	w.mu.Lock()
	defer w.mu.Unlock()
	if m := w.sent[id]; m != nil {
		return m
	}
	return &message{id: id, sender: p.user, chat: chat.Id} // send has complained
}

// sentBy returns the messages that a device has sent in a chat, in order.
func (w *world) sentBy(d *device, chat *commonv1.ChatRef) (ids []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, m := range w.order[tick{chat: chat.Id, from: d.user}] {
		if m.from == d.id {
			ids = append(ids, m.id)
		}
	}
	return ids
}

// replacedMasters tells whether some shard has had a second master.
func (w *world) replacedMasters() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.epochs) > 0
}

func (w *world) counted() counts { w.mu.Lock(); defer w.mu.Unlock(); return maps.Clone(w.n) }

func (w *world) reset() { w.mu.Lock(); w.n = counts{}; w.mu.Unlock() }

// result is what a traffic cost, with everything that is cleaned up later.
type result struct {
	n            counts
	messages     int
	copies       int // messages to one person
	tasks, ticks int // rows that are left at the end, but need no write of their own
}

func (r result) per(what string) float64 { return float64(r.n[what]) / float64(r.messages) }

// work is the usual model: a conditional write costs as much as 4 others.
func (r result) work() float64 { return 4*r.per("conditional") + r.per("ordinary") }

const (
	settle  = 20 * time.Second
	idleOut = 6 * time.Minute // longer than CHAT_ACTOR_IDLE
)

// play runs a traffic in a world of its own and counts until everybody has been
// idle for so long that all actors have stopped.
func play(t *testing.T, seed uint64, s setting, prepare func(w *world) func() (messages, copies int)) (r result) {
	t.Helper()
	tel()
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, seed, s, 0)
		run := prepare(w)
		time.Sleep(settle)
		w.reset()
		r.messages, r.copies = run()
		time.Sleep(settle)
		if !w.settled() {
			t.Error("Kafka still has work")
		}
		w.check()
		time.Sleep(idleOut)
		r.n = w.counted()
		for u := range w.owned {
			r.tasks += w.store.Rows(u, userlog.KindTask)
			r.ticks += len(w.store.Ticking(u))
			if n := w.store.Unfinished(u); n > 0 {
				t.Errorf("%d unfinished tasks", n)
			}
			if n := w.store.Hints(u); n > 0 {
				t.Errorf("%d hints are left", n)
			}
		}
		w.end()
	})
	return r
}

// chat is one conversation or group, used alone.
type chat struct {
	name    string
	others  int
	away    int // of the others
	group   bool
	web     bool          // everybody has a website too
	read    bool          // each message is read a second after it was sent
	returns bool          // the phone comes back after each message
	every   time.Duration // between two messages
	turns   bool          // both people write
	number  int
}

func (c chat) run(ack delay) func(w *world) func() (int, int) {
	return func(w *world) func() (int, int) {
		people := []*person{w.person(true, c.web, ack)}
		var users []string
		for i := range c.others {
			people = append(people, w.person(i < c.others-c.away, c.web, ack))
		}
		for _, p := range people {
			users = append(users, p.user)
		}
		var group string
		if c.group {
			group = w.group(users...)
		}
		to := func(from, other int) *commonv1.ChatRef {
			if c.group {
				return userlog.Group(group)
			}
			return userlog.Direct(users[other])
		}
		w.say(people[0], to(0, 1))
		if c.turns {
			w.say(people[1], to(1, 0))
		}
		return func() (int, int) {
			for i := range c.number {
				from, other := 0, 1
				if c.turns && i%2 == 1 {
					from, other = 1, 0
				}
				m := w.say(people[from], to(from, other))
				if c.read {
					time.Sleep(time.Second)
					for j, p := range people {
						if j != from && p.online {
							w.read(p.phone, m)
						}
					}
				}
				if c.returns {
					time.Sleep(settle)
					w.connect(people[1].phone)
					time.Sleep(settle)
					w.disconnect(people[1].phone)
				}
				time.Sleep(c.every)
			}
			return c.number, c.number * c.others
		}
	}
}

var chats = []chat{
	{name: "direct, online, alone", others: 1, every: settle, number: 30},
	{name: "direct, online, a message each second", others: 1, every: time.Second, number: 60, turns: true},
	{name: "direct, online, read after a second", others: 1, every: settle, number: 30, read: true},
	{name: "direct, offline, never comes back", others: 1, away: 1, every: settle, number: 30},
	{name: "direct, offline, comes back after each", others: 1, away: 1, every: 0, number: 30, returns: true},
	{name: "direct, both have a website", others: 1, every: settle, number: 30, web: true},
	{name: "direct, one message, then idle", others: 1, every: idleOut, number: 20},
	{name: "group of 10, all online", others: 10, group: true, every: settle, number: 30},
	{name: "group of 10, 1 offline", others: 10, away: 1, group: true, every: settle, number: 30},
	{name: "group of 100, all online", others: 100, group: true, every: settle, number: 30},
	{name: "group of 100, 10 offline", others: 100, away: 10, group: true, every: settle, number: 30},
}

// TestCostOfOneMessage is the reason for the whole change, so it has limits.
func TestCostOfOneMessage(t *testing.T) {
	t.Parallel()
	ack := delay{10 * time.Millisecond, 60 * time.Millisecond}
	for _, c := range chats {
		if c.others == 100 {
			continue // see measure_test.go
		}
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			old, now := play(t, 1, today, c.run(ack)), play(t, 1, split, c.run(ack))
			t.Log(compare(c.name, old, now))
			if now.n["conditional"] > old.n["conditional"] || now.work() > old.work() {
				t.Error("it costs more than before")
			}
			if c.name == chats[0].name && now.per("conditional") > 2.05 {
				t.Errorf("%.2f conditional writes for a message, want 2", now.per("conditional"))
			}
			if !journalWritten() {
				return
			}
			with := play(t, 1, journal, c.run(ack))
			t.Log("journal " + compare(c.name, old, with))
			t.Logf("journal: heavy writes %v", with.heavy())
			// One for each message, and a claim whenever somebody was away for so long
			// that his actor has stopped.
			if rare := with.n["claim"] + with.n["heavy: numbers"]; with.n["heavy: message"] != with.messages || with.n["heavy: other"] > 0 ||
				with.n["conditional"] > with.messages+rare+with.n["heavy: daily check"] || rare > 0 && c.every < idleOut {
				t.Error("the journal makes a heavy write that is neither a message nor rare")
			}
		})
	}
}

// heavy returns the conditional writes by their reason.
func (r result) heavy() counts {
	some := counts{"claim": r.n["claim"]}
	for what, n := range r.n {
		if strings.HasPrefix(what, "heavy: ") {
			some[what] = n
		}
	}
	return some
}

func compare(name string, old, now result) string {
	return fmt.Sprintf("RESULT | %s | %d messages, %d copies | conditional %.2f -> %.2f | ordinary %.2f -> %.2f (ticks %.2f, tasks %.2f, progress %.2f, hints %.2f) | reads %.2f -> %.2f | work %.1f -> %.1f (%+.0f%%) | kafka %.2f -> %.2f | rows changed %.1f -> %.1f | rows left: %d tasks, %d ticks",
		name, old.messages, old.copies, old.per("conditional"), now.per("conditional"), old.per("ordinary"), now.per("ordinary"),
		now.per("ordinary, ticks"), now.per("ordinary, tasks"), now.per("ordinary, progress"), now.per("ordinary, hints"),
		old.per("read"), now.per("read"), old.work(), now.work(), 100*(now.work()/old.work()-1), old.per("kafka"), now.per("kafka"),
		old.per("rows, conditional")+old.per("rows, ordinary"), now.per("rows, conditional")+now.per("rows, ordinary"), now.tasks, now.ticks)
}
