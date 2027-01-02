package simulation

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit/oracle"
)

const (
	delivered = chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED
	wasRead   = chatv1.ReceiptKind_RECEIPT_KIND_READ
	copies    = "chat.copies"
	receipts  = "chat.receipts"
)

// scene is a small world in which one exact thing goes wrong.
type scene struct {
	*world
	asha, ravi *person // each has a phone that is online
	reach      []string
	own        bool // it has checked the messages and ticks itself
}

// TestScenarios plays scenarios that are named by their number. Each
// one ends with the check that everybody has every message once and in order,
// that every tick is there and true, and that nothing unfinished is left.
func TestScenarios(t *testing.T) {
	t.Parallel()
	for _, s := range modes {
		for _, c := range scenarios {
			if c.only == nil || c.only(s.setting) {
				t.Run(fmt.Sprintf("%s/%s", s.name, c.name), func(t *testing.T) { t.Parallel(); c.run(t, s.setting) })
			}
		}
	}
}

// run plays a scenario in a world of its own.
func (c scenario) run(t *testing.T, s setting) { c.runSeed(t, s, 7) }

func (c scenario) runSeed(t *testing.T, s setting, seed uint64) {
	tel()
	synctest.Test(t, func(t *testing.T) {
		if c.breaks == nil || !c.breaks(s) {
			c.playIn(t, s, seed)
			return
		}
		n := &witness{TB: t}
		c.playIn(n, s, seed)
		if !n.harm() {
			t.Errorf("nobody missed anything, so this shows nothing: %q", n.said)
		} else {
			t.Logf("as expected: %.300s", n.said[0])
		}
	})
}

func (c scenario) playIn(t testing.TB, s setting, seed uint64) {
	s.way = c.way
	w := newWorld(t, seed, s, 1<<30)
	w.faults.next = map[string]string{}
	w.heal()
	quick := delay{20 * time.Millisecond, 40 * time.Millisecond}
	sc := &scene{world: w, asha: w.person(true, false, quick), ravi: w.person(true, false, quick)}
	time.Sleep(time.Second)
	c.play(sc)
	time.Sleep(time.Minute)
	for _, d := range w.usable() {
		w.connectIfOffline(d)
	}
	time.Sleep(3 * time.Minute)
	for _, point := range sc.reach {
		if w.counted()["reached "+point] == 0 {
			t.Errorf("nothing got to the point %q", point)
		}
	}
	if !w.settled() {
		t.Error("Kafka still has work")
	}
	if sc.own {
		w.judge(oracle.Rules{Deadline: time.Minute})
	} else {
		w.check()
	}
	time.Sleep(2 * idleOut)
	w.checkRows()
	w.end()
}

// at calls f when something gets to a point, and wants that it gets there.
func (s *scene) at(point string, f func(m *master)) {
	s.reach = append(s.reach, point)
	s.when(point, f)
}

// crash kills the process of a master. Another one takes over when ZooKeeper
// notices it.
func (s *scene) crash(m *master) {
	id := s.shardIDOf(m)
	s.set(func() { m.dead = true })
	s.calls.Go(m.registry.Close)
	s.calls.Go(func() { s.sleep(5*time.Second, 10*time.Second); s.takeOver(id) })
}

func (w *world) shardIDOf(m *master) shardroute.ShardID {
	w.mu.Lock()
	defer w.mu.Unlock()
	for id, now := range w.masters {
		if now == m {
			return id
		}
	}
	panic("not a master now")
}

func (w *world) gone(m *master) bool { w.mu.Lock(); defer w.mu.Unlock(); return m.dead }

func (w *world) masterOf(p *person) *master {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.masters[w.shardOf(must(userlog.ParseID[userlog.UserID](p.user)))]
}

// pauseLong stops the process of a master for longer than its session. It goes on
// after another one has taken over.
func (s *scene) pauseLong(m *master) {
	id := s.shardIDOf(m)
	s.calls.Go(func() { s.faults.changeMaster(id, pausedLong) })
	for { // it is paused when this returns
		s.mu.Lock()
		yes := m.paused != nil
		s.mu.Unlock()
		if yes {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// stop pauses the whole process of a master for longer than its session, or kills
// it. The other servers take over everything that it had.
func (s *scene) stop(how change) func(m *master) {
	return func(m *master) {
		for { // it is gone when this returns
			if terms := s.faults.beginStop(m.at, how, true); terms != nil {
				s.calls.Go(func() { s.faults.finishStop(m.at, how, terms) })
				return
			}
			s.mu.Lock()
			gone := m.at.dead
			s.mu.Unlock()
			if gone {
				return
			}
			time.Sleep(10 * time.Millisecond) // until another server can take over
		}
	}
}

// restartConsumers stops all consumers of a topic without a commit.
func (s *scene) restartConsumers(topic string) {
	s.mu.Lock()
	parts := s.topics[topic].parts
	s.mu.Unlock()
	for _, p := range parts {
		s.mu.Lock()
		stop := p.stop
		s.mu.Unlock()
		stop()
		p.start()
	}
}

// again gives all records of a topic to it again.
func (s *scene) again(topic string) {
	if s.setting.relayed() {
		s.giveAgain(topic)
		return
	}
	s.mu.Lock()
	var list []*kgo.Record
	for _, p := range s.topics[topic].parts {
		for _, r := range s.kept(p.records) {
			again := *r // a record of its own: Kafka gives it a new place
			list = append(list, &again)
		}
	}
	s.mu.Unlock()
	if len(list) == 0 {
		s.t.Errorf("no records of %s", topic)
	}
	for _, r := range list {
		s.append(r)
	}
}

func (s *scene) release() {
	s.set(func() { s.holdBack = "" })
	if s.releaseSome() == 0 {
		s.t.Error("nothing was held back")
	}
}

// write sends n messages from Asha to Ravi.
func (s *scene) write(n int) (list []*message) {
	for range n {
		list = append(list, s.say(s.asha, userlog.Direct(s.ravi.user)))
	}
	return list
}

// readWhenShown lets somebody read a message. People read what they see, so a
// read tick for a message that the device does not show yet would be false.
func (s *scene) readWhenShown(d *device, m *message) {
	for range 2400 { // two minutes
		if s.hasShown(d, m.id) {
			s.read(d, m)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	s.t.Errorf("message %s never came, so nobody can read it", m.id)
}

func (s *scene) wantTick(d *device, m *message, from *person, kind chatv1.ReceiptKind, want bool) {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	chat := from.user
	if s.groups[m.chat] != nil {
		chat = m.chat
	}
	if has := d.ticks[tick{chat, from.user, kind}].Has(m.at); has != want {
		s.t.Errorf("tick %v of a message: %t, want %t", kind, has, want)
	}
}

func (s *scene) wantMessage(p *person, m *message, want bool) {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range p.devices {
		if d.has[m.id] != want {
			s.t.Errorf("a device has the message: %t, want %t", d.has[m.id], want)
		}
	}
}

// people makes n more people. One of every tenth is offline.
func (s *scene) people(n int, someOffline bool) (list []*person, users []string) {
	for i := range n {
		p := s.person(!someOffline || i%10 != 9, i%4 == 0, delay{20 * time.Millisecond, 300 * time.Millisecond})
		list, users = append(list, p), append(users, p.user)
	}
	return list, users
}

func (s *scene) web(p *person) *device {
	d := s.addDevice(p.user, true, func() time.Duration { return 30 * time.Millisecond })
	p.devices = append(p.devices, d)
	return d
}

type scenario struct {
	name string
	play func(s *scene)
	// breaks, if set, says for which switches the check must complain: they cannot
	// survive this. A run that finds no harm there fails.
	breaks func(setting) bool
	// only, if set, says for which switches it can be played.
	only func(setting) bool
	// way, if set, is the only one in which it makes sense.
	way way
}

var scenarios = slices.Concat([]scenario{
	{name: "01 crash before the message is saved", play: func(s *scene) {
		s.at("before message", s.crash)
		s.write(3)
	}},
	{name: "02 crash after it is saved, before the single tick", play: func(s *scene) {
		s.at("after message", s.crash)
		s.write(3)
	}},
	{name: "03 again after a lost single tick", play: func(s *scene) {
		id := s.newID()
		chat := userlog.Direct(s.ravi.user)
		lost, err := s.api.Send(context.Background(), &chatv1.SendRequest{Sender: &chatv1.Sender{UserId: s.asha.user, DeviceId: s.asha.phone.id},
			MessageId: id, Chat: chat, Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "x"}}}})
		if err != nil || lost.Result != chatv1.SendResult_SEND_RESULT_SAVED {
			s.t.Fatal(lost, err)
		}
		time.Sleep(20 * time.Second) // the phone has not heard it
		s.send(s.asha.phone, chat, id, "")
		if s.sent[id].at.SavedAtMs != lost.SavedAtMs {
			s.t.Error("the second answer has another time")
		}
	}},
	{name: "04 a message is sent many times", way: slowWay, play: func(s *scene) {
		id, chat := s.newID(), userlog.Direct(s.ravi.user)
		for range 5 {
			s.calls.Go(func() { s.send(s.asha.phone, chat, id, "") })
		}
		time.Sleep(10 * time.Second)
		s.send(s.asha.phone, chat, id, "")
		if n := s.counted()[s.wayOf(copies)]; n != 1 {
			s.t.Errorf("%d copies were passed on", n)
		}
	}},
	{name: "14 delivered arrives after read", way: slowWay, play: func(s *scene) {
		s.set(func() { s.holdBack = receipts })
		m := s.write(1)[0]
		time.Sleep(2 * time.Second) // delivered waits in Kafka
		s.set(func() { s.holdBack = "" })
		s.read(s.ravi.phone, m)
		time.Sleep(2 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, wasRead, true)
		s.release()
		time.Sleep(2 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, wasRead, true)
	}},
	{name: "10 the same receipt many times", way: slowWay, play: func(s *scene) {
		m := s.write(3)[2]
		time.Sleep(time.Second)
		s.read(s.ravi.phone, m)
		time.Sleep(time.Second)
		for range 4 {
			s.again(receipts)
			time.Sleep(time.Second)
		}
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
		s.wantTick(s.asha.phone, m, s.ravi, wasRead, true)
	}},
	{name: "15 an old worker does a finished task again", way: slowWay, play: func(s *scene) {
		s.at("before "+s.wayOf(receipts), s.pauseLong) // the new master finishes it first
		s.write(2)
		time.Sleep(time.Minute)
		n := s.counted()
		if n[s.wayOf(receipts)] < 2 || s.setting.relayed() && n["given by an old master"] == 0 {
			s.t.Errorf("%d receipts, %d from an old master: nobody did it twice", n[s.wayOf(receipts)], n["given by an old master"])
		}
	}},
	{name: "16 a finished task that is not deleted yet", play: func(s *scene) {
		s.write(1)
		time.Sleep(5 * time.Second)
		if s.setting.Journal {
			time.Sleep(35 * time.Second) // the number of the last finished one waits for another write
		}
		before := s.counted()["kafka"]
		s.crash(s.masterOf(s.ravi))
		if a := s.masterOf(s.asha); !s.gone(a) {
			s.crash(a)
		}
		time.Sleep(3 * time.Minute) // with a sweep
		if n := s.counted()["kafka"]; n != before {
			s.t.Errorf("%d finished tasks were done again", n-before)
		}
	}},
	{name: "17 the sender's phone is online, the website offline", play: func(s *scene) {
		web := s.web(s.asha)
		m := s.write(2)[1]
		time.Sleep(5 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
		s.wantTick(web, m, s.ravi, delivered, false)
		s.connect(web)
		time.Sleep(5 * time.Second)
		s.wantTick(web, m, s.ravi, delivered, true)
	}},
	{name: "18 the sender's website is online, the phone offline", way: slowWay, play: func(s *scene) {
		web := s.web(s.asha)
		s.connect(web)
		time.Sleep(time.Second)
		s.set(func() { s.holdBack = receipts })
		m := s.write(2)[1]
		time.Sleep(2 * time.Second)
		s.disconnect(s.asha.phone)
		time.Sleep(time.Second)
		s.release()
		time.Sleep(5 * time.Second)
		s.wantTick(web, m, s.ravi, delivered, true)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, false)
		s.connect(s.asha.phone)
		time.Sleep(5 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
	}},
	{name: "19 both devices of the sender are offline", way: slowWay, play: func(s *scene) {
		web := s.web(s.asha)
		s.set(func() { s.holdBack = receipts })
		m := s.write(2)[1]
		time.Sleep(2 * time.Second)
		s.disconnect(s.asha.phone)
		time.Sleep(time.Second)
		s.release()
		time.Sleep(20 * time.Minute) // nobody of them is in memory any more
		for _, d := range []*device{web, s.asha.phone} {
			s.wantTick(d, m, s.ravi, delivered, false)
			s.connect(d)
			time.Sleep(5 * time.Second)
			s.wantTick(d, m, s.ravi, delivered, true)
		}
	}},
	{name: "20 both devices of the sender are online", play: func(s *scene) {
		web := s.web(s.asha)
		s.connect(web)
		time.Sleep(time.Second)
		m := s.write(2)[1]
		time.Sleep(5 * time.Second)
		s.wantTick(web, m, s.ravi, delivered, true)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
	}},
	{name: "21 the receiver has two devices", play: func(s *scene) {
		web := s.web(s.ravi)
		m := s.write(1)[0]
		time.Sleep(5 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true) // one device is enough
		s.connect(web)
		time.Sleep(5 * time.Second)
		s.wantMessage(s.ravi, m, true)
		s.read(web, m)
		time.Sleep(5 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, wasRead, true)
	}},
	{name: "22 the sender's phone goes offline while it gets ticks", play: func(s *scene) {
		s.at("after ticks", func(*master) { s.disconnect(s.asha.phone) })
		m := s.write(1)[0]
		time.Sleep(30 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, false)
		s.connect(s.asha.phone)
		time.Sleep(5 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
	}},
	{name: "23 a phone confirms, but entries in between are missing", play: func(s *scene) {
		s.disconnect(s.ravi.phone)
		time.Sleep(time.Second)
		list := s.write(5)
		time.Sleep(time.Second)
		s.set(func() { s.tearOff = 3 }) // it gets two of the five
		s.connect(s.ravi.phone)
		time.Sleep(30 * time.Second)
		s.wantMessage(s.ravi, list[4], false)
		s.wantTick(s.asha.phone, list[4], s.ravi, delivered, false)
		s.connect(s.ravi.phone)
		time.Sleep(5 * time.Second)
		s.wantTick(s.asha.phone, list[4], s.ravi, delivered, true)
	}},
	{name: "24 offline for ten days", play: func(s *scene) {
		s.disconnect(s.ravi.phone)
		list := s.write(300)
		time.Sleep(10 * 24 * time.Hour)
		s.connect(s.ravi.phone)
		s.disconnect(s.asha.phone)
		time.Sleep(time.Minute)
		s.wantMessage(s.ravi, list[299], true)
		time.Sleep(10 * 24 * time.Hour)
		s.connect(s.asha.phone)
		time.Sleep(time.Minute)
		s.wantTick(s.asha.phone, list[299], s.ravi, delivered, true)
	}},
	{name: "25 masters are killed while people write", play: func(s *scene) {
		s.calls.Go(func() {
			for range 4 {
				time.Sleep(6 * time.Second)
				s.crash(s.masterOf(s.ravi))
				if a := s.masterOf(s.asha); !s.gone(a) {
					s.crash(a)
				}
				time.Sleep(12 * time.Second)
			}
		})
		for range 60 {
			m := s.write(1)[0]
			s.calls.Go(func() { s.readWhenShown(s.ravi.phone, m) })
			time.Sleep(time.Second)
		}
	}},
	{name: "26+27 a master is paused, replaced and goes on", play: func(s *scene) {
		s.at("before ticks", s.pauseLong)
		for range 30 {
			s.write(1)
			time.Sleep(time.Second)
		}
	}},
	{name: "26+27 a master is paused between saving a tick and asking ZooKeeper", play: func(s *scene) {
		s.at("after ticks", s.pauseLong)
		for range 30 {
			s.write(1)
			time.Sleep(time.Second)
		}
	}},
	{name: "28 a new master while acks wait", play: func(s *scene) {
		before := s.counted()["ack"]
		s.calls.Go(func() {
			for s.counted()["ack"] == before {
				time.Sleep(5 * time.Millisecond)
			}
			time.Sleep(5 * time.Millisecond)
			s.crash(s.masterOf(s.ravi))
		})
		s.write(3)
	}},
	{name: "29 a new master while a receipt is on its way to Kafka", play: func(s *scene) {
		s.set(func() { s.kafkaTakes = 300 * time.Millisecond })
		s.at("after ack", func(m *master) {
			s.calls.Go(func() { time.Sleep(150 * time.Millisecond); s.crash(m) })
		})
		s.write(3)
	}},
	{name: "37 the store is down for 20 seconds", play: func(s *scene) { s.outage("store") }},
	{name: "38 Kafka is down for 20 seconds", play: func(s *scene) { s.outage("kafka") }},
	{name: "39 more messages for one person than can be saved", play: func(s *scene) {
		others, _ := s.people(600, false)
		time.Sleep(time.Second)
		s.reset()
		s.set(func() { s.writeTakes = 500 * time.Millisecond })
		end := time.Now().Add(time.Minute)
		for _, p := range others {
			s.calls.Go(func() {
				for time.Now().Before(end) {
					s.say(p, userlog.Direct(s.ravi.user))
				}
			})
		}
		time.Sleep(time.Until(end))
		s.set(func() { s.writeTakes = 0 })
		if s.counted()["refused"] == 0 {
			s.t.Error("no message was refused; the test has shown nothing")
		}
	}},
	{name: "40 all processes are killed with acks in memory", play: func(s *scene) {
		others, _ := s.people(20, false)
		time.Sleep(time.Second)
		for i, p := range others {
			s.say(p, userlog.Direct(others[(i+1)%len(others)].user))
		}
		time.Sleep(60 * time.Millisecond)
		for i := range shardCount {
			s.mu.Lock()
			m := s.masters[shardID(i)]
			s.mu.Unlock()
			s.crash(m)
		}
	}},
	{name: "43 one shard is away while a group gets its copies", play: func(s *scene) {
		list, users := s.people(30, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		s.crash(s.masterOf(list[0]))
		s.say(s.asha, userlog.Group(group))
	}},
	{name: "44 a group gets its copies again", way: slowWay, play: func(s *scene) {
		_, users := s.people(20, true)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		for range 3 {
			s.say(s.asha, userlog.Group(group))
		}
		if s.setting.relayed() {
			s.at("before "+pointRelayCopy, func(*master) { s.set(func() { s.faults.next[pointRelayCopy] = "arrives twice" }) })
		} else {
			s.at("after the consumer of "+copies, func(*master) { s.restartConsumers(copies) })
		}
		s.say(s.asha, userlog.Group(group))
		time.Sleep(5 * time.Second)
		s.again(copies)
		time.Sleep(5 * time.Second)
		s.again(receipts)
	}},
	{name: "45 members change while the copies wait", way: slowWay, play: func(s *scene) {
		membersChange(s, func(group, left, came string) {
			s.stay(group, left, false)
			s.versions[group]++
			s.stay(group, came, true)
			s.versions[group]++
		}, !s.setting.Journal) // without the journal only the clocks count, and he came one second later
	}},
	// Of a member without a known time to join, everybody assumes that he was there.
	{name: "45b members change, and nobody knows when they joined", way: slowWay, play: func(s *scene) { membersChange(s, func(string, string, string) {}, true) }},
	{name: "46 the receiver blocks the sender during delivery", play: func(s *scene) {
		s.at("after message", func(*master) {
			s.calls.Go(func() { s.block(s.ravi.user, s.asha.user, true) })
		})
		before := s.write(1)[0]
		time.Sleep(time.Second)
		hidden := s.write(1)[0]
		time.Sleep(5 * time.Second)
		s.own = true
		s.wantMessage(s.ravi, before, true) // Chat had accepted it
		s.wantTick(s.asha.phone, before, s.ravi, delivered, true)
		s.wantMessage(s.ravi, hidden, false)
		s.wantTick(s.asha.phone, hidden, s.ravi, delivered, false)
	}},
	{name: "46b the receiver takes the block back", play: func(s *scene) {
		block := func(on bool) { s.block(s.ravi.user, s.asha.user, on) }
		web := s.web(s.asha)
		first := s.write(1)[0]
		time.Sleep(time.Second)
		s.disconnect(s.ravi.phone)
		waits := s.write(1)[0]
		block(true)
		hidden := s.write(3)
		block(false)
		s.disconnect(web) // it gets both ticks later, at once
		last := s.write(1)[0]
		s.connect(s.ravi.phone)
		time.Sleep(5 * time.Second)
		s.read(s.ravi.phone, last)
		time.Sleep(5 * time.Second)
		s.connect(web)
		time.Sleep(5 * time.Second)
		s.own = true
		for _, d := range []*device{s.asha.phone, web} {
			for _, m := range []*message{first, waits, last} {
				s.wantMessage(s.ravi, m, true)
				s.wantTick(d, m, s.ravi, delivered, true)
				s.wantTick(d, m, s.ravi, wasRead, true)
			}
			for _, m := range hidden {
				s.wantMessage(s.ravi, m, false)
				s.wantTick(d, m, s.ravi, delivered, false)
				s.wantTick(d, m, s.ravi, wasRead, false)
			}
		}
	}},
	{name: "47 ticks of a group after everybody comes back", play: func(s *scene) {
		list, users := s.people(10, false)
		group := s.group(append(users, s.asha.user)...)
		for _, p := range list {
			for _, d := range p.devices {
				s.disconnect(d)
			}
		}
		time.Sleep(time.Second)
		m := s.say(s.asha, userlog.Group(group))
		s.disconnect(s.asha.phone)
		time.Sleep(10 * time.Minute)
		for _, p := range list {
			for _, d := range p.devices {
				s.connect(d)
			}
			s.sleep(0, 5*time.Second)
			s.readWhenShown(p.phone, m)
		}
		time.Sleep(10 * time.Minute)
		s.connect(s.asha.phone)
		time.Sleep(5 * time.Second)
		for _, p := range list {
			s.wantTick(s.asha.phone, m, p, delivered, true)
			s.wantTick(s.asha.phone, m, p, wasRead, true)
		}
	}},
},
	each("05 a write of a message ", []string{"is lost", "works without an answer", "arrives late"}, func(s *scene, how string) {
		s.at("before message", func(*master) { s.set(func() { s.faults.next["store"] = how }) })
		s.write(3)
	}),
	each("06 crash before the ack is saved ", []string{"one message", "ten messages"}, func(s *scene, how string) {
		s.at("before ack", s.crash)
		if how == "ten messages" {
			s.write(10)
		} else {
			s.write(1)
		}
	}),
	slowAt(each("P a whole server is paused, replaced and goes on, ", stops, func(s *scene, point string) { s.meanwhile(point, pausedLong) }), "kafka "+copies, "kafka "+receipts),
	slowAt(each("P a whole server is killed, ", stops, func(s *scene, point string) { s.meanwhile(point, killed) }), "kafka "+copies, "kafka "+receipts),
	slow(crashes("07 crash after the ack is saved, before Kafka", "before kafka "+receipts)),
	slow(crashes("08 crash after Kafka has the receipt, before it is noted", "after kafka "+receipts)),
	crashes("08 crash before the finished task is saved", "before tasks"),
	crashes("16 crash after the finished task is saved", "after tasks"),
	crashes("11 crash of the sender's master before the tick is saved", "before ticks"),
	crashes("13 crash after the tick is saved, before the sender gets it", "after ticks"),
	slow(each("09 a receipt in Kafka ", []string{"works without an answer", "arrives late", "is lost"}, func(s *scene, how string) {
		s.at("before kafka "+receipts, func(*master) { s.set(func() { s.faults.next["kafka"] = how }) })
		s.write(3)
	})),
	each("05 a tick ", []string{"is lost", "works without an answer", "arrives late"}, func(s *scene, how string) {
		s.at("before ticks", func(*master) { s.set(func() { s.faults.next["store"] = how }) })
		s.write(3)
	}),
	each("05 the check after a tick ", []string{"is lost", "works without an answer", "takes long"}, func(s *scene, how string) {
		s.at("after ticks", func(*master) { s.set(func() { s.faults.next["zookeeper"] = how }) })
		s.write(3)
	}),
	slow(each("11+12 the consumer stops ", []string{"before", "after"}, func(s *scene, when string) {
		for _, topic := range []string{copies, receipts} {
			s.at(when+" the consumer of "+topic, func(*master) { s.restartConsumers(topic) })
		}
		m := s.write(3)[2]
		time.Sleep(5 * time.Second)
		s.read(s.ravi.phone, m)
	})),
	each("41+42 a group with others: ", []string{"10", "100", "500", "1000"}, func(s *scene, size string) {
		var n int
		_, _ = fmt.Sscan(size, &n)
		list, users := s.people(n, true)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		var last *message
		for range 3 {
			last = s.say(s.asha, userlog.Group(group))
		}
		time.Sleep(time.Minute)
		for i, p := range list {
			s.wantTick(s.asha.phone, last, p, delivered, i%10 != 9)
		}
	}),
)

// stops are the points at which a whole server stops.
var stops = []string{"before message", "after message", "before ack", "before ticks", "after ticks", "before tasks",
	"before kafka " + copies, "after kafka " + receipts}

// meanwhile lets twelve people write in a circle and in a group, so that every
// server has work of its own and calls to the others.
func (s *scene) meanwhile(point string, how change) {
	list, users := s.people(12, false)
	group := s.group(users...)
	time.Sleep(time.Second)
	s.at(point, s.stop(how))
	pause := func() time.Duration { return 2 * time.Second }
	for i, p := range list {
		for _, chat := range []*commonv1.ChatRef{userlog.Direct(users[(i+1)%len(users)]), userlog.Group(group)} {
			var ids []string
			for range 10 {
				ids = append(ids, s.newID())
			}
			s.calls.Go(func() { s.outbox(p.phone, chat, ids, pause) })
		}
	}
	time.Sleep(40 * time.Second)
}

func (s *scene) outage(of string) {
	s.write(2)
	s.set(func() { s.faults.down = of })
	s.calls.Go(func() { time.Sleep(20 * time.Second); s.set(func() { s.faults.down = "" }) })
	for range 10 {
		s.write(1)
		time.Sleep(3 * time.Second)
	}
}

// membersChange lets one person leave a group and another one join it, while a message
// is saved and nobody has it. note is called with the lock when the list changes; late
// tells whether the one who came after the message gets it.
func membersChange(s *scene, note func(group, left, came string), late bool) {
	list, users := s.people(5, false)
	group := s.group(s.asha.user, users[0], users[1], users[2])
	time.Sleep(time.Second)
	first := s.say(s.asha, userlog.Group(group))
	time.Sleep(5 * time.Second)
	s.set(func() { s.holdBack = copies })
	second := s.say(s.asha, userlog.Group(group))
	time.Sleep(time.Second)
	left, came := s.seen.Members(group, users[2], false), s.seen.Members(group, users[3], true)
	s.set(func() {
		s.groups[group] = []string{s.asha.user, users[0], users[1], users[3]}
		note(group, users[2], users[3])
	})
	left()
	came()
	s.release()
	time.Sleep(5 * time.Second)
	s.own = true
	for i, want := range []bool{true, true, false, late, false} {
		s.wantMessage(list[i], second, want)
		s.wantMessage(list[i], first, i < 3)
		s.wantTick(s.asha.phone, first, list[i], delivered, i < 3 || want) // see websocket.md: a tick is a position
		s.wantTick(s.asha.phone, second, list[i], delivered, want)
	}
}

func each(name string, ways []string, play func(s *scene, how string)) (list []scenario) {
	for _, how := range ways {
		list = append(list, scenario{name: name + how, play: func(s *scene) { play(s, how) }})
	}
	return list
}

// crashes kills the first master that gets to a point, during a delivered and
// during a read tick.
func crashes(name, point string) []scenario {
	return []scenario{
		{name: name + ", delivered", play: func(s *scene) {
			s.at(point, s.crash)
			s.write(3)
		}},
		{name: name + ", read", play: func(s *scene) {
			m := s.write(3)[2]
			time.Sleep(5 * time.Second)
			s.at(point, s.crash)
			s.read(s.ravi.phone, m)
		}},
	}
}
