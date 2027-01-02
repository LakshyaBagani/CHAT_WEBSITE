package simulation

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit/oracle"
)

// TestMatrix plays more cases, one row for each thing that can go wrong. The name
// begins with the row.
func TestMatrix(t *testing.T) {
	t.Parallel()
	for _, s := range modes {
		for _, c := range matrix {
			if c.only == nil || c.only(s.setting) {
				t.Run(s.name+"/"+c.name, func(t *testing.T) { t.Parallel(); c.run(t, s.setting) })
			}
		}
	}
}

// Which servers a scenario is for, or cannot be survived by.
var (
	always         = func(setting) bool { return true }
	noJournal      = func(s setting) bool { return !s.Journal }
	setsAside      = func(s setting) bool { return s.Split.Receipts }
	reservedChange = 520 // ticks after which numbers are set aside again
)

var matrix = slices.Concat([]scenario{
	{name: "M08 the sweep finds a user whom nobody opens", way: slowWay, play: func(s *scene) {
		s.disconnect(s.ravi.phone)
		s.at("after "+pointAppend, s.stop(killed))
		s.sendOnce(s.asha.phone, s.ravi) // the phone is closed before it hears anything
		s.close(s.asha.phone)
		time.Sleep(2 * time.Minute)
		if n := s.counted(); n[s.wayOf(copies)] == 0 || n["kafka notify.push"] == 0 {
			s.t.Errorf("%d copies were passed on, and %d notifications went to Kafka", n[s.wayOf(copies)], n["kafka notify.push"])
		}
	}},
	{name: "M08 a shard comes back to a server, with work of the one between, and nobody connects", way: slowWay, play: func(s *scene) {
		s.disconnect(s.ravi.phone)
		first := s.masterOf(s.ravi) // a direct message is saved for the one who gets it
		id := s.shardIDOf(first)
		s.set(func() { first.over = true })
		first.end(id)
		for _, other := range s.servers {
			if other != first.at {
				s.takeOverBy(id, other)
				break
			}
		}
		time.Sleep(3 * time.Second) // all servers have heard of it: the phone sends only once
		before, back := s.counted(), make(chan struct{})
		s.at("after "+pointAppend, func(m *master) {
			if at := s.shardIDOf(m); at != id {
				s.t.Errorf("the message is saved in %s, and not in %s", at, id)
			}
			s.set(func() { m.dead = true })
			s.calls.Go(m.registry.Close)
			s.calls.Go(func() { time.Sleep(5 * time.Second); s.takeOverBy(id, first.at); close(back) })
		})
		s.sendOnce(s.asha.phone, s.ravi)
		s.close(s.asha.phone)
		select {
		case <-back:
		case <-time.After(time.Minute): // at says that nobody got to the point
		}
		time.Sleep(10 * time.Second) // the first sweep finds it, and not one that comes a minute later
		if n := s.counted(); n[s.wayOf(copies)] == before[s.wayOf(copies)] || n["kafka notify.push"] == before["kafka notify.push"] {
			s.t.Error("nobody has taken up the work")
		}
	}},
	{name: "R02 a phone is closed after it has saved, before it confirms", play: func(s *scene) {
		s.at("after "+pointPush, func(*master) { s.close(s.ravi.phone) })
		m := s.write(1)[0]
		time.Sleep(20 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, false)
		s.connect(s.ravi.phone)
		time.Sleep(5 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
	}},
	{name: "R04 some of many confirmations cannot be saved", play: func(s *scene) {
		list, _ := s.people(20, false)
		time.Sleep(time.Second)
		s.set(func() { s.holdBack = receipts })
		for i, p := range list {
			s.say(p, userlog.Direct(list[(i+1)%len(list)].user))
		}
		s.set(func() { s.faults.some = map[string]int{"store": 2} })
		time.Sleep(400 * time.Millisecond)
		for i := range shardCount { // whoever was not saved is forgotten now
			s.mu.Lock()
			m := s.masters[shardID(i)]
			s.mu.Unlock()
			s.crash(m)
		}
		s.set(func() { s.faults.some = nil; s.holdBack = "" })
		time.Sleep(time.Minute)
		s.releaseSome()
	}},
	{name: "R07 a frame in the middle is lost", breaks: always, play: func(s *scene) {
		// log.ack has one number, so the phone cannot say that something is missing
		// below it. A connection loses only its end, so this needs a fault in the app.
		s.write(2)
		time.Sleep(time.Second)
		s.loseNext(s.ravi.phone, isMessage)
		s.write(2)
	}},
	{name: "R09 a frame with ticks is lost", play: func(s *scene) {
		s.loseNext(s.asha.phone, isTick)
		m := s.write(1)[0]
		time.Sleep(5 * time.Second)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, false)
		time.Sleep(35 * time.Second) // without a new connection
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
	}},
	{name: "R10 the last frame with a message is lost", play: func(s *scene) {
		s.loseNext(s.ravi.phone, isMessage)
		m := s.write(1)[0]
		time.Sleep(5 * time.Second)
		s.wantMessage(s.ravi, m, false)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, false)
		time.Sleep(35 * time.Second)
		s.wantMessage(s.ravi, m, true)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
	}},
	{name: "R10 nobody notices for a while that a connection is dead", play: func(s *scene) {
		s.write(1)
		time.Sleep(time.Second)
		s.set(func() { s.goDeaf(s.ravi.phone) })
		list := s.write(3)
		time.Sleep(time.Second)
		s.wantMessage(s.ravi, list[2], false)
		time.Sleep(time.Minute)
		s.wantMessage(s.ravi, list[2], true)
	}},
	{name: "G06 a confirmation from the first membership comes in the second one", play: func(s *scene) {
		slow := s.person(true, false, delay{20 * time.Second, 20 * time.Second})
		group := s.group(s.asha.user, s.ravi.user, slow.user)
		time.Sleep(time.Second)
		say := func() *message { return s.say(s.asha, userlog.Group(group)) }
		first := say()
		time.Sleep(2 * time.Second)
		s.wantMessage(slow, first, true) // and it has not confirmed it yet
		s.member(group, slow.user, false)
		missed := say()
		time.Sleep(2 * time.Second)
		s.member(group, slow.user, true)
		time.Sleep(20 * time.Second) // now it has
		s.wantTick(s.asha.phone, first, slow, delivered, true)
		s.wantTick(s.asha.phone, missed, slow, delivered, false)
		last := say()
		time.Sleep(25 * time.Second)
		s.wantTick(s.asha.phone, last, slow, delivered, true)
		s.wantMessage(slow, missed, false)
		s.own = true // check wants the missed one, the oracle knows who was a member
	}},
	{name: "G06 a phone that was away for both memberships", play: func(s *scene) {
		group := s.group(s.asha.user, s.ravi.user)
		time.Sleep(time.Second)
		say := func() *message { return s.say(s.asha, userlog.Group(group)) }
		s.disconnect(s.ravi.phone)
		first := say()
		time.Sleep(2 * time.Second)
		s.member(group, s.ravi.user, false)
		missed := say()
		time.Sleep(2 * time.Second)
		s.member(group, s.ravi.user, true)
		last := say()
		time.Sleep(2 * time.Second)
		s.connect(s.ravi.phone)
		time.Sleep(5 * time.Second)
		s.wantMessage(s.ravi, first, true)
		s.wantMessage(s.ravi, missed, false)
		s.wantMessage(s.ravi, last, true)
		s.wantTick(s.asha.phone, last, s.ravi, delivered, true)
		s.own = true
	}},
	{name: "G08 a message while the block is on its way", play: func(s *scene) {
		web := s.web(s.asha)
		s.connect(web)
		s.set(func() { s.staleBy = 3 * time.Second })
		for round := range 10 {
			s.calls.Go(func() { s.block(s.ravi.user, s.asha.user, round%2 == 0) })
			m := s.write(1)[0]
			time.Sleep(5 * time.Second)
			s.mu.Lock()
			has := s.ravi.phone.has[m.id]
			s.mu.Unlock()
			s.wantTick(s.asha.phone, m, s.ravi, delivered, has) // one of the two orders, for everybody
			s.wantTick(web, m, s.ravi, delivered, has)
		}
		if s.counted()["an old list"] == 0 {
			s.t.Error("no answer was old")
		}
		s.own = true
	}},
	{name: "G08 a copy is made from an old list of members", play: func(s *scene) {
		list, users := s.people(4, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		s.set(func() { s.staleBy = 3 * time.Second })
		for range 5 {
			s.calls.Go(func() { s.member(group, list[0].user, false) })
			s.say(s.asha, userlog.Group(group))
			time.Sleep(5 * time.Second)
			s.calls.Go(func() { s.member(group, list[0].user, true) })
			s.say(s.asha, userlog.Group(group))
			time.Sleep(5 * time.Second)
		}
		s.own = true
	}},
},
	each("M08 a server is killed, ", around(pointHint), func(s *scene, point string) {
		s.at(point, s.stop(killed))
		p := s.person(true, false, delay{20 * time.Millisecond, 40 * time.Millisecond}) // nobody has a hint for this one
		s.say(s.asha, userlog.Direct(p.user))
	}),
	each("M08 a hint ", []string{"is lost", "works without an answer", "arrives late"}, func(s *scene, how string) {
		s.at("before "+pointHint, func(*master) { s.set(func() { s.faults.next["store"] = how }) })
		p := s.person(true, false, delay{20 * time.Millisecond, 40 * time.Millisecond})
		s.say(s.asha, userlog.Direct(p.user))
	}),
	for_(setsAside, slices.Concat(
		each("M09 a server is killed, ", around(pointRefill), func(s *scene, point string) {
			s.untilRefill(func() { s.at(point, s.stop(killed)) })
		}),
		each("M09 a server is paused and replaced, ", around(pointRefill), func(s *scene, point string) {
			s.untilRefill(func() { s.at(point, s.stop(pausedLong)) })
		}),
		each("M09 the write that sets numbers aside ", []string{"is lost", "works without an answer", "arrives late"}, func(s *scene, how string) {
			s.untilRefill(func() {
				s.at("before "+pointRefill, func(*master) { s.set(func() { s.faults.next["store"] = how }) })
			})
		}),
	)),
	broken(noJournal, slices.Concat(
		slow(each("B05 Kafka loses one record of ", []string{copies, receipts}, func(s *scene, topic string) {
			web := s.web(s.asha)
			s.connect(web)
			time.Sleep(time.Second)
			s.forgetNext(topic, 1)
			s.write(1)
			time.Sleep(5 * time.Second)
			s.wantForgotten()
		})),
		slow(each("B05 Kafka loses everything that waits in ", []string{copies, receipts}, func(s *scene, topic string) {
			s.connect(s.web(s.asha))
			time.Sleep(time.Second)
			s.set(func() { s.holdBack = topic })
			s.write(5)
			time.Sleep(5 * time.Second)
			s.forgetTopic(topic)
			s.release()
			s.wantForgotten()
		})),
		slow(each("B05 Kafka loses the end of ", []string{copies, receipts}, func(s *scene, topic string) {
			s.connect(s.web(s.asha))
			time.Sleep(time.Second)
			s.stopConsumers(topic)
			s.write(5)
			time.Sleep(5 * time.Second)
			s.forgetEnd(topic)
			s.restartConsumers(topic)
			s.wantForgotten()
		})),
		[]scenario{{name: "B05 Kafka starts with an old disk", way: slowWay, play: func(s *scene) {
			_, users := s.people(5, false)
			group := s.group(append(users, s.asha.user)...)
			time.Sleep(time.Second)
			s.set(func() { s.holdBack = copies })
			s.say(s.asha, userlog.Group(group))
			time.Sleep(5 * time.Second)
			s.forgetBefore(time.Now().Add(-time.Second))
			s.say(s.asha, userlog.Group(group)) // this one stays
			time.Sleep(time.Second)
			s.release()
			s.wantForgotten()
		}}},
	)),
	linkedAround(),
	for_(func(s setting) bool { return s.Journal }, onlyJournal),
)

// around returns the two moments of a point.
func around(points ...string) (list []string) {
	for _, p := range points {
		list = append(list, "before "+p, "after "+p)
	}
	return list
}

func for_(only func(setting) bool, list []scenario) []scenario {
	for i := range list {
		list[i].only = only
	}
	return list
}

// slow makes all of them play through Kafka and ZooKeeper.
func slow(list []scenario) []scenario { return inWay(slowWay, list) }

// fast makes all of them play through the relay, with a store that proves the master.
func fast(list []scenario) []scenario { return inWay(fastWay, list) }

func inWay(w way, list []scenario) []scenario {
	for i := range list {
		list[i].way = w
	}
	return list
}

// slowAt is slow for those that are about one of the points.
func slowAt(list []scenario, points ...string) []scenario {
	for i := range list {
		if slices.ContainsFunc(points, func(p string) bool { return strings.HasSuffix(list[i].name, " "+p) }) {
			list[i].way = slowWay
		}
	}
	return list
}

func broken(breaks func(setting) bool, list []scenario) []scenario {
	for i := range list {
		list[i].breaks = breaks
	}
	return list
}

// sendOnce sends a message to somebody and does not repeat it.
func (s *scene) sendOnce(d *device, to *person) {
	id := s.newID()
	s.seen.Send(oracle.Message{ID: id, Sender: d.user, Device: d.id, To: to.user})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := s.api.Send(ctx, &chatv1.SendRequest{Sender: &chatv1.Sender{UserId: d.user, DeviceId: d.id}, MessageId: id, Chat: userlog.Direct(to.user),
		Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "x"}}}})
	if err == nil {
		s.t.Error("the sender got an answer")
	}
	s.seen.Answered(id, oracle.Unknown, oracle.Position{})
}

// untilRefill lets Asha write and Ravi read until somebody's numbers for ticks are
// nearly used up, calls ready, and goes on until they are set aside again.
func (s *scene) untilRefill(ready func()) {
	for i := range reservedChange {
		if i == 50 {
			ready() // the first ones, of a new user, are behind us
		}
		m := s.write(1)[0]
		time.Sleep(500 * time.Millisecond)
		s.calls.Go(func() { s.readWhenShown(s.ravi.phone, m) })
		time.Sleep(500 * time.Millisecond)
	}
}

func (s *scene) wantForgotten() {
	if s.counted()["forgotten by Kafka"] == 0 {
		s.t.Error("Kafka has lost nothing")
	}
}

// releaseSome is release for a topic in which perhaps nothing has waited.
func (s *scene) releaseSome() (n int) {
	s.mu.Lock()
	list, calls := s.held, s.onHold
	s.held, s.onHold = nil, nil
	s.mu.Unlock()
	for _, r := range list {
		s.append(r)
	}
	for _, goesOn := range calls {
		close(goesOn)
	}
	return len(list) + len(calls)
}

// stopConsumers stops the consumers of a topic. restartConsumers starts them.
func (s *scene) stopConsumers(topic string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.topics[topic].parts {
		p.stop()
	}
}

// linkedAround has R12: a website is linked around the moment at which the shard of its
// user, or of the person to whom the user writes, gets a new master. The website
// must have every message after that, whoever makes the copies.
func linkedAround() (list []scenario) {
	for _, whose := range []string{"the user", "the receiver"} {
		for _, when := range []string{"before", "during", "after"} {
			for _, how := range changes {
				list = append(list, scenario{name: fmt.Sprintf("R12 a website is linked %s the change, the master of %s is %s", when, whose, how), play: func(s *scene) {
					for s.masterOf(s.ravi) == s.masterOf(s.asha) {
						s.ravi = s.person(true, false, delay{20 * time.Millisecond, 40 * time.Millisecond})
					}
					s.write(2)
					time.Sleep(time.Second)
					who := s.asha
					if whose == "the receiver" {
						who = s.ravi
					}
					id := s.shardIDOf(s.masterOf(who))
					write := func() { s.write(1); s.sleep(0, 300*time.Millisecond) }
					var web *device
					if when == "before" {
						web = s.web(s.asha)
						s.connect(web)
						write()
					}
					s.calls.Go(func() { s.faults.changeMaster(id, how) })
					write()
					if when == "during" {
						web = s.web(s.asha)
						s.connect(web)
					}
					for range 20 {
						write()
					}
					if when == "after" {
						time.Sleep(20 * time.Second)
						web = s.web(s.asha)
						s.connect(web)
					}
					for range 5 {
						write()
					}
				}})
			}
		}
	}
	return list
}

// waiting leaves work in every place where it can wait: tasks that Kafka does not
// take, ticks for a phone that is away, messages for another one, and
// confirmations that are not saved. more is called then, and must not take long.
func (s *scene) waiting(more func()) {
	list, _ := s.people(4, false) // the first one has a website
	time.Sleep(time.Second)
	away, sender := list[0], list[1]
	toAway := s.write(2)
	for range 3 { // ticks for the first one, who is away
		s.say(away, userlog.Direct(sender.user))
	}
	s.set(func() { s.holdBack = receipts })
	for range 2 {
		s.say(away, userlog.Direct(sender.user))
	}
	time.Sleep(time.Second)
	for _, d := range away.devices {
		s.disconnect(d)
	}
	s.set(func() { s.holdBack = "" })
	s.releaseSome()
	time.Sleep(2 * time.Second) // they are in the log of the first one now
	s.say(sender, userlog.Direct(away.user))
	s.set(func() { s.faults.down = "kafka" })
	s.write(3)
	for _, p := range list[1:] {
		s.say(p, userlog.Direct(s.ravi.user))
	}
	s.readWhenShown(s.ravi.phone, toAway[1])
	time.Sleep(50 * time.Millisecond) // the last confirmations are in memory only
	more()
	s.set(func() { s.faults.down = "" })
	s.write(3)
	s.say(list[2], userlog.Direct(away.user))
	time.Sleep(30 * time.Second)
	for _, d := range away.devices {
		s.connect(d)
	}
	s.say(sender, userlog.Direct(away.user))
}

// TestOldListsOfBlocksAndMembers is G08 at random: people block each other, and
// leave and join groups, while Redis shows lists that are up to three seconds old.
func TestOldListsOfBlocksAndMembers(t *testing.T) {
	t.Parallel()
	for _, s := range settings {
		for seed := *firstSeed; seed < *firstSeed+*rounds; seed++ {
			t.Run(fmt.Sprintf("%s/%d", s.name, seed), func(t *testing.T) {
				t.Parallel()
				tel()
				synctest.Test(t, func(t *testing.T) { oldLists(t, seed, s.setting) })
			})
		}
	}
}

func oldLists(t *testing.T, seed uint64, s setting) {
	w := newWorld(t, seed, s, 1<<30)
	w.heal()
	w.reads = .3
	w.set(func() { w.staleBy = 3 * time.Second })
	ack := delay{10 * time.Millisecond, 400 * time.Millisecond}
	var people []*person
	var users []string
	for i := range 6 {
		p := w.person(true, i%3 == 0, ack)
		people, users = append(people, p), append(users, p.user)
	}
	group := w.group(users...)
	for i, p := range people[:4] {
		var toGroup, toOther []string
		for range 25 {
			toGroup, toOther = append(toGroup, w.newID()), append(toOther, w.newID())
		}
		pause := func() time.Duration { return w.between(0, 6*time.Second) }
		w.calls.Go(func() { w.outbox(p.phone, userlog.Group(group), toGroup, pause) })
		w.calls.Go(func() { w.outbox(p.phone, userlog.Direct(users[4+i%2]), toOther, pause) })
	}
	in := true
	for end := time.Now().Add(80 * time.Second); time.Now().Before(end); w.sleep(0, 3*time.Second) {
		if w.random(2) == 0 { // the last one only reads, so nobody is refused
			in = !in
			w.member(group, users[5], in)
			continue
		}
		key := [2]string{users[4+w.random(2)], users[w.random(4)]}
		w.mu.Lock()
		on := !w.blocked[key]
		w.mu.Unlock()
		w.block(key[0], key[1], on)
	}
	time.Sleep(5 * time.Minute)
	if !w.settled() {
		t.Error("Kafka still has work")
	}
	if w.counted()["an old list"] == 0 {
		t.Error("no answer was old")
	}
	w.judge(oracle.Rules{Deadline: time.Minute})
	time.Sleep(2 * idleOut)
	w.checkRows()
	w.end()
}

// TestCrashPoints stops a whole server at every exact point, in each mode. With
// today's switches one seed is enough.
func TestCrashPoints(t *testing.T) {
	t.Parallel()
	points := []string{pointClaim, pointLoad, pointAppend, pointAnswer, pointHint, pointConfirm, pointPublish, pointPush, pointCursor, pointIDs, pointDelete}
	plain := []string{pointPlain, pointFinished, pointRefill}
	for _, s := range modes {
		list, seeds := points, uint64(1)
		if s.Split.Read {
			list, seeds = append(slices.Clone(points), plain...), *pointSeeds
		}
		if s.Journal {
			list = append(list, pointCopy, pointReport, pointDirect)
		}
		relay := []string{pointRelayCopy, pointRelayTick, pointGathered, pointDirect}
		if s.bk {
			relay = append(relay, pointProof)
		}
		for _, how := range []change{killed, pausedLong} {
			stop := func(s *scene, point string) {
				s.calls.Go(func() { // somebody new, and a new master, so that every point is reached
					time.Sleep(3 * time.Second)
					s.say(s.asha, userlog.Direct(s.person(true, true, delay{20 * time.Millisecond, 300 * time.Millisecond}).user))
					s.faults.changeMaster(shardID(1), handedOver)
				})
				if strings.HasSuffix(point, pointDirect) { // Kafka or the relay loses something, so a master must do it
					s.forgetNext(copies, 5)
					s.forgetNext(receipts, 5)
				}
				s.meanwhile(point, how)
			}
			cases := slowAt(each("a server is "+string(how)+", ", around(list...), stop), pointConfirm, pointPublish, pointDirect)
			if s.Journal {
				cases = append(cases, fast(each("with the relay, a server is "+string(how)+", ", around(relay...), stop))...)
			}
			for _, c := range cases {
				for seed := range seeds {
					t.Run(fmt.Sprintf("%s/%s/%d", s.name, c.name, *firstSeed+seed), func(t *testing.T) { t.Parallel(); c.runSeed(t, s.setting, *firstSeed+seed) })
				}
			}
		}
	}
}

// TestAWorldTellsItsStory shows that a world that fails says when, where and to
// whom something went wrong, and that this can be read.
func TestAWorldTellsItsStory(t *testing.T) {
	t.Parallel()
	tel()
	synctest.Test(t, func(t *testing.T) {
		n := &witness{TB: t}
		whateverFails(n, 3, split, func(w *world) {
			w.set(func() {
				w.forget("loses all copies", func(r *kgo.Record) bool { return r.Topic == copies })
				w.loseNext[copies] = 20
			})
		})
		story := ""
		for _, l := range n.logs {
			if strings.HasPrefix(l, "the story") {
				story = l
			}
		}
		lines := strings.Split(story, "\n")
		if !n.harm() || len(lines) < 10 || len(lines) > storyLines+1 {
			t.Fatalf("harm %t, %d lines:\n%s", n.harm(), len(lines), story)
		}
		if !slices.ContainsFunc(lines, func(l string) bool { return strings.Contains(l, "loses a record of "+copies) }) {
			t.Errorf("the story does not say that Kafka lost records:\n%s", story)
		}
		t.Log(story)
	})
}
