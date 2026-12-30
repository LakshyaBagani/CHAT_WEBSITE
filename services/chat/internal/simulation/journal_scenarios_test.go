package simulation

import (
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// onlyJournal has what only the journal must survive.
var onlyJournal = slices.Concat([]scenario{
	{name: "J01 Kafka is away for three minutes, and copies and ticks go on", play: func(s *scene) {
		web := s.web(s.asha)
		s.connect(web)
		time.Sleep(time.Second)
		s.set(func() { s.faults.down = "kafka" })
		time.Sleep(time.Second)
		m := s.write(5)[4]
		time.Sleep(30 * time.Second)
		s.wantHas(web, m)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
		time.Sleep(150 * time.Second)
		s.set(func() { s.faults.down = "" })
		s.write(2)
	}},
	{name: "J02 Kafka takes half a minute for each record", play: func(s *scene) {
		web := s.web(s.asha)
		s.connect(web)
		s.set(func() { s.kafkaTakes = 30 * time.Second })
		m := s.write(5)[4]
		time.Sleep(25 * time.Second)
		s.wantHas(web, m)
		s.wantTick(s.asha.phone, m, s.ravi, delivered, true)
		time.Sleep(time.Minute)
		s.set(func() { s.kafkaTakes = 2 * time.Millisecond })
	}},
	{name: "J03 the workers are ten minutes behind, and get no more work from that", play: func(s *scene) {
		_, users := s.people(10, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		s.stopConsumers(copies)
		s.stopConsumers(receipts)
		for range 5 {
			s.write(1)
			s.say(s.asha, userlog.Group(group))
		}
		time.Sleep(time.Minute)
		before := s.counted()
		time.Sleep(9 * time.Minute)
		if n := s.counted(); n["direct try"] > 0 || n["kafka"] != before["kafka"] {
			s.t.Errorf("%d direct tries, and %d more records", n["direct try"], n["kafka"]-before["kafka"])
		}
		s.restartConsumers(copies)
		s.restartConsumers(receipts)
	}},
	{name: "J04 ZooKeeper is away for a minute", play: func(s *scene) {
		web := s.web(s.asha)
		s.connect(web)
		s.write(1)
		time.Sleep(time.Second)
		before := s.counted()["claim"]
		s.set(func() { s.faults.down = "zookeeper" })
		s.calls.Go(func() { time.Sleep(time.Minute); s.set(func() { s.faults.down = "" }) })
		began := time.Now()
		list := s.write(20)
		if took := time.Since(began); took > 5*time.Second {
			s.t.Errorf("20 single ticks took %v: they must not wait for ZooKeeper", took)
		}
		time.Sleep(50 * time.Second)
		if n := s.counted()["claim"] - before; n > 0 {
			s.t.Errorf("%d users were claimed again because ZooKeeper did not answer", n)
		}
		time.Sleep(time.Minute)
		s.wantHas(web, list[19])
	}},
	{name: "J05 every look at ZooKeeper takes 1.5 seconds", play: func(s *scene) {
		s.connect(s.web(s.asha))
		time.Sleep(time.Second)
		s.set(func() { s.faults.slowed("zookeeper", 1500*time.Millisecond) })
		s.write(10)
		time.Sleep(40 * time.Second)
		s.set(func() { s.faults.slowed("zookeeper", 0) })
	}},
	{name: "J06 one shard has no master for three minutes", play: func(s *scene) {
		list, users := s.people(30, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		for s.masterOf(list[0]) == s.masterOf(s.asha) || s.masterOf(list[0]) == s.masterOf(s.ravi) {
			list = list[1:]
		}
		lost := s.masterOf(list[0])
		id := s.shardIDOf(lost)
		s.calls.Go(func() { s.orphan(id, 3*time.Minute) })
		time.Sleep(time.Second)
		last := s.say(s.asha, userlog.Group(group))
		for range 4 {
			last = s.say(s.asha, userlog.Group(group))
			s.write(1)
		}
		time.Sleep(20 * time.Second)
		for _, p := range list {
			if s.masterOf(p) != lost { // the others do not wait for that shard
				s.wantMessage(p, last, true)
				s.wantTick(s.asha.phone, last, p, delivered, true)
			}
		}
		s.wantMessage(list[0], last, false)
		time.Sleep(4 * time.Minute)
		s.wantMessage(list[0], last, true)
	}},
	{name: "J07 Redis is emptied while people write", play: func(s *scene) {
		s.calls.Go(func() { time.Sleep(5 * time.Second); s.emptyRedis() })
		s.meanwhile("after ack", killed)
	}},
	{name: "J08 everything that waits in Kafka is lost, and all masters are killed", play: func(s *scene) {
		s.waiting(func() {
			s.forgetTopic(copies)
			s.forgetTopic(receipts)
			for i := range shardCount {
				s.mu.Lock()
				m := s.masters[shardID(i)]
				s.mu.Unlock()
				s.crash(m)
			}
		})
	}},
	{name: "J09 nobody is replaced and nothing fails: one heavy write for each message", play: func(s *scene) {
		_, users := s.people(9, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(10 * time.Second)
		s.reset()
		var last *message
		for range 50 {
			s.write(1)
			last = s.say(s.asha, userlog.Group(group))
			next := s.write(1)[0]
			s.calls.Go(func() { s.readWhenShown(s.ravi.phone, next) })
			time.Sleep(3 * time.Second)
		}
		time.Sleep(5 * time.Second)
		if n := s.counted(); n["heavy: message"] != 150 || n["heavy: other"]+n["heavy: device"]+n["heavy: hidden"] > 0 || n["heavy: numbers"] > 11 || n["direct try"] > 0 {
			s.t.Errorf("150 messages: %v", n)
		}
		s.wantTick(s.asha.phone, last, s.ravi, delivered, false) // he is not in the group
	}},
	{name: "J15 the log of one member takes nothing for a minute", play: func(s *scene) {
		list, users := s.people(40, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		s.set(func() { s.stuck[list[0].user] = time.Now().Add(time.Minute) })
		before := s.counted()
		var last *message
		for range 10 {
			last = s.say(s.asha, userlog.Group(group))
			time.Sleep(time.Second)
		}
		time.Sleep(4 * time.Second)
		for _, p := range list[1:] { // no worker waits for him
			s.wantMessage(p, last, true)
			s.wantTick(s.asha.phone, last, p, delivered, true)
		}
		time.Sleep(16 * time.Second)
		// Those of his shard can be asked once more for each message, and he again and again.
		n := s.counted()
		tries, asked, all := n["direct try"]-before["direct try"], n["asked directly"]-before["asked directly"], n["direct try for everybody"]-before["direct try for everybody"]
		if tries == 0 || tries > 30 || asked > 100 || all != 0 {
			s.t.Errorf("%d direct tries for %d users, and %d for everybody", tries, asked, all)
		}
		time.Sleep(2 * time.Minute)
		s.wantMessage(list[0], last, true)
	}},
	{name: "J16 one server answers after five seconds, for three minutes", play: func(s *scene) {
		list, users := s.people(30, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		// With a log for the group, the server of that log is one that everybody needs, like
		// that of the sender: see J16b.
		slow, log := s.masterOf(s.asha).at, s.masterOf(&person{user: group}).at
		for _, p := range list {
			if at := s.masterOf(p).at; at != slow && (at != log || !s.setting.groupLog) {
				slow = at
				break
			}
		}
		s.set(func() { s.slowAt[slow.addr] = 5 * time.Second })
		before := s.counted()
		var last *message
		for range 20 {
			last = s.say(s.asha, userlog.Group(group))
			time.Sleep(8 * time.Second)
		}
		time.Sleep(20 * time.Second)
		for _, p := range list {
			if s.masterOf(p).at != slow {
				s.wantMessage(p, last, true)
			}
		}
		n := s.counted()
		if tries := n["direct try"] - before["direct try"]; tries == 0 || tries > 60 {
			s.t.Errorf("%d direct tries in three minutes", tries)
		}
		s.set(func() { delete(s.slowAt, slow.addr) })
		time.Sleep(time.Minute)
		for _, p := range list {
			s.wantMessage(p, last, true)
		}
	}},
	{name: "J16b the server with the log of a group answers after five seconds, for three minutes", only: func(at setting) bool { return at.groupLog }, play: func(s *scene) {
		list, users := s.people(10, false)
		group := s.group(append(users, s.asha.user)...)
		for s.masterOf(&person{user: group}).at == s.masterOf(s.asha).at {
			group = s.group(append(users, s.asha.user)...)
		}
		time.Sleep(time.Second)
		slow := s.masterOf(&person{user: group}).at
		s.set(func() { s.slowAt[slow.addr] = 5 * time.Second })
		before := s.counted()
		var all []*message
		for range 20 {
			all = append(all, s.say(s.asha, userlog.Group(group))) // she gets her single ticks
			time.Sleep(8 * time.Second)
		}
		if tries := s.counted()["direct try"] - before["direct try"]; tries == 0 || tries > 60 {
			s.t.Errorf("%d direct tries in three minutes", tries)
		}
		s.set(func() { delete(s.slowAt, slow.addr) })
		time.Sleep(time.Minute)
		for _, p := range list {
			for _, m := range all {
				s.wantMessage(p, m, true)
			}
		}
	}},
	{name: "J17 for two minutes nobody can read who is in a group", play: func(s *scene) {
		list, users := s.people(10, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		first := s.say(s.asha, userlog.Group(group))
		time.Sleep(time.Second)
		s.set(func() { s.holdBack = copies })
		var last *message
		for range 5 {
			last = s.say(s.asha, userlog.Group(group))
		}
		time.Sleep(time.Second)
		s.set(func() { s.noLists = time.Now().Add(2 * time.Minute) })
		s.release()
		time.Sleep(110 * time.Second)
		if n := s.counted()["direct try"]; n == 0 || n > 60 {
			s.t.Errorf("%d direct tries in two minutes", n)
		}
		time.Sleep(50 * time.Second)
		for _, p := range list {
			s.wantMessage(p, first, true)
			s.wantMessage(p, last, true)
			s.wantTick(s.asha.phone, last, p, delivered, true)
		}
	}},
	{name: "J18 the workers are five minutes behind, and all masters are killed", play: func(s *scene) {
		_, users := s.people(10, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		s.stopConsumers(copies)
		s.stopConsumers(receipts)
		for range 10 {
			s.write(1)
			s.say(s.asha, userlog.Group(group))
		}
		time.Sleep(time.Minute)
		before := s.counted()["kafka"]
		for i := range shardCount {
			s.mu.Lock()
			m := s.masters[shardID(i)]
			s.mu.Unlock()
			s.crash(m)
		}
		time.Sleep(4 * time.Minute)
		if n := s.counted(); n["direct try"] > 0 || n["kafka"]-before > 2*before {
			s.t.Errorf("%d direct tries, and %d records after %d", n["direct try"], n["kafka"]-before, before)
		}
		s.restartConsumers(copies)
		s.restartConsumers(receipts)
	}},
},
	each("J10 a copy that is written ", []string{"is lost", "works without an answer", "arrives late"}, func(s *scene, how string) {
		s.connect(s.web(s.asha))
		time.Sleep(time.Second)
		s.at("before "+pointCopy, func(*master) { s.set(func() { s.faults.next["cassandra"] = how }) })
		s.write(3)
	}),
	each("J11 the write of a copy arrives late, and its master is ", []string{string(killed), string(pausedLong), string(pausedMinute)}, func(s *scene, how string) {
		s.connect(s.web(s.asha))
		time.Sleep(time.Second)
		s.at("before "+pointCopy, func(m *master) {
			s.set(func() { s.faults.next["cassandra"] = "arrives late" })
			s.calls.Go(func() { time.Sleep(100 * time.Millisecond); s.stop(change(how))(m) })
		})
		s.write(3)
		time.Sleep(20 * time.Second)
		s.write(3)
	}),
	each("J14 a write is on one replica only, and its master is killed: ", []string{pointCopy, "ticks", "ack", pointIDs, pointDelete, pointFinished}, func(s *scene, what string) {
		s.connect(s.web(s.asha))
		s.write(2)
		time.Sleep(time.Second)
		s.at("before "+what, func(m *master) {
			s.set(func() { s.faults.next["plain"] = "on one replica" })
			s.calls.Go(func() { time.Sleep(100 * time.Millisecond); s.stop(killed)(m) })
		})
		for range 4 {
			s.write(2)
			time.Sleep(10 * time.Second)
		}
	}),
	each("J12 a report ", []string{"is lost", "arrives late"}, func(s *scene, how string) {
		s.connect(s.web(s.asha))
		time.Sleep(time.Second)
		s.at("before "+pointReport, func(*master) { s.set(func() { s.faults.next["report"] = how }) })
		s.write(3)
	}),
	each("J13 a server stops for a minute and goes on, ", around(pointCopy, "ack", "ticks", pointConfirm, pointReport), func(s *scene, point string) {
		s.meanwhile(point, pausedMinute)
	}),
)

func (s *scene) wantHas(d *device, m *message) {
	s.t.Helper()
	if !s.hasShown(d, m.id) {
		s.t.Errorf("a device does not have message %s", m.id)
	}
}
