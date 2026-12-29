//go:build measure

package simulation

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

var ackTimes = []struct {
	name string
	delay
}{
	{"acks after 10-60 ms", delay{10 * time.Millisecond, 60 * time.Millisecond}},
	{"acks after 150 ms", delay{151 * time.Millisecond, 165 * time.Millisecond}},
	{"acks after 300-500 ms", delay{300 * time.Millisecond, 500 * time.Millisecond}},
}

// TestCostOfEachChat counts one conversation or group alone, on the same traffic
// with today's writes and with the new ones.
func TestCostOfEachChat(t *testing.T) {
	for _, ack := range ackTimes {
		for _, c := range chats {
			t.Run(ack.name+"/"+c.name, func(t *testing.T) {
				t.Parallel()
				old, now := play(t, 1, today, c.run(ack.delay)), play(t, 1, split, c.run(ack.delay))
				t.Log(compare(ack.name+" | "+c.name, old, now))
			})
		}
	}
}

// mix is the planned traffic: 80% direct, 18% to 10 others and 2% to 100 others,
// and 90% of the people online. Each person writes about every 50 seconds.
type mix struct {
	name  string
	reads float64 // share of the messages that somebody online marks as read
	web   int     // one of so many people also has a website; 0: nobody
	rate  int     // messages a second
}

const mixUsers = 1010

func (x mix) run(ack delay) func(w *world) func() (int, int) {
	return func(w *world) func() (int, int) {
		var people []*person
		for i := range mixUsers {
			people = append(people, w.person(i%10 != 9, x.web > 0 && i%x.web == 0, ack))
		}
		var small, big []string
		groups := func(size int) (list []string) {
			for i := 0; i+size <= len(people); i += size {
				var users []string
				for _, p := range people[i : i+size] {
					users = append(users, p.user)
				}
				list = append(list, w.group(users...))
			}
			return list
		}
		small, big = groups(11), groups(101)
		byUser := map[string]*person{}
		for _, p := range people {
			byUser[p.user] = p
		}
		pick := rand.New(rand.NewPCG(w.ids.Uint64(), 4))
		traffic := func(messages int) (copies int) {
			var sizes []int // of 50 messages, 1 goes to 100 others and 9 go to 10
			for k := range messages {
				if k%50 == 0 {
					sizes = append(append([]int{100}, slices.Repeat([]int{10}, 9)...), slices.Repeat([]int{1}, 40)...)
					pick.Shuffle(len(sizes), func(a, b int) { sizes[a], sizes[b] = sizes[b], sizes[a] })
				}
				n := sizes[k%50]
				i := pick.IntN(mixUsers)
				for i%10 == 9 || n == 10 && i/11 >= len(small) {
					i = pick.IntN(mixUsers)
				}
				other := (i + 1 + pick.IntN(mixUsers-1)) % mixUsers
				users, to := []string{people[other].user}, userlog.Direct(people[other].user)
				switch n {
				case 100:
					to = userlog.Group(big[i/101])
				case 10:
					to = userlog.Group(small[i/11])
				}
				if n > 1 {
					users = w.groups[to.Id]
				}
				var readers []*person
				for _, u := range users {
					if p := byUser[u]; p != people[i] && p.online && pick.Float64() < x.reads {
						readers = append(readers, p)
					}
				}
				id, from := w.newID(), people[i].phone
				prev := from.last[to.Id]
				from.last[to.Id] = id
				wait := time.Duration(1000+pick.IntN(9000)) * time.Millisecond
				w.calls.Go(func() {
					if _, saved := w.send(from, to, id, prev); !saved {
						w.t.Errorf("message %s has nothing before it", id)
						return
					}
					w.mu.Lock()
					m := w.sent[id]
					w.mu.Unlock()
					time.Sleep(wait)
					for _, p := range readers {
						w.calls.Go(func() { w.read(p.phone, m) })
					}
				})
				copies += n
				time.Sleep(time.Second / time.Duration(x.rate))
			}
			time.Sleep(15 * time.Second)
			return copies
		}
		return func() (int, int) {
			traffic(60 * x.rate) // everybody has an actor
			time.Sleep(settle)
			w.reset()
			messages := 200 * x.rate
			copies := traffic(messages)
			time.Sleep(settle)
			w.add("before idle, conditional", w.counted()["conditional"])
			w.add("before idle, ordinary", w.counted()["ordinary"])
			w.add("before idle, read", w.counted()["read"])
			return messages, copies
		}
	}
}

func TestCostOfTheMix(t *testing.T) {
	for _, x := range []mix{
		{name: "mix 80/18/2, 20/s", rate: 20},
		{name: "mix 80/18/2, 20/s, half is read", rate: 20, reads: .5},
		{name: "mix 80/18/2, 20/s, half is read, 1 of 3 has a website", rate: 20, reads: .5, web: 3},
		{name: "mix 80/18/2, 100/s", rate: 100},
		{name: "mix 80/18/2, 100/s, half is read", rate: 100, reads: .5},
	} {
		for _, ack := range ackTimes {
			t.Run(ack.name+"/"+x.name, func(t *testing.T) {
				t.Parallel()
				old, now := play(t, 1, today, x.run(ack.delay)), play(t, 1, split, x.run(ack.delay))
				t.Log(compare(ack.name+" | "+x.name, old, now))
				t.Logf("RESULT | %s | %s | until everything is delivered, before people are idle: conditional %.2f -> %.2f | ordinary %.2f -> %.2f | reads %.2f -> %.2f",
					ack.name, x.name, old.per("before idle, conditional"), now.per("before idle, conditional"),
					old.per("before idle, ordinary"), now.per("before idle, ordinary"), old.per("before idle, read"), now.per("before idle, read"))
			})
		}
	}
}

// TestCostWithSlowKafka shows what happens to the counts if Kafka needs long to
// confirm a record.
func TestCostWithSlowKafka(t *testing.T) {
	quick := ackTimes[0].delay
	for _, takes := range []time.Duration{2 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond} {
		old, now := today, split
		old.kafka, now.kafka = takes, takes
		traffics := map[string]func(*world) func() (int, int){"mix 80/18/2, 20/s, half is read": mix{rate: 20, reads: .5}.run(quick)}
		for _, c := range []chat{chats[0], chats[1], chats[7]} {
			traffics[c.name] = c.run(quick)
		}
		for name, run := range traffics {
			t.Run(takes.String()+"/"+name, func(t *testing.T) {
				t.Parallel()
				t.Log(compare("kafka takes "+takes.String()+" | "+name, play(t, 1, old, run), play(t, 1, now, run)))
			})
		}
	}
}

// TestCostAtEachRate has the numbers for the capacity model. 1,010 people at 4
// messages a second write as often as 250,000 people at 1,000 a second.
func TestCostAtEachRate(t *testing.T) {
	for _, rate := range []int{4, 12, 20, 30, 40, 60, 100} {
		name := fmt.Sprintf("like 250,000 people at %d messages a second", rate*250)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := mix{rate: rate, reads: .5}.run(ackTimes[0].delay)
			t.Log(compare(name, play(t, 1, today, run), play(t, 1, split, run)))
		})
	}
}

// TestCountsOfThreeModes compares what one message costs the database with all
// switches off, with the split tables, and with the journal. Everything is counted
// until all actors have stopped: claims, hints and deletes too.
func TestCountsOfThreeModes(t *testing.T) {
	ack := ackTimes[0].delay
	type traffic struct {
		name string
		run  func(*world) func() (int, int)
	}
	var list []traffic
	for _, c := range chats {
		list = append(list, traffic{c.name, c.run(ack)})
	}
	for _, x := range []mix{
		{name: "planned mix, half is read, 4/s (each person writes every 280 s)", rate: 4, reads: .5},
		{name: "planned mix, half is read, 20/s (each person writes every 56 s)", rate: 20, reads: .5},
		{name: "planned mix, half is read, 100/s (each person writes every 11 s)", rate: 100, reads: .5},
	} {
		list = append(list, traffic{x.name, x.run(ack)})
	}
	for _, c := range list {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			for _, m := range modes {
				r := play(t, 1, m.setting, c.run)
				t.Logf("RESULT | %s | %s | %d | %.1f | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %.1f", c.name, m.name, r.messages, float64(r.copies)/float64(r.messages),
					r.per("conditional"), r.per("claim"), r.per("ordinary"), r.per("ordinary, hints"), r.per("read"), r.per("confirmed"), r.work())
				if m.Journal {
					t.Logf("heavy writes of the journal: %v", r.heavy())
				}
			}
		})
	}
}
