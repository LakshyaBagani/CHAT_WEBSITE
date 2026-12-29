//go:build integration

package integration

import (
	"container/heap"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

// confirmation is one item for the batcher of a Chat server.
type confirmation struct {
	at     time.Duration
	kind   string // delivered, read or head
	chat   [3]int // class and number of a group, or two people
	person int
	web    bool
}

type byTime []confirmation

func (b byTime) Len() int           { return len(b) }
func (b byTime) Less(i, k int) bool { return b[i].at < b[k].at }
func (b byTime) Swap(i, k int)      { b[i], b[k] = b[k], b[i] }
func (b *byTime) Push(x any)        { *b = append(*b, x.(confirmation)) }
func (b *byTime) Pop() any          { n := len(*b) - 1; x := (*b)[n]; *b = (*b)[:n]; return x }

// TestMerging counts, without any server, how many confirmations of the planned
// traffic a batcher could merge: only those with the same chat, person and kind
// that wait at the same moment. It also counts the partitions: rows of the same
// partition can be one statement, if the receipts of a chat are together. It
// needs no containers.
func TestMerging(t *testing.T) {
	type limit struct {
		items  int
		wait   time.Duration
		byChat bool // receipts go to the server of the chat, not to that of the person
	}
	limits := []limit{{512, 200 * time.Millisecond, false}, {512, 200 * time.Millisecond, true}, {512, 50 * time.Millisecond, false}, {128, 200 * time.Millisecond, false},
		{2048, time.Second, false}, {2048, time.Second, true}, {1 << 30, 5 * time.Second, false}}
	country := crowd{People: 250_000, Offline: 10, Contacts: 4, Groups: true}
	for _, c := range []struct {
		scene
		servers int // that are masters
	}{
		{scene{Name: "direct 10", Crowd: pairs, Of50: onlyOne, Reads: .5, Steps: steady(10, 300*time.Second)}, 2},
		{scene{Name: "mix 40", Crowd: city, Of50: mixed, Reads: .5, Steps: steady(40, 300*time.Second)}, 2},
		{scene{Name: "mix 100", Crowd: city, Of50: mixed, Reads: .5, Steps: steady(100, 120*time.Second)}, 2},
		{scene{Name: "mix most, 200 a second", Crowd: city, Of50: mixed, Reads: .5, Steps: steady(200, 60*time.Second)}, 2},
		{scene{Name: "250,000 people, 10,000 a second", Crowd: country, Of50: mixed, Reads: .5, Steps: steady(10_000, 10*time.Second)}, 8},
		{scene{Name: "250,000 people, 25,000 a second", Crowd: country, Of50: mixed, Reads: .5, Steps: steady(25_000, 6*time.Second)}, 8},
		{scene{Name: "groups of 10", Crowd: tens, Of50: onlySome, Reads: .5, Steps: steady(4, 300*time.Second)}, 2},
		{scene{Name: "hot group of 100", Crowd: one100, Of50: onlyMany, Reads: .5, Steps: steady(2, 300*time.Second)}, 2},
		{scene{Name: "hot pairs", Crowd: few, Of50: onlyOne, Reads: .5, Steps: steady(100, 60*time.Second)}, 2},
	} {
		for _, l := range limits {
			messages, raw, saved, partitions, full := 0, map[string]int{}, map[string]int{}, 0, 0
			batches := 0
			type batch struct {
				since time.Duration
				items int
				keys  map[confirmation]bool
			}
			open := make([]*batch, c.servers)
			flush := func(server int) {
				b := open[server]
				if b == nil {
					return
				}
				rows := map[confirmation]bool{}
				for key := range b.keys {
					saved[key.kind]++
					if key.kind == "head" {
						key.chat = [3]int{} // the list of chats of a person
					} else {
						key.kind, key.person = "", 0 // what everybody in a chat has
					}
					rows[key] = true
				}
				partitions += len(rows)
				batches++
				open[server] = nil
			}
			r := rand.New(rand.NewPCG(1, 2))
			var waiting byTime
			take := func(now time.Duration) {
				for len(waiting) > 0 && waiting[0].at <= now {
					x := heap.Pop(&waiting).(confirmation)
					server := x.person * 7919 % 1009 % c.servers
					if l.byChat && x.kind != "head" {
						server = (x.chat[0]*31 + x.chat[1]*7919 + x.chat[2]*104729) % 1009 % c.servers
					}
					if b := open[server]; b != nil && x.at-b.since >= l.wait {
						flush(server)
					}
					b := open[server]
					if b == nil {
						b = &batch{since: x.at, keys: map[confirmation]bool{}}
						open[server] = b
					}
					raw[x.kind]++
					b.items++
					x.at = 0
					b.keys[x] = true
					if b.items >= l.items {
						full++
						flush(server)
					}
				}
			}
			for m := range c.plan(7) {
				take(m.at)
				messages++
				var chat [3]int
				var others []int
				switch m.class {
				case toSmall, toBig:
					size := map[string]int{toSmall: smallGroup, toBig: bigGroup}[m.class]
					chat = [3]int{size, m.to}
					for i := range size {
						others = append(others, m.to*size+i)
					}
				default:
					chat = [3]int{1, min(m.from, m.to), max(m.from, m.to)}
					others = []int{m.to}
				}
				stored := m.at + 10*time.Millisecond
				heap.Push(&waiting, confirmation{at: stored, kind: "head", chat: chat, person: m.from})
				arrives := map[int]time.Duration{}
				for _, i := range others {
					if i == m.from {
						continue
					}
					heap.Push(&waiting, confirmation{at: stored, kind: "head", chat: chat, person: i})
					if c.Crowd.online(i) {
						arrives[i] = stored + 5*time.Millisecond + time.Duration(r.ExpFloat64()*float64(10*time.Millisecond))
						heap.Push(&waiting, confirmation{at: arrives[i] + time.Duration(10+i*37%150)*time.Millisecond, kind: "delivered", chat: chat, person: i})
					}
				}
				for _, i := range m.readers {
					heap.Push(&waiting, confirmation{at: arrives[i] + time.Second, kind: "read", chat: chat, person: i})
				}
			}
			take(1 << 62)
			for s := range open {
				flush(s)
			}
			sum := func(m map[string]int) (n int) {
				for _, v := range m {
					n += v
				}
				return n
			}
			ratio := func(kind string) string { return fmt.Sprintf("%.3f", float64(raw[kind])/float64(max(1, saved[kind]))) }
			at := "the person's server"
			if l.byChat {
				at = "the chat's server"
			}
			t.Logf("MERGE | %s | %d items or %v | %s | %d messages | for each message: items %.2f, rows %.2f, partitions %.2f | merged: head %s, delivered %s, read %s, all %.3f to 1 | %.0f items in a batch, %.0f%% of the batches were full",
				c.Name, l.items, l.wait, at, messages, float64(sum(raw))/float64(messages), float64(sum(saved))/float64(messages), float64(partitions)/float64(messages),
				ratio("head"), ratio("delivered"), ratio("read"), float64(sum(raw))/float64(sum(saved)), float64(sum(raw))/float64(batches), 100*float64(full)/float64(batches))
		}
	}
}
