package shardroute

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-zookeeper/zk"
)

// tableOf makes a table from the address of each master. An empty address means
// that the shard has none.
func tableOf(masters ...string) *Table {
	t := &Table{masters: map[ShardID]Master{}, since: time.Now()}
	for i, addr := range masters {
		if shard := ShardID(fmt.Sprintf("s%d", i)); addr != "" {
			t.masters[shard] = Master{Shard: shard, Addr: addr, Epoch: int64(i + 1)}
		}
	}
	return t
}

func TestRankOfAHandover(t *testing.T) {
	tests := map[string]struct {
		masters []string // of s0, s1, ...
		shard   ShardID
		addr    string
		rank    int
		helps   bool
	}{
		"from all to none":                {[]string{"a", "a"}, "s0", "b", 0, true},
		"from two to one is only a swap":  {[]string{"a", "a", "b"}, "s0", "b", 0, false},
		"from one to none is only a swap": {[]string{"a", "b"}, "s0", "c", 0, false},
		"from three to one":               {[]string{"a", "a", "a", "b"}, "s0", "b", 1, true},
		"from three to none":              {[]string{"a", "a", "a", "b"}, "s0", "c", 0, true},
		"not from the server with most":   {[]string{"a", "a", "a", "b", "b"}, "s3", "c", 1, true},
		"its own shard":                   {[]string{"a", "a"}, "s0", "a", 0, false},
		"a shard without a master":        {[]string{"", "a", "a"}, "s0", "b", 0, false},
		"an unknown shard":                {[]string{"a", "a"}, "s9", "b", 0, false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rank, helps := tableOf(tt.masters...).rank(tt.shard, tt.addr)
			if helps != tt.helps || helps && rank != tt.rank {
				t.Errorf("rank = %d, %v, want %d, %v", rank, helps, tt.rank, tt.helps)
			}
		})
	}
	if _, helps := (&Table{}).rank("s0", "a"); helps {
		t.Error("an empty table asks for a handover")
	}
}

// Whatever the start is and whoever asks first, handovers end, and then no
// server that is a candidate for every shard has more than its part.
func TestHandoversEndWithEvenShares(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for range 3000 {
		shards, servers := 1+random.IntN(8), 1+random.IntN(8)
		masters := make([]string, shards)
		for i := range masters {
			masters[i] = fmt.Sprintf("chat-%d", random.IntN(servers))
		}
		table := tableOf(masters...)
		start := slices.Clone(masters)
		for moves := 0; ; moves++ {
			type move struct {
				shard int
				to    string
			}
			var helpful []move
			for i := range masters {
				for server := range servers {
					addr := fmt.Sprintf("chat-%d", server)
					if _, helps := table.rank(ShardID(fmt.Sprintf("s%d", i)), addr); helps {
						helpful = append(helpful, move{i, addr})
					}
				}
			}
			if len(helpful) == 0 {
				break
			}
			if moves == shards {
				t.Fatalf("%v on %d servers: more handovers than shards", start, servers)
			}
			next := helpful[random.IntN(len(helpful))]
			masters[next.shard] = next.to
			table = tableOf(masters...)
		}
		count := map[string]int{}
		for _, addr := range masters {
			count[addr]++
		}
		if most, part := slices.Max(slices.Collect(maps.Values(count))), (shards+servers-1)/servers; most > part {
			t.Fatalf("%v on %d servers ended as %v: one has %d shards, want at most %d", start, servers, masters, most, part)
		}
	}
}

func TestWhenACandidateAsks(t *testing.T) {
	const after = 30 * time.Second
	never := time.Duration(-1)
	tests := map[string]struct {
		masters   []string
		after     time.Duration
		failures  int
		triedAt   time.Duration // 0: not yet
		changesAt time.Duration // 0: never
		want      time.Duration
	}{
		"after a quiet time":                    {masters: []string{"a", "a"}, after: after, want: 30 * time.Second},
		"later if it helps less":                {masters: []string{"a", "a", "a", "a", "b"}, after: after, want: 31 * time.Second},
		"a change starts the time again":        {masters: []string{"a", "a"}, after: after, changesAt: 20 * time.Second, want: 50 * time.Second},
		"its own last attempt counts too":       {masters: []string{"a", "a"}, after: after, triedAt: 10 * time.Second, want: 40 * time.Second},
		"twice as long after a failure":         {masters: []string{"a", "a"}, after: after, failures: 1, want: time.Minute},
		"at most 32 times as long":              {masters: []string{"a", "a"}, after: after, failures: 100, want: 16 * time.Minute},
		"never if the shares are even":          {masters: []string{"a", "b"}, after: after, want: never},
		"never if it is the server with shards": {masters: []string{"b", "b"}, after: after, want: never},
		"never without a table":                 {after: after, want: never},
		"never if it is off":                    {masters: []string{"a", "a"}, want: never},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				table := tableOf(tt.masters...)
				read := func() *Table {
					if tt.changesAt > 0 && time.Since(start) >= tt.changesAt && table.since.Equal(start) {
						table = tableOf(tt.masters...)
						table.since = start.Add(tt.changesAt)
					}
					return table
				}
				b := balance{table: read, after: tt.after, failures: tt.failures}
				if tt.triedAt > 0 {
					b.tried = start.Add(tt.triedAt)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()
				got := b.wait(ctx, "s0", "b", nil)
				if tt.want == never {
					if got != nil {
						t.Fatalf("asks after %v, want never", time.Since(start))
					}
					return
				}
				if got != table || time.Since(start) != tt.want {
					t.Errorf("asks after %v with table %p, want after %v with %p", time.Since(start), got, tt.want, table)
				}
			})
		})
	}
}

func TestWaitEndsWhenTheElectionGoesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		table := tableOf("a", "a")
		b := balance{table: func() *Table { return table }, after: time.Hour}
		changed := make(chan zk.Event)
		time.AfterFunc(1500*time.Millisecond, func() { close(changed) })
		if got := b.wait(t.Context(), "s0", "b", changed); got != nil || time.Since(start) != 1500*time.Millisecond {
			t.Errorf("wait = %v after %v, want nil as soon as the watch fires", got, time.Since(start))
		}
	})
}

func TestNotReadyInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		b := balance{ready: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }}
		if err := b.isReady(t.Context()); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != readyWait {
			t.Errorf("isReady = %v after %v, want an error after %v", err, time.Since(start), readyWait)
		}
	})
}

// model is a cluster in virtual time. Its candidates decide as the real ones do;
// only ZooKeeper is replaced.
type model struct {
	mu      sync.Mutex
	table   *Table
	busy    bool // /chat/handover exists
	started []time.Duration
	begin   time.Time
}

func (m *model) read() *Table {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.table
}

// ask is Candidate.ask without ZooKeeper.
func (m *model) ask(b *balance, seen *Table, shard ShardID, addr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.busy {
		return
	}
	b.tried = time.Now()
	if m.table != seen {
		return
	}
	m.busy = true
	m.started = append(m.started, time.Since(m.begin))
	m.mu.Unlock()
	time.Sleep(300 * time.Millisecond)
	m.mu.Lock()
	masters := maps.Clone(m.table.masters)
	masters[shard] = Master{Shard: shard, Addr: addr, Epoch: 1}
	m.table = &Table{masters: masters, since: time.Now()}
	m.busy = false
}

func TestAClusterEvensOut(t *testing.T) {
	const after = 30 * time.Second
	group := func(servers ...string) []string { return servers }
	left, right := group("1", "2", "3"), group("4", "5", "6")
	tests := map[string]struct {
		masters    []string   // at the start
		candidates [][]string // of each shard
		handovers  int
	}{
		"two shards on three servers": {
			[]string{"1", "1"}, [][]string{left, left}, 1,
		},
		"six shards on two of six servers": {
			[]string{"1", "1", "1", "4", "4", "4"}, [][]string{left, left, left, right, right, right}, 4,
		},
		"everybody is a candidate for everything": {
			[]string{"1", "1", "1", "1", "1", "1"}, slices.Repeat([][]string{append(left, right...)}, 6), 5,
		},
		"already even": {
			[]string{"1", "2", "3", "4", "5", "6"}, [][]string{left, left, left, right, right, right}, 0,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := &model{table: tableOf(tt.masters...), begin: time.Now()}
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Hour)
				defer cancel()
				var wg sync.WaitGroup
				for i, addrs := range tt.candidates {
					for j, addr := range addrs {
						wg.Go(func() {
							time.Sleep(time.Duration(i*100+j*300) * time.Millisecond) // they do not look at the same time
							shard := ShardID(fmt.Sprintf("s%d", i))
							b := balance{table: m.read, after: after}
							for {
								table := b.wait(ctx, shard, addr, nil)
								if table == nil {
									return
								}
								m.ask(&b, table, shard, addr)
							}
						})
					}
				}
				wg.Wait()

				count := map[string]int{}
				for _, master := range m.table.masters {
					count[master.Addr]++
				}
				if most := slices.Max(slices.Collect(maps.Values(count))); most != 1 {
					t.Errorf("one server ended with %d shards: %v", most, count)
				}
				if len(m.started) != tt.handovers {
					t.Errorf("handovers at %v, want %d", m.started, tt.handovers)
				}
				last := time.Duration(0)
				for _, at := range m.started {
					if at-last < after {
						t.Errorf("handovers at %v: one comes less than %v after the one before", m.started, after)
					}
					last = at
				}
			})
		})
	}
}
