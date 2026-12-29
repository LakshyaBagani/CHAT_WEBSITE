//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// TestBenchmark plays the same traffic with today's writes and with the new ones,
// on three Cassandra nodes and three Kafka brokers with three copies of
// everything. All of them share this computer, so only the comparison counts,
// not the numbers alone. It runs only with BENCHMARK=1, or with slow
// for the highest load alone, while the node that all servers use is short of
// processor time.
func TestBenchmark(t *testing.T) {
	only := os.Getenv("BENCHMARK")
	if !slices.Contains([]string{"1", "slow"}, only) {
		t.Skip("set BENCHMARK to 1 or slow")
	}
	c := startCluster(t, installation{copies: 3, quick: true})
	usual := slices.Clone(c.env)
	same := []string{"CHAT_ACTOR_IDLE=10s", "CHAT_SWEEP_EVERY=60s"}
	setups := map[string][]string{
		"today": same, "split": slices.Concat(plainWrites, same),
	}
	rounds := []string{"warm up", "today", "split", "split", "today"}
	if only == "slow" {
		rounds = []string{"warm up", "split", "today", "split", "today"}
	}
	for round, name := range rounds {
		c.env = slices.Concat(usual, setups[strings.ReplaceAll(name, "warm up", "today")])
		c.restart(t)
		b := &bench{t: t, c: c, name: fmt.Sprintf("%d %s", round, name)}
		if name == "warm up" {
			b.run("warm up", 20*time.Second, b.mix(30))
			continue
		}
		if only == "slow" {
			limitCPU(t, c.cassandraAddr, "1")
			b.run("as much as it can", 30*time.Second, b.mix(0))
			all := must[[]byte](t)(exec.Command("docker", "info", "--format", "{{.NCPU}}").Output())
			limitCPU(t, c.cassandraAddr, strings.TrimSpace(string(all)))
			continue
		}
		b.run("alone", 40*time.Second, b.pairs(100, 10*time.Second))
		b.run("busy", 30*time.Second, b.pairs(10, 100*time.Millisecond))
		b.run("mix", 60*time.Second, b.mix(40))
		b.run("as much as it can", 30*time.Second, b.mix(0))
		b.offline(5, 200)
	}
}

func (c *cluster) restart(t *testing.T) {
	for _, s := range c.servers {
		s.signal(syscall.SIGTERM)
	}
	for _, s := range c.servers {
		if err := s.wait(); err != nil {
			t.Errorf("%s: %v", s.name, err)
		}
		c.start(s)
	}
	c.waitForMasters()
	time.Sleep(2 * time.Second)
}

type bench struct {
	t    *testing.T
	c    *cluster
	name string

	mu     sync.Mutex
	sentAt map[string]time.Time
	readAt map[[2]string]time.Time // message, person
	times  map[string][]time.Duration
	sent   atomic.Int64
	copies atomic.Int64
}

func (b *bench) took(what string, since time.Time) {
	if !since.IsZero() {
		b.times[what] = append(b.times[what], time.Since(since))
	}
}

// person makes a phone that measures what it gets, and reads half of it.
func (b *bench) person(online bool) *device {
	d := b.c.device(b.t, uuid.NewString(), phone)
	d.ackAfter = 30 * time.Millisecond
	d.seen = func(e *chatv1.LogEntry) { // d.mu is held
		b.mu.Lock()
		defer b.mu.Unlock()
		if m := e.GetMessage(); m != nil {
			b.took("message arrives", b.sentAt[m.MessageId])
			if rand.N(2) == 0 {
				time.AfterFunc(time.Second, func() { b.read(d, m) })
			}
		}
		for _, r := range e.GetReceipts().GetReceipts() {
			if r.Kind == read {
				b.took("blue tick arrives", b.readAt[[2]string{r.UpTo.MessageId, r.FromUserId}])
			} else {
				b.took("second tick arrives", b.sentAt[r.UpTo.MessageId])
			}
		}
	}
	if online {
		d.connect()
	}
	return d
}

func (b *bench) read(d *device, m *chatv1.Message) {
	b.mu.Lock()
	b.readAt[[2]string{m.MessageId, d.user}] = time.Now()
	b.mu.Unlock()
	chat := m.Chat
	_, err := call(b.c, d.user, func(client chatv1.ChatServiceClient, ctx context.Context) (*chatv1.MarkReadResponse, error) {
		return client.MarkRead(ctx, &chatv1.MarkReadRequest{UserId: d.user, DeviceId: d.id, Chat: chat,
			Read: []*chatv1.ReadUpTo{{SenderId: m.SenderId, UpTo: &commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId}}}})
	})
	if err != nil {
		b.t.Errorf("read: %v", err)
	}
}

// send sends one message and measures the single tick.
func (b *bench) send(d *device, chat *commonv1.ChatRef, copies int) {
	line := d.chain(chat)
	line.mu.Lock()
	defer line.mu.Unlock()
	id, prev := uuid.Must(uuid.NewV7()).String(), ""
	if n := len(line.ids); n > 0 {
		prev = line.ids[n-1]
	}
	start := time.Now()
	b.mu.Lock()
	b.sentAt[id] = start
	b.mu.Unlock()
	resp, err := d.try(chat, id, prev, text())
	// After a lost answer the message comes again, and is a duplicate then.
	if err != nil || resp.Result != saved && resp.Result != chatv1.SendResult_SEND_RESULT_DUPLICATE {
		b.t.Errorf("a message was not saved: %v, %v", resp, err)
		return
	}
	line.ids = append(line.ids, id)
	b.mu.Lock()
	b.took("single tick", start)
	b.mu.Unlock()
	b.sent.Add(1)
	b.copies.Add(int64(copies))
}

// traffic prepares people and returns what they do until the context ends.
type traffic func() func(ctx context.Context)

// pairs lets people write to each other in turns.
func (b *bench) pairs(count int, every time.Duration) traffic {
	return func() func(ctx context.Context) {
		people := b.people(2*count, false)
		return func(ctx context.Context) {
			var wg sync.WaitGroup
			for i := range count {
				wg.Go(func() {
					select {
					case <-time.After(rand.N(every)):
					case <-ctx.Done():
						return
					}
					for n := 0; ctx.Err() == nil; n++ {
						start := time.Now()
						b.send(people[2*i+n%2], direct(people[2*i+(n+1)%2]), 1)
						select {
						case <-time.After(every - time.Since(start)):
						case <-ctx.Done():
						}
					}
				})
			}
			wg.Wait()
		}
	}
}

// people makes phones. One of ten is offline if some are.
func (b *bench) people(count int, someOffline bool) []*device {
	list := make([]*device, count)
	var wg sync.WaitGroup
	places := make(chan struct{}, 16)
	for i := range list {
		wg.Go(func() {
			places <- struct{}{}
			defer func() { <-places }()
			list[i] = b.person(!someOffline || i%10 != 9)
		})
	}
	wg.Wait()
	return list
}

// mix is 80% direct, 18% to 10 others and 2% to 100 others, and 90% of the people
// online, at so many messages a second. 0: 32 at the same time, without a pause.
func (b *bench) mix(rate int) traffic {
	return func() func(ctx context.Context) {
		people := b.people(303, true)
		var small, big []*commonv1.ChatRef
		for i := 0; i+11 <= len(people); i += 11 {
			small = append(small, b.c.team(b.t, people[i:i+11]...))
		}
		for i := 0; i < len(people); i += 101 {
			big = append(big, b.c.team(b.t, people[i:i+101]...))
		}
		one := func(n int) {
			i := rand.N(27 * 11)
			for i%10 == 9 {
				i = rand.N(27 * 11)
			}
			switch n % 50 {
			case 7:
				b.send(people[i], big[i/101], 100)
			case 1, 6, 12, 18, 23, 29, 34, 40, 45:
				b.send(people[i], small[i/11], 10)
			default:
				b.send(people[i], direct(people[(i+1+rand.N(len(people)-1))%len(people)]), 1)
			}
		}
		return func(ctx context.Context) {
			var wg sync.WaitGroup
			defer wg.Wait()
			if rate == 0 {
				var n atomic.Int64
				for range 32 {
					wg.Go(func() {
						for ctx.Err() == nil {
							one(int(n.Add(1)))
						}
					})
				}
				return
			}
			tick := time.NewTicker(time.Second / time.Duration(rate))
			defer tick.Stop()
			for n := 0; ; n++ {
				select {
				case <-tick.C:
					wg.Go(func() { one(n) })
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

func (b *bench) run(what string, length time.Duration, prepare traffic) {
	b.mu.Lock()
	b.sentAt, b.readAt, b.times = map[string]time.Time{}, map[[2]string]time.Time{}, map[string][]time.Duration{}
	b.mu.Unlock()
	b.sent.Store(0)
	b.copies.Store(0)
	play := prepare()
	time.Sleep(13 * time.Second) // everybody is idle
	before := b.c.numbers(b.t)
	ctx, stop := context.WithTimeout(b.t.Context(), length)
	defer stop()
	watch, watching := context.WithCancel(b.t.Context())
	var most peaks
	var wg sync.WaitGroup
	wg.Go(func() { most = b.c.watch(watch) })
	start := time.Now()
	play(ctx)
	took := time.Since(start)
	queued := b.c.lag(b.t.Context())
	warnings := b.c.warnings()
	time.Sleep(3 * time.Second) // reads, and what waits in Kafka
	for deadline := time.Now().Add(2 * time.Minute); b.c.lag(b.t.Context()) > 0 && time.Now().Before(deadline); {
		time.Sleep(200 * time.Millisecond)
	}
	settled := time.Since(start) - took
	commits := b.c.commitWaits(b.t)
	time.Sleep(14 * time.Second) // all actors stop and save the rest
	watching()
	wg.Wait()
	after := b.c.numbers(b.t)
	n := float64(b.sent.Load())
	line := func(format string, args ...any) { b.t.Logf("BENCH | "+b.name+" | "+what+" | "+format, args...) }
	line("%0.f messages, %.2f copies each, %.1f a second; Kafka lag at the end %d, empty after %v", n, float64(b.copies.Load())/n, n/took.Seconds(), queued, settled.Round(100*time.Millisecond))
	for _, kind := range slices.Sorted(maps.Keys(after)) {
		line("for each message: %s %.2f", kind, (after[kind]-before[kind])/n)
	}
	b.mu.Lock()
	for _, kind := range slices.Sorted(maps.Keys(b.times)) {
		list := slices.Clone(b.times[kind])
		slices.Sort(list)
		at := func(share float64) time.Duration {
			return list[min(len(list)-1, int(share*float64(len(list))))].Round(100 * time.Microsecond)
		}
		line("%s: P50 %v, P95 %v, P99 %v (%d)", kind, at(.5), at(.95), at(.99), len(list))
	}
	b.mu.Unlock()
	line("wait for the commit log: %s", commits)
	line("most: %+v", most)
	line("warnings since the servers started: %v", warnings)
}

// warnings counts what the servers have complained about.
func (c *cluster) warnings() map[string]int {
	found := map[string]int{}
	for text := range strings.Lines(c.logs()) {
		var entry struct{ Level, Msg, Topic, Err string }
		if json.Unmarshal([]byte(text), &entry) == nil && (entry.Level == "WARN" || entry.Level == "ERROR") {
			found[strings.TrimSpace(entry.Msg+" "+entry.Topic+" "+entry.Err)]++
		}
	}
	return found
}

// offline measures how long phones need to get what they missed.
func (b *bench) offline(count, messages int) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var list []time.Duration
	for range count {
		wg.Go(func() {
			from, to := b.person(true), b.person(false)
			for range messages {
				b.send(from, direct(to), 1)
			}
			var last string
			if ids := from.chain(direct(to)).ids; len(ids) > 0 {
				last = ids[len(ids)-1]
			}
			start := time.Now()
			to.connect()
			for !has(to, last) {
				time.Sleep(2 * time.Millisecond)
			}
			mu.Lock()
			list = append(list, time.Since(start).Round(time.Millisecond))
			mu.Unlock()
		})
	}
	wg.Wait()
	slices.Sort(list)
	b.t.Logf("BENCH | %s | offline sync | %d messages arrive after %v", b.name, messages, list)
}

type peaks struct {
	Lag    int64
	LagOf  map[string]int64 // by consumer group
	ChatMB int              // memory of all Chat processes
	Actors int
}

func (c *cluster) watch(ctx context.Context) (most peaks) {
	for ctx.Err() == nil {
		by := c.lagByGroup(ctx)
		if n := sum(by); n > most.Lag {
			most.Lag, most.LagOf = n, by
		}
		kb, actors := 0, 0.
		for _, s := range c.servers {
			s.mu.Lock()
			pid := s.cmd.Process.Pid
			s.mu.Unlock()
			out, _ := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
			n, _ := strconv.Atoi(strings.TrimSpace(string(out)))
			kb += n
			actors += max(0, c.metric(s, "chat_actors", ""))
		}
		most.ChatMB, most.Actors = max(most.ChatMB, kb/1024), max(most.Actors, int(actors))
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
		}
	}
	return most
}

func (c *cluster) lag(ctx context.Context) int64 { return sum(c.lagByGroup(ctx)) }

func (c *cluster) lagByGroup(ctx context.Context) map[string]int64 {
	groups, err := kadm.NewClient(c.kafka).Lag(ctx)
	if err != nil {
		return nil
	}
	by := map[string]int64{}
	for _, g := range groups {
		if strings.Contains(g.Group, "chat") {
			by[g.Group] = g.Lag.Total()
		}
	}
	return by
}

func sum(by map[string]int64) (n int64) {
	for _, count := range by {
		n += count
	}
	return n
}

// numbers are counters of Cassandra, Kafka and Chat that only grow.
func (c *cluster) numbers(t *testing.T) map[string]float64 {
	all := map[string]float64{}
	for _, node := range c.cassandra {
		for name, b := range beans(t, node.Addr, "org.apache.cassandra.metrics:type=ClientRequest,name=Latency,*") {
			for scope, what := range map[string]string{"CASWrite": "conditional writes", "Write": "ordinary writes", "Read": "reads", "CASRead": "serial reads"} {
				if strings.Contains(name, "scope="+scope+",") {
					all[what+" (Cassandra)"] += b.Count
				}
			}
		}
		for _, b := range beans(t, node.Addr, "org.apache.cassandra.metrics:type=ReadRepair,name=RepairedBlocking") {
			all["repairs during a read"] += b.Count
		}
		for _, b := range beans(t, node.Addr, "org.apache.cassandra.metrics:type=CommitLog,name=WaitingOnCommit") {
			all["waits for the commit log, all nodes"] += b.Count
		}
		for _, b := range beans(t, node.Addr, "org.apache.cassandra.metrics:type=ClientRequest,scope=CASWrite,name=ContentionHistogram") {
			all["contended conditional writes"] += b.Count
		}
		out := inside(t, node.Addr, "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/io.stat")
		for field := range strings.FieldsSeq(strings.ReplaceAll(out, "usage_usec ", "usage_usec=")) {
			name, value, _ := strings.Cut(field, "=")
			n, _ := strconv.ParseFloat(value, 64)
			switch name {
			case "usage_usec":
				all["Cassandra CPU ms, all nodes"] += n / 1000
			case "wios":
				all["Cassandra disk writes, all nodes"] += n
			case "wbytes":
				all["Cassandra disk KB, all nodes"] += n / 1024
			}
		}
	}
	ends, err := kadm.NewClient(c.kafka).ListEndOffsets(t.Context())
	check(t, err)
	ends.Each(func(o kadm.ListedOffset) {
		if !strings.HasPrefix(o.Topic, "__") {
			all["Kafka records"] += float64(o.Offset)
		}
	})
	for _, s := range c.servers {
		for _, result := range []string{"saved", "unknown", "not_confirmed"} {
			all["ordinary batches: "+result] += max(0, c.metric(s, "chat_plain_write_total", `result="`+result+`"`))
		}
		all["batches with an unknown result"] += c.metric(s, "chat_batch_result_total", `result="unknown"`)
		all["batches refused"] += c.metric(s, "chat_batch_result_total", `result="conflict"`)
	}
	return all
}

type bean struct {
	Name  string  `json:"name"`
	Count float64 `json:"Count"`
	P50   float64 `json:"50thPercentile"`
	P95   float64 `json:"95thPercentile"`
	P99   float64 `json:"99thPercentile"`
}

func beans(t *testing.T, addr, query string) map[string]bean {
	var answer struct {
		Beans []bean `json:"beans"`
	}
	out := inside(t, addr, "nodetool sjk mxdump -q '"+query+"' 2>/dev/null")
	if err := json.Unmarshal([]byte(strings.ReplaceAll(out, "NaN", "0")), &answer); err != nil {
		t.Errorf("%s: %v", query, err)
	}
	found := map[string]bean{}
	for _, b := range answer.Beans {
		found[b.Name] = b
	}
	return found
}

func (c *cluster) commitWaits(t *testing.T) string {
	var list []string
	for _, node := range c.cassandra {
		for _, b := range beans(t, node.Addr, "org.apache.cassandra.metrics:type=CommitLog,name=WaitingOnCommit") {
			list = append(list, fmt.Sprintf("P50 %.1f P95 %.1f P99 %.1f ms", b.P50/1000, b.P95/1000, b.P99/1000))
		}
	}
	return strings.Join(list, "; ")
}

func limitCPU(t *testing.T, addr, cpus string) {
	t.Helper()
	if out, err := exec.Command("docker", "update", "--cpus", cpus, containerID(t, addr)).CombinedOutput(); err != nil {
		t.Errorf("limit the processor time: %v: %s", err, out)
	}
}

// containerID finds the test's container behind an address.
func containerID(t *testing.T, addr string) string {
	t.Helper()
	port := addr[strings.LastIndex(addr, ":")+1:]
	return strings.TrimSpace(string(must[[]byte](t)(exec.Command("docker", "ps", "--quiet", "--filter", "publish="+port).Output())))
}

// inside runs a command in the test's container behind an address.
func inside(t *testing.T, addr, command string) string {
	t.Helper()
	out, err := exec.Command("docker", "exec", containerID(t, addr), "bash", "-c", command).Output()
	if err != nil {
		t.Errorf("%s: %v", command, err)
	}
	return string(out)
}
