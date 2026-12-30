//go:build integration

package integration

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The people. 1,010 people at 40 messages a second write as often as 250,000
// people at 10,000 a second.
var (
	city   = crowd{People: 1010, Offline: 10, Contacts: 4, Groups: true}
	pairs  = crowd{People: 200, Contacts: 1}
	few    = crowd{People: 20, Contacts: 1}
	linked = crowd{People: 200, Contacts: 1, Web: 1}
	away   = crowd{People: 200, Contacts: 1, Offline: 2}
	apart  = crowd{People: 1000}
	tens   = crowd{People: 110, Offline: 11, Groups: true}
	one100 = crowd{People: 101, Offline: 10, Groups: true}
)

// Messages to one person, to 10 and to 100 others, of 50.
var (
	mixed    = [3]int{40, 9, 1}
	onlyOne  = [3]int{50, 0, 0}
	onlySome = [3]int{0, 50, 0}
	onlyMany = [3]int{0, 0, 50}
)

func steady(rate float64, hold time.Duration) []step { return []step{{Rate: rate, Hold: hold}} }

const skip = 10 * time.Second

// core is in every round. Once a minute each master reads all its hints, about
// 2,000 partitions in a few seconds. So the time that counts is a whole number
// of minutes where times are compared.
var core = []scene{
	{Name: "nothing", Crowd: city, Steps: steady(0, 20*time.Second)},
	{Name: "direct 10", Crowd: pairs, Of50: onlyOne, Reads: .5, Steps: steady(10, time.Minute+skip), Skip: skip},
	{Name: "mix 40", Crowd: city, Of50: mixed, Reads: .5, Steps: steady(40, 2*time.Minute+2*skip), Skip: 2 * skip},
	{Name: "mix 100", Crowd: city, Of50: mixed, Reads: .5, Steps: steady(100, time.Minute+skip), Skip: skip},
	{Name: "mix most", Crowd: city, Of50: mixed, Reads: .5, Steps: steady(0, 40*time.Second), Senders: 64, Skip: skip},
}

// extra are the loads that each mode has once: these in its first round, those
// in its second and its third one.
var extra = [][]scene{{
	{Name: "hot pairs", Crowd: few, Of50: onlyOne, Reads: .5, Steps: steady(100, 50*time.Second), Skip: skip},
	{Name: "groups of 10", Crowd: tens, Of50: onlySome, Reads: .5, Steps: steady(4, 50*time.Second), Skip: skip},
	{Name: "new chats", Crowd: apart, Of50: onlyOne, Reads: .5, Steps: steady(10, 50*time.Second), Skip: skip},
}, {
	{Name: "mix 10", Crowd: city, Of50: mixed, Reads: .5, Steps: steady(10, 50*time.Second), Skip: skip},
	{Name: "phone and website", Crowd: linked, Of50: onlyOne, Reads: .5, Steps: steady(10, 50*time.Second), Skip: skip},
	{Name: "receivers away", Crowd: away, Of50: onlyOne, Reads: .5, Steps: steady(10, 50*time.Second), Skip: skip},
}, {
	{Name: "mix 40, no reads", Crowd: city, Of50: mixed, Steps: steady(40, 50*time.Second), Skip: skip},
	{Name: "hot group of 100", Crowd: one100, Of50: onlyMany, Reads: .5, Steps: steady(2, 50*time.Second), Skip: skip},
}}

// climb starts with two people and ends when the installation cannot follow.
var climb = []scene{{Name: "climb", Crowd: city, Of50: mixed, Reads: .5, Steps: []step{
	{Rate: .2, People: 2, Hold: 20 * time.Second},
	{Rate: 40, People: 1010, Ramp: 120 * time.Second, Hold: 30 * time.Second},
	{Rate: 80, People: 1010, Ramp: 45 * time.Second, Hold: 30 * time.Second},
	{Rate: 160, People: 1010, Hold: 20 * time.Second}, // a sudden burst
	{Rate: 60, People: 1010, Hold: 40 * time.Second},  // a lower plateau
	{Rate: 120, People: 1010, Ramp: 30 * time.Second, Hold: 30 * time.Second},
	{Rate: 240, People: 1010, Hold: 20 * time.Second},  // a higher burst
	{Rate: 40, People: 1010, Hold: 60 * time.Second},   // recovery
	{Rate: 120, People: 1010, Hold: 120 * time.Second}, // a long peak
	{Rate: 600, People: 1010, Ramp: 240 * time.Second}, // until it breaks
}}}

// TestCompare plays the same traffic in all modes. COMPARE names the rounds in
// their order, for example ACFFCA; a small letter is the climb in that
// mode. With COMPARE_SOAK=65m a capital letter is one long load with two faults.
// With COMPARE_LOADS="mix 40,mix most" it is only these loads, for example to
// compare one setting in short rounds. With COMPARE_RATES="0,40,160,most" it is the
// mixed traffic at these rates, for cost.py: what does a message cost Cassandra? COMPARE_SHORT=1 or 3 is only to see that
// everything works. The raw data go to COMPARE_DIR.
func TestCompare(t *testing.T) {
	order := os.Getenv("COMPARE")
	if order == "" {
		t.Skip("set COMPARE to the order of the rounds")
	}
	check(t, checkModes(t.Context(), order, buildChat(t))) // now, and not after two hours
	letters := strings.Split(order, "")
	short := os.Getenv("COMPARE_SHORT") // 1 or 3 servers of each database, and only small loads
	in := installation{copies: 3, quick: true}
	if short == "1" {
		in.copies = 0
	}
	dir := filepath.Join(os.Getenv("COMPARE_DIR"), time.Now().Format("0102-1504"))
	c := startCluster(t, in)
	r := newRecorder(t, c, dir)
	settings(t, c.db, dir)
	usual, built := slices.Clone(c.env), c.binary
	const seed = 7
	manifest(t, dir, order, seed)
	soak, _ := time.ParseDuration(os.Getenv("COMPARE_SOAK"))
	seen := map[string]int{}
	for n, letter := range letters {
		m := modes[strings.ToUpper(letter)]
		c.change(t, m, usual, built)
		r.ready(cmp.Or(m.Writes, 32))
		warm := scene{Name: "warm up", Crowd: city, Of50: mixed, Reads: .5, Steps: steady(40, time.Minute)}
		if n == 0 {
			warm.Steps[0].Hold = 5 * time.Minute // the databases have just started
		}
		loads := slices.Concat([]scene{warm}, core, extra[seen[letter]%len(extra)])
		switch only := os.Getenv("COMPARE_LOADS"); {
		case letter != strings.ToUpper(letter):
			loads = slices.Concat([]scene{warm}, climb)
		case soak > 0:
			loads = []scene{warm, {Name: "soak", Crowd: city, Of50: mixed, Reads: .5, Steps: steady(40, soak), Skip: 5 * time.Minute,
				Faults: []fault{{soak / 2, syscall.SIGTERM}, {soak * 3 / 4, syscall.SIGKILL}}},
				{Name: "nothing", Crowd: city, Steps: steady(0, 5*time.Minute)}}
		case only != "":
			loads = []scene{warm}
			for _, l := range slices.Concat(core, slices.Concat(extra...)) {
				if slices.Contains(strings.Split(only, ","), l.Name) {
					loads = append(loads, l)
				}
			}
		}
		rates := os.Getenv("COMPARE_RATES")
		if rates != "" {
			loads = append([]scene{warm}, mixes(t, rates)...)
		}
		if short != "" {
			loads = shorter(loads)
		}
		seen[letter]++
		x := newPlayer(t, c, r, fmt.Sprintf("%02d %s", n+1, strings.ToUpper(letter)))
		if rates != "" {
			x.playRates(t.Context(), loads, seed, n == 0)
			continue
		}
		x.playAll(t.Context(), loads, uint64(seed+seen[letter])) // the same traffic in all modes, another one in its next round
	}
	r.flights(t)
}

// playAll plays the loads of a round. The first crowd stays for the whole round,
// each other one only for its own load.
func (x *player) playAll(ctx context.Context, loads []scene, seed uint64) {
	home := x.settle(loads[0].Crowd, seed)
	for _, l := range loads {
		if l.Crowd == home.crowd {
			x.play(ctx, home, l)
			continue
		}
		w := x.settle(l.Crowd, seed)
		x.play(ctx, w, l)
		if w.Offline > 0 {
			x.comeBack(ctx, w, l.Name)
		}
		x.leave(w)
	}
	x.rest(ctx)
	// Everybody who was active in the last minutes is still in the list for new
	// masters, and these load all of them at once. Then nobody would come back to
	// an empty memory.
	x.c.empty(ctx, "task_hints")

	// Now nothing is in memory: the people who were away get what they missed
	// from Cassandra. The others only attach again, before that.
	x.c.restart(x.t)
	time.Sleep(10 * time.Second)
	x.comeBack(ctx, home, "a restart")
	x.leave(home)
}

// rest stops all servers: what they still had to save comes now, and belongs to
// the costs of the round too.
func (x *player) rest(ctx context.Context) {
	x.load = "after the stop"
	res := x.begin(scene{Name: x.load})
	res.Began = x.r.look(ctx)
	res.Counted = res.Began
	for _, s := range x.c.servers {
		s.signal(syscall.SIGTERM)
	}
	for _, s := range x.c.servers {
		if err := s.wait(); err != nil {
			x.t.Errorf("%s did not stop cleanly: %v", s.name, err)
		}
	}
	x.countLeft(ctx)
	res.Ended = x.r.look(ctx)
	x.end(ctx, res)
	x.r.history(ctx)
}

// countLeft counts the rows of work that is still there after a stop.
func (x *player) countLeft(ctx context.Context) {
	rows := map[string]float64{}
	for _, table := range []string{"task_hints", "plain_tasks"} {
		var n int64
		check(x.t, x.c.awake(ctx).Query("SELECT COUNT(*) FROM "+keyspace+"."+table).ScanContext(ctx, &n))
		rows["left."+table] = float64(n)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.left = rows
}

// shorter is for a try: its times say nothing.
func shorter(list []scene) (out []scene) {
	for _, l := range list {
		if l.Crowd.People = min(l.Crowd.People, 101); !l.Crowd.Groups {
			l.Crowd.People = min(l.Crowd.People, 20)
		}
		l.Steps = slices.Clone(l.Steps)
		for i := range l.Steps {
			l.Steps[i].Rate, l.Steps[i].Ramp = min(l.Steps[i].Rate, 10), min(l.Steps[i].Ramp, 3*time.Second)
			if len(l.Faults) == 0 {
				l.Steps[i].Hold = 6 * time.Second
			}
		}
		l.Senders, l.Skip = min(l.Senders, 4), time.Second
		out = append(out, l)
	}
	return out
}

// manifest says what was compared and where, so that nobody has to remember it.
func manifest(t *testing.T, dir, order string, seed uint64) {
	says := func(name string, args ...string) string {
		out, err := exec.Command(name, args...).CombinedOutput()
		if err != nil {
			return "unknown"
		}
		return strings.TrimSpace(string(out))
	}
	raw := must[[]byte](t)(json.MarshalIndent(map[string]any{
		"started": time.Now(), "order": order, "seed": seed, "modes": modes, "same": same, "core": core, "extra": extra, "climb": climb,
		"commit": says("git", "rev-parse", "HEAD"), "changes": says("bash", "-c", "git status --porcelain -uall :/ | cut -c4- | sort | tr '\\n' '\\0' | (cd $(git rev-parse --show-toplevel) && xargs -0 cat) | shasum -a 256"),
		"go": says("go", "version"), "machine": says("sysctl", "-n", "machdep.cpu.brand_string", "hw.ncpu", "hw.memsize"), "system": says("sw_vers"),
		"docker": says("docker", "info", "--format", "{{.ServerVersion}}, {{.NCPU}} processors, {{.MemTotal}} bytes, kernel {{.KernelVersion}}, {{.ContainersRunning}} containers"),
		"power":  says("pmset", "-g", "batt"), "load": says("uptime"),
		"rates": os.Getenv("COMPARE_RATES"), "cassandra_heap": os.Getenv("TESTKIT_CASSANDRA_HEAP"), "cassandra_jvm": os.Getenv("TESTKIT_CASSANDRA_JVM"),
		"cassandra_cpus": os.Getenv("TESTKIT_CASSANDRA_CPUS"), "kafka_cpus": os.Getenv("TESTKIT_KAFKA_CPUS"),
	}, "", "  "))
	check(t, os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0o644))
}
