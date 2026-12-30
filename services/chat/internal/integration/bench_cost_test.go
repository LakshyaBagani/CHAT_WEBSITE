//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// mixes makes a load of the mixed traffic for each rate in list. A whole minute
// counts, because each master reads all its hints once a minute.
func mixes(t *testing.T, list string) (loads []scene) {
	for name := range strings.SplitSeq(list, ",") {
		l := scene{Name: "mix " + name, Crowd: city, Of50: mixed, Reads: .5, Steps: steady(0, time.Minute+skip), Skip: skip}
		if name == "most" {
			l.Senders = 64
		} else {
			l.Steps[0].Rate = must[float64](t)(strconv.ParseFloat(name, 64))
		}
		loads = append(loads, l)
	}
	return loads
}

// playRates plays the loads of a round, stops all Chat servers, and then looks at
// Cassandra alone; twice in the first round, where the recorder looks only at the
// ends of the second time.
func (x *player) playRates(ctx context.Context, loads []scene, seed uint64, twice bool) {
	home := x.settle(loads[0].Crowd, seed)
	for _, l := range loads {
		x.play(ctx, home, l)
	}
	x.rest(ctx)
	x.alone(ctx, "Cassandra alone")
	if twice {
		x.r.paused.Store(true)
		x.alone(ctx, "Cassandra alone, no recorder")
		x.r.paused.Store(false)
	}
	x.c.restart(x.t)
	time.Sleep(10 * time.Second)
	if os.Getenv("COMPARE_LEFTOVER") != "" {
		x.finishLeft(ctx)
	}
	x.leave(home)
}

// finishLeft watches how the new masters finish the work that the stop has left. The
// phones are there, but send nothing. Rows of finished ticks may stay, see plainTasks.
// It fails if open work stays for ten minutes.
func (x *player) finishLeft(ctx context.Context) {
	began := time.Now()
	for {
		var problems []string
		var hints int64
		db := x.c.awake(ctx)
		finished, all := x.c.plainTasks(x.t, func(problem string) { problems = append(problems, problem) })
		check(x.t, db.Query("SELECT COUNT(*) FROM "+keyspace+".task_hints").ScanContext(ctx, &hints))
		took := time.Since(began).Round(time.Second)
		x.t.Logf("%s: %s after the restart, %d rows in plain_tasks, %d of them finished ticks, %d open, %d hints", x.round, took, all, finished, len(problems), hints)
		if len(problems) == 0 {
			return
		}
		if took > 10*time.Minute {
			x.t.Errorf("%s: %d tasks are still open:\n%s", x.round, len(problems), strings.Join(problems[:min(20, len(problems))], "\n"))
			return
		}
		time.Sleep(20 * time.Second)
	}
}

func (x *player) alone(ctx context.Context, name string) {
	x.load = name
	hold := time.Minute
	if os.Getenv("COMPARE_SHORT") != "" {
		hold = 6 * time.Second
	}
	res := &result{Round: x.round, Load: scene{Name: name}, Before: x.numbers()}
	res.Began = x.r.look(ctx)
	res.Counted = res.Began
	x.edge(ctx, "start")
	time.Sleep(hold)
	x.edge(ctx, "end")
	res.Ended = x.r.look(ctx)
	res.Drained, res.After = res.Ended, x.numbers()
	x.r.load(res)
}

// What is asked at an edge. The names of the threads are in their stat files. The
// fixed piece of work says how fast these processors are now. It never runs
// between the two edges of a load.
const (
	counters  = `cat /proc/uptime /sys/fs/cgroup/cpu.stat /proc/1/stat; echo threads; cat /proc/1/task/[0-9]*/stat 2>/dev/null; echo end`
	fixedWork = `python3 -c '
import time
for _ in range(5):
    a, n = time.process_time_ns(), 0
    for i in range(400000): n = (n * 31 + i) & 0xffffffff
    print("work", (time.process_time_ns() - a) / 1e6)'`
)

// edge saves the processor time of each thread of Cassandra: at the "start" and
// the "end" of what counts of a load, and when it is "drained".
func (x *player) edge(ctx context.Context, which string) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	command := counters
	switch which {
	case "start":
		command = fixedWork + "; " + counters
	case "end":
		command = counters + "; " + fixedWork
	}
	type line struct {
		Round   string             `json:"round"`
		Load    string             `json:"load"`
		Edge    string             `json:"edge"`
		Node    string             `json:"node"`
		At      int64              `json:"at"`
		Traffic map[string]float64 `json:"traffic"`
		Raw     string             `json:"raw"`
		Error   string             `json:"error,omitempty"`
	}
	lines := make([]line, len(x.r.nodes))
	traffic := x.numbers()
	var wg sync.WaitGroup
	for i, n := range x.r.nodes {
		wg.Go(func() {
			out, err := exec.CommandContext(ctx, "docker", "exec", n.id, "bash", "-c", command).Output()
			lines[i] = line{Round: x.round, Load: x.load, Edge: which, Node: n.name, At: time.Now().UnixMilli(), Raw: string(out)}
			if err != nil {
				lines[i].Error = err.Error()
			}
		})
	}
	wg.Wait()
	if which == "start" {
		traffic = x.numbers() // the counters came last
	}
	x.r.mu.Lock()
	defer x.r.mu.Unlock()
	for _, l := range lines {
		l.Traffic = traffic
		raw, err := json.Marshal(l)
		check(x.t, err)
		_, err = x.r.edges.w.Write(append(raw, '\n'))
		check(x.t, errors.Join(err, x.r.edges.flush()))
	}
}

// flights stops Cassandra and saves its recordings, if TESTKIT_CASSANDRA_JVM has
// started Java Flight Recorder with /tmp/flight.jfr as its file.
func (r *recorder) flights(t *testing.T) {
	if !strings.Contains(os.Getenv("TESTKIT_CASSANDRA_JVM"), "/tmp/flight.jfr") {
		return
	}
	for _, n := range r.nodes {
		for _, args := range [][]string{{"stop", "-t", "90", n.id}, {"cp", n.id + ":/tmp/flight.jfr", filepath.Join(r.dir, n.name+".jfr")}} {
			if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
				t.Errorf("%s: docker %s: %v: %s", n.name, args[0], err, out)
			}
		}
	}
}
