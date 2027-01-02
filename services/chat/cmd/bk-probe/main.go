// Command bk-probe writes one line of JSON a second about the machine that it runs on:
// how late its own sleep ends, how long a PING to Redis takes, and on Linux the raw
// counters of the kernel and of all containers. It runs twice during a measurement,
// on the Mac and inside Docker, so that a slow Redis, a slow way to it and a machine
// without free processors look different.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// times collects what was measured since the last line.
type times struct {
	mu                 sync.Mutex
	n, over20, over100 int
	failed             int
	sum, max           time.Duration
}

func (t *times) add(d time.Duration, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.n++
	t.sum += d
	t.max = max(t.max, d)
	if d > 20*time.Millisecond {
		t.over20++
	}
	if d > 100*time.Millisecond {
		t.over100++
	}
	if err != nil {
		t.failed++
	}
}

func (t *times) take(values map[string]float64, name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	values[name+".n"], values[name+".failed"] = float64(t.n), float64(t.failed)
	values[name+".max_ms"], values[name+".sum_ms"] = float64(t.max)/1e6, float64(t.sum)/1e6
	values[name+".over20"], values[name+".over100"] = float64(t.over20), float64(t.over100)
	t.n, t.over20, t.over100, t.failed, t.sum, t.max = 0, 0, 0, 0, 0, 0
}

const every = 20 * time.Millisecond

// ping asks Redis every 20 ms over one connection.
func ping(ctx context.Context, addr string, t *times) {
	for ctx.Err() == nil {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.add(time.Second, err)
			sleep(ctx, time.Second)
			continue
		}
		answers := bufio.NewReader(conn)
		for ctx.Err() == nil {
			began := time.Now()
			_ = conn.SetDeadline(began.Add(5 * time.Second))
			_, err := conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
			if err == nil {
				_, err = answers.ReadString('\n')
			}
			t.add(time.Since(began), err)
			if err != nil {
				break
			}
			sleep(ctx, every)
		}
		_ = conn.Close()
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

func lines(path string, f func([]string)) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return // not on Linux, or the container has just ended
	}
	for line := range strings.Lines(string(raw)) {
		if fields := strings.Fields(line); len(fields) > 1 {
			f(fields)
		}
	}
}

func number(s string) float64 { v, _ := strconv.ParseFloat(s, 64); return v }

func pressure(path, name string, values map[string]float64) {
	lines(path, func(f []string) {
		if len(f) == 5 {
			values[name+"."+f[0]+"_us"] = number(strings.TrimPrefix(f[4], "total="))
		}
	})
}

// kernel reads what the whole machine has.
func kernel(disk string, values map[string]float64) {
	lines("/proc/stat", func(f []string) {
		if f[0] == "cpu" && len(f) > 8 {
			for i, mode := range []string{"user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"} {
				values["cpu."+mode] = number(f[i+1])
			}
		}
	})
	lines("/proc/vmstat", func(f []string) {
		switch f[0] {
		case "pgmajfault", "pswpin", "pswpout", "workingset_refault_file", "workingset_refault_anon", "allocstall_normal", "allocstall_movable", "pgscan_direct", "pgscan_kswapd":
			values[f[0]] = number(f[1])
		}
	})
	lines("/proc/meminfo", func(f []string) {
		switch f[0] {
		case "MemAvailable:", "SwapFree:", "Dirty:":
			values[strings.TrimSuffix(f[0], ":")+"_kb"] = number(f[1])
		}
	})
	lines("/proc/diskstats", func(f []string) {
		if len(f) > 19 && f[2] == disk {
			for name, i := range map[string]int{"reads": 3, "read_sectors": 5, "read_ms": 6, "writes": 7, "write_sectors": 9, "write_ms": 10, "busy_ms": 12, "flushes": 18, "flush_ms": 19} {
				values["disk."+name] = number(f[i])
			}
		}
	})
	for _, what := range []string{"cpu", "io", "memory"} {
		pressure("/proc/pressure/"+what, "waits."+what, values)
	}
}

// containers reads the raw counters of each container below dir.
func containers(dir string) map[string]map[string]float64 {
	all := map[string]map[string]float64{}
	found, _ := filepath.Glob(filepath.Join(dir, "*", "cpu.stat"))
	for _, path := range found {
		at := filepath.Dir(path)
		name := filepath.Base(at)
		if strings.HasSuffix(name, ".service") || strings.HasSuffix(name, ".mount") || strings.HasSuffix(name, ".socket") {
			continue // systemd keeps other things beside the containers
		}
		name = strings.TrimPrefix(name, "docker-")
		v := map[string]float64{}
		lines(path, func(f []string) {
			switch f[0] {
			case "usage_usec", "nr_throttled", "throttled_usec":
				v[f[0]] = number(f[1])
			}
		})
		if raw, err := os.ReadFile(filepath.Join(at, "memory.current")); err == nil {
			v["memory"] = number(strings.TrimSpace(string(raw)))
		}
		lines(filepath.Join(at, "memory.stat"), func(f []string) {
			switch f[0] {
			case "inactive_file", "pgmajfault", "workingset_refault_file":
				v[f[0]] = number(f[1])
			}
		})
		lines(filepath.Join(at, "io.stat"), func(f []string) {
			for _, part := range f[1:] {
				if key, value, ok := strings.Cut(part, "="); ok {
					v["io."+key] += number(value)
				}
			}
		})
		for _, what := range []string{"cpu", "io", "memory"} {
			pressure(filepath.Join(at, what+".pressure"), "waits."+what, v)
		}
		all[name[:min(12, len(name))]] = v
	}
	return all
}

func main() {
	redis := flag.String("redis", "", "address of Redis")
	disk := flag.String("disk", "vda", "name of the disk")
	groups := flag.String("cgroups", "", "folder with the control groups of the containers")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	var pings, naps times
	var work sync.WaitGroup
	if *redis != "" {
		work.Go(func() { ping(ctx, *redis, &pings) })
	}
	work.Go(func() {
		for ctx.Err() == nil {
			began := time.Now()
			sleep(ctx, every)
			naps.add(time.Since(began)-every, nil)
		}
	})
	out := json.NewEncoder(os.Stdout)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		values := map[string]float64{}
		at := time.Now()
		pings.take(values, "redis")
		naps.take(values, "nap")
		kernel(*disk, values)
		line := map[string]any{"at_us": at.UnixMicro(), "values": values}
		if *groups != "" {
			line["containers"] = containers(*groups)
		}
		values["look_ms"] = float64(time.Since(at)) / 1e6
		if err := out.Encode(line); err != nil {
			fmt.Fprintln(os.Stderr, err)
			stop()
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
		}
	}
	work.Wait()
}
