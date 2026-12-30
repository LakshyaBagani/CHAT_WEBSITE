//go:build integration

package integration

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/testcontainers/testcontainers-go"
	"github.com/twmb/franz-go/pkg/kadm"
)

// recorder keeps what a benchmark sees as raw data. benchmark.py makes all
// tables and charts out of it, so nothing has to be measured again for a new
// question.
//
//	loads.jsonl       when each load began and ended, and what was asked for
//	samples.jsonl.gz  every few seconds all counters of all programs and machines
//	events.csv.gz     each time that was measured for a message
//	jmx/              what only JMX has, before and after each load
//	pauses_*          each pause of Cassandra's garbage collector
//	compactions_*     each compaction
//	edges.jsonl.gz    processor time of Cassandra's threads at the ends of each load
type recorder struct {
	t     *testing.T
	c     *cluster
	dir   string
	nodes []node // of Cassandra
	http  http.Client
	sock  http.Client // to the Docker engine

	otherContainers, otherPrograms growing

	mu      sync.Mutex
	samples *packed
	events  *packed
	loads   *os.File
	edges   *packed                   // see edge
	paused  atomic.Bool               // no looks, to see what they cost
	extra   func() map[string]float64 // the counters of the traffic
}

// growing adds up the counters of many things that come and go. The plain sum
// of the counters would fall whenever one of them ends.
type growing struct {
	mu   sync.Mutex
	last map[string]float64
	sum  float64
}

func (g *growing) add(now map[string]float64) (sum float64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	first := g.last == nil
	if first {
		g.last = map[string]float64{}
	}
	for id, v := range now {
		if v > g.last[id] {
			if !first {
				g.sum += v - g.last[id]
			}
			g.last[id] = v
		}
	}
	return g.sum
}

type node struct {
	name, addr string
	id         string // of its container
	db         *gocql.Session
}

// packed is a compressed file that can be read even if the program crashes.
type packed struct {
	f *os.File
	z *gzip.Writer
	w *bufio.Writer
}

func newPacked(path string) (*packed, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	z := gzip.NewWriter(f)
	return &packed{f: f, z: z, w: bufio.NewWriterSize(z, 64<<10)}, nil
}

func (p *packed) flush() error { return errors.Join(p.w.Flush(), p.z.Flush()) }
func (p *packed) close() error { return errors.Join(p.w.Flush(), p.z.Close(), p.f.Close()) }

const lookEvery = 5 * time.Second

func newRecorder(t *testing.T, c *cluster, dir string) *recorder {
	check(t, os.MkdirAll(filepath.Join(dir, "jmx"), 0o755))
	r := &recorder{t: t, c: c, dir: dir, http: http.Client{Timeout: 2 * time.Second}}
	r.sock = http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", "/var/run/docker.sock")
	}}}
	r.samples = must[*packed](t)(newPacked(filepath.Join(dir, "samples.jsonl.gz")))
	r.events = must[*packed](t)(newPacked(filepath.Join(dir, "events.csv.gz")))
	fmt.Fprintln(r.events.w, "round,load,at_ms,kind,class,device,ms")
	r.edges = must[*packed](t)(newPacked(filepath.Join(dir, "edges.jsonl.gz")))
	r.loads = must[*os.File](t)(os.Create(filepath.Join(dir, "loads.jsonl")))
	addrs := []string{c.cassandraAddr}
	for i, n := range c.cassandra {
		addrs = append(addrs[:i], n.Addr)
	}
	for i, addr := range addrs {
		r.nodes = append(r.nodes, node{fmt.Sprintf("cassandra-%d", i+1), addr, containerID(t, addr), r.connect(addr)})
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.keepLooking(ctx) }()
	t.Cleanup(func() {
		stop()
		<-done
		check(t, errors.Join(r.samples.close(), r.events.close(), r.edges.close(), r.loads.Close()))
	})
	return r
}

// connect opens a connection to one node only: its virtual tables are about
// itself.
func (r *recorder) connect(addr string) *gocql.Session {
	host, port, err := net.SplitHostPort(addr)
	check(r.t, err)
	config := gocql.NewCluster(host)
	config.Port = must[int](r.t)(strconv.Atoi(port))
	config.DisableInitialHostLookup = true
	config.NumConns, config.Timeout, config.ConnectTimeout = 1, 5*time.Second, 10*time.Second
	config.Consistency, config.Logger = gocql.One, gocql.NewLogger(gocql.LogLevelNone)
	db := must[*gocql.Session](r.t)(config.CreateSession())
	r.t.Cleanup(db.Close)
	return db
}

func (r *recorder) keepLooking(ctx context.Context) {
	tick := time.NewTicker(lookEvery)
	defer tick.Stop()
	for {
		if !r.paused.Load() {
			_ = r.look(ctx)
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
	}
}

// look asks everybody at the same time and writes one line for each. It returns
// the time that stands in these lines.
func (r *recorder) look(ctx context.Context) (at int64) {
	ctx, cancel := context.WithTimeout(ctx, lookEvery)
	defer cancel()
	sources := map[string]func(context.Context) (map[string]float64, error){
		"containers": r.containers, "kafka": r.kafka, "redis": r.redis, "mac": r.mac,
	}
	for _, s := range r.c.servers {
		sources[s.name] = func(ctx context.Context) (map[string]float64, error) { return r.chat(ctx, s) }
	}
	for _, n := range r.nodes {
		sources[n.name] = func(ctx context.Context) (map[string]float64, error) { return r.cassandra(ctx, n) }
	}
	r.mu.Lock()
	extra := r.extra
	r.mu.Unlock()
	at = time.Now().UnixMilli()
	var traffic map[string]float64
	if extra != nil {
		traffic = extra()
	}
	put := func(from string, values map[string]float64, err error) {
		line := struct {
			At     int64              `json:"at"`
			From   string             `json:"from"`
			Values map[string]float64 `json:"values,omitempty"`
			Error  string             `json:"error,omitempty"`
		}{At: at, From: from, Values: values}
		if err != nil {
			line.Error = err.Error()
		}
		raw, _ := json.Marshal(line)
		r.mu.Lock()
		defer r.mu.Unlock()
		_, _ = r.samples.w.Write(append(raw, '\n'))
	}
	var wg sync.WaitGroup
	for name, ask := range sources {
		wg.Go(func() {
			values, err := ask(ctx)
			put(name, values, err)
		})
	}
	wg.Wait()
	put("traffic", traffic, nil)
	r.mu.Lock()
	defer r.mu.Unlock()
	_ = errors.Join(r.samples.flush(), r.events.flush())
	return at
}

// chat reads all metrics of one Chat server, without the ones nobody needs.
func (r *recorder) chat(ctx context.Context, s *server) (map[string]float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+s.admin+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	resp, err := r.http.Do(req)
	if err != nil {
		return nil, err // it restarts now
	}
	defer func() { _ = resp.Body.Close() }()
	values := map[string]float64{}
	for lines := bufio.NewScanner(resp.Body); lines.Scan(); {
		name, value, ok := cutLast(lines.Text(), " ")
		if !ok || strings.HasPrefix(name, "#") || strings.HasPrefix(name, "go_memstats_m") || strings.HasPrefix(name, "rpc_server_duration_seconds_bucket") {
			continue
		}
		if v, err := strconv.ParseFloat(value, 64); err == nil && v != 0 {
			values[name] = v
		}
	}
	return values, nil
}

func cutLast(s, sep string) (before, after string, found bool) {
	if i := strings.LastIndex(s, sep); i >= 0 {
		return s[:i], s[i+len(sep):], true
	}
	return s, "", false
}

// cassandra reads the virtual tables of a node, which cost it almost nothing,
// and what the kernel knows about it. Never use the _ms columns of these
// tables: in 5.0.9 they are 1000 times too small.
func (r *recorder) cassandra(ctx context.Context, n node) (map[string]float64, error) {
	values := map[string]float64{}
	var name string
	var active, limit, pending int
	var done, blocked int64
	pools := n.db.Query(`SELECT name, active_tasks, active_tasks_limit, pending_tasks, completed_tasks, blocked_tasks_all_time FROM system_views.thread_pools`).IterContext(ctx)
	for pools.Scan(&name, &active, &limit, &pending, &done, &blocked) {
		values["pool."+name+".active"], values["pool."+name+".limit"] = float64(active), float64(limit)
		values["pool."+name+".pending"], values["pool."+name+".completed"] = float64(pending), float64(done)
		values["pool."+name+".blocked"] = float64(blocked)
	}
	err := pools.Close()
	for kind, table := range map[string]string{"write": "local_write_latency", "read": "local_read_latency"} {
		var space, of string
		var count int64
		rows := n.db.Query(`SELECT keyspace_name, table_name, count FROM system_views.` + table).IterContext(ctx)
		for rows.Scan(&space, &of, &count) {
			if space == keyspace || of == "paxos" {
				values[kind+"."+space+"."+of] = float64(count)
			}
		}
		err = errors.Join(err, rows.Close())
	}
	const files = `cat /proc/stat | head -1; grep -H "" /proc/pressure/cpu /proc/pressure/io /sys/fs/cgroup/cpu.pressure /sys/fs/cgroup/io.pressure; grep -w vda /proc/diskstats; cat /sys/fs/cgroup/io.stat`
	out, execErr := exec.CommandContext(ctx, "docker", "exec", n.id, "bash", "-c", files).Output()
	kernel(string(out), values)
	return values, errors.Join(err, execErr)
}

// kernel understands the files above. Times are in seconds.
func kernel(text string, values map[string]float64) {
	number := func(s string) float64 { v, _ := strconv.ParseFloat(s, 64); return v }
	for line := range strings.Lines(text) {
		f := strings.Fields(line)
		switch {
		case len(f) > 8 && f[0] == "cpu":
			for i, mode := range []string{"user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"} {
				values["vm.cpu."+mode] = number(f[i+1]) / 100
			}
		case len(f) > 19 && f[2] == "vda":
			values["vm.disk.reads"], values["vm.disk.writes"], values["vm.disk.written_bytes"] = number(f[3]), number(f[7]), number(f[9])*512
			values["vm.disk.busy"], values["vm.disk.flushes"], values["vm.disk.flush_time"] = number(f[12])/1000, number(f[18]), number(f[19])/1000
		case strings.Contains(line, "pressure") && len(f) == 5:
			file, kind, _ := strings.Cut(f[0], ":")
			of := "node"
			if strings.HasPrefix(file, "/proc") {
				of = "vm"
			}
			what := strings.TrimSuffix(filepath.Base(file), ".pressure")
			values[of+".waits."+what+"."+kind] = number(strings.TrimPrefix(f[4], "total=")) / 1e6
		case strings.Contains(line, "wbytes="):
			for _, part := range f[1:] {
				k, v, _ := strings.Cut(part, "=")
				values["node.io."+k] += number(v)
			}
		}
	}
}

// containers reads processor time and memory of all containers. What does not
// belong to this test, also a container of another test, is added up: it is noise.
func (r *recorder) containers(ctx context.Context) (map[string]float64, error) {
	var list []struct {
		ID     string            `json:"Id"`
		Image  string            `json:"Image"`
		State  string            `json:"State"`
		Labels map[string]string `json:"Labels"`
		Ports  []struct {
			PublicPort int `json:"PublicPort"`
		} `json:"Ports"`
	}
	if err := r.docker(ctx, "/containers/json", &list); err != nil {
		return nil, err
	}
	values, others := map[string]float64{}, map[string]float64{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	count := map[string]int{}
	for _, one := range list {
		name := "others"
		if one.Labels["org.testcontainers.sessionId"] == testcontainers.SessionID() {
			name = strings.SplitN(filepath.Base(one.Image), ":", 2)[0]
			count[name]++
			name += "-" + r.which(name, count[name], func(port int) bool {
				for _, p := range one.Ports {
					if p.PublicPort == port {
						return true
					}
				}
				return false
			})
		}
		wg.Go(func() {
			var u struct {
				CPU struct {
					Usage struct {
						Total float64 `json:"total_usage"`
					} `json:"cpu_usage"`
					Held struct {
						Time float64 `json:"throttled_time"`
					} `json:"throttling_data"`
				} `json:"cpu_stats"`
				Memory struct {
					Usage float64            `json:"usage"`
					Stats map[string]float64 `json:"stats"`
				} `json:"memory_stats"`
				Networks map[string]struct {
					In  float64 `json:"rx_bytes"`
					Out float64 `json:"tx_bytes"`
				} `json:"networks"`
			}
			if r.docker(ctx, "/containers/"+one.ID+"/stats?stream=0&one-shot=1", &u) != nil {
				return // it has just stopped
			}
			mu.Lock()
			defer mu.Unlock()
			if name == "others" {
				others[one.ID] = u.CPU.Usage.Total / 1e9
			} else {
				values[name+".cpu"] = u.CPU.Usage.Total / 1e9
			}
			values[name+".held_back"] += u.CPU.Held.Time / 1e9
			values[name+".memory"] += u.Memory.Usage - u.Memory.Stats["inactive_file"]
			for _, n := range u.Networks {
				values[name+".net"] += n.In + n.Out
			}
		})
	}
	wg.Wait()
	values["others.cpu"] = r.otherContainers.add(others)
	return values, nil
}

// which gives a Cassandra or Kafka container the number of its node.
func (r *recorder) which(name string, otherwise int, has func(port int) bool) string {
	var addrs []string
	switch name {
	case "cassandra":
		for _, n := range r.nodes {
			addrs = append(addrs, n.addr)
		}
	case "kafka":
		addrs = strings.Split(r.c.brokers, ",")
	}
	for i, addr := range addrs {
		_, port, _ := net.SplitHostPort(addr)
		if n, _ := strconv.Atoi(port); has(n) {
			return strconv.Itoa(i + 1)
		}
	}
	return strconv.Itoa(otherwise)
}

func (r *recorder) docker(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker"+path, nil)
	if err != nil {
		return err
	}
	resp, err := r.sock.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("docker: %s", resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (r *recorder) kafka(ctx context.Context) (map[string]float64, error) {
	values := map[string]float64{}
	for group, lag := range r.c.lagByGroup(ctx) {
		values["lag."+group] = float64(lag)
	}
	ends, err := kadm.NewClient(r.c.kafka).ListEndOffsets(ctx)
	ends.Each(func(o kadm.ListedOffset) {
		if !strings.HasPrefix(o.Topic, "__") {
			values["records."+o.Topic] += float64(o.Offset)
		}
	})
	return values, err
}

func (r *recorder) redis(ctx context.Context) (map[string]float64, error) {
	values := map[string]float64{}
	var errs []error
	for _, section := range []string{"stats", "commandstats", "memory", "cpu"} {
		text, err := r.c.redis.Info(ctx, section).Result()
		errs = append(errs, err)
		for line := range strings.Lines(text) {
			key, value, _ := strings.Cut(strings.TrimSpace(line), ":")
			if command, ok := strings.CutPrefix(key, "cmdstat_"); ok {
				for part := range strings.SplitSeq(value, ",") {
					if k, v, _ := strings.Cut(part, "="); k == "calls" || k == "usec" {
						values[command+"."+k], _ = strconv.ParseFloat(v, 64)
					}
				}
				continue
			}
			switch key {
			case "keyspace_hits", "keyspace_misses", "total_commands_processed", "used_memory", "used_cpu_sys", "used_cpu_user":
				values[key], _ = strconv.ParseFloat(value, 64)
			}
		}
	}
	return values, errors.Join(errs...)
}

// mac adds up the processor time and memory of the programs outside of Docker:
// the virtual machine, Chat, this test, and all others. A program that starts and
// ends between two looks is not seen.
func (r *recorder) mac(ctx context.Context) (map[string]float64, error) {
	out, err := exec.CommandContext(ctx, "ps", "-Axo", "pid=,rss=,time=,comm=").Output()
	mine := map[int]string{os.Getpid(): "test"}
	for _, s := range r.c.servers {
		s.mu.Lock()
		if s.cmd != nil && s.cmd.Process != nil {
			mine[s.cmd.Process.Pid] = s.name
		}
		s.mu.Unlock()
	}
	values, others := map[string]float64{}, map[string]float64{}
	for line := range strings.Lines(string(out)) {
		f := strings.Fields(line)
		if len(f) < 4 {
			continue
		}
		pid, _ := strconv.Atoi(f[0])
		rss, _ := strconv.ParseFloat(f[1], 64)
		name := mine[pid]
		switch {
		case name != "":
		case strings.Contains(line, "Virtualization.VirtualMachine"):
			name = "vm"
		default:
			name = "others"
		}
		if name == "others" {
			others[f[0]] = clock(f[2])
		} else {
			values[name+".cpu"] = clock(f[2])
		}
		values[name+".memory"] += rss * 1024
	}
	values["others.cpu"] = r.otherPrograms.add(others)
	if power, err := exec.CommandContext(ctx, "pmset", "-g", "batt").Output(); err == nil && strings.Contains(string(power), "Battery Power") {
		values["on_battery"] = 1 // then the Mac may be slower
	}
	return values, err
}

// clock reads [[days-]hours:]minutes:seconds.
func clock(text string) (seconds float64) {
	days, rest, ok := strings.Cut(text, "-")
	if !ok {
		days, rest = "0", text
	}
	d, _ := strconv.ParseFloat(days, 64)
	for part := range strings.SplitSeq(rest, ":") {
		v, _ := strconv.ParseFloat(part, 64)
		seconds = seconds*60 + v
	}
	return seconds + d*86400
}

// event keeps one measured time.
func (r *recorder) event(round, load, kind, class, device string, took time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Fprintf(r.events.w, "%q,%q,%d,%s,%s,%s,%.2f\n", round, load, time.Now().UnixMilli(), kind, class, device, float64(took)/1e6)
}

func (r *recorder) load(line any) {
	raw := must[[]byte](r.t)(json.Marshal(line))
	r.mu.Lock()
	defer r.mu.Unlock()
	_, err := r.loads.Write(append(raw, '\n'))
	check(r.t, err)
}

// jmx is what only JMX has. Each question starts a Java program in the node's
// container, which costs almost a second of processor time, so this runs between
// two loads and never during one. The difference of two files belongs to the
// load between them; RecentValues of a timer are already the difference.
var jmx = map[string]string{
	"client":    "org.apache.cassandra.metrics:type=ClientRequest,*",
	"commitlog": "org.apache.cassandra.metrics:type=CommitLog,*",
	"dropped":   "org.apache.cassandra.metrics:type=DroppedMessage,name=Dropped,*",
	"tables":    "org.apache.cassandra.metrics:type=Table,keyspace=" + keyspace + ",*",
}

func (r *recorder) dump(name string) {
	var wg sync.WaitGroup
	for _, n := range r.nodes {
		places := make(chan struct{}, 2) // for each node: they need memory too
		for what, query := range jmx {
			wg.Go(func() {
				places <- struct{}{}
				defer func() { <-places }()
				r.save(filepath.Join("jmx", strings.Join([]string{name, n.name, what}, "_")+".json.gz"), func(w io.Writer) error {
					_, err := io.WriteString(w, inside(r.t, n.addr, "nodetool sjk mxdump -q '"+query+"' 2>/dev/null"))
					return err
				})
			})
		}
	}
	wg.Wait()
}

// history saves what each node has written down itself, with the time: the pauses
// of its garbage collector, and its compactions. It replaces the former files.
func (r *recorder) history(ctx context.Context) {
	for _, n := range r.nodes {
		r.save("pauses_"+n.name+".log.gz", func(w io.Writer) error {
			_, err := io.WriteString(w, inside(r.t, n.addr, "cat /opt/cassandra/logs/gc.log* | grep ' Pause '"))
			return err
		})
		r.save("compactions_"+n.name+".csv.gz", func(w io.Writer) error {
			fmt.Fprintln(w, "at_ms,keyspace,table,bytes_in,bytes_out")
			var space, table string
			var at time.Time
			var in, out int64
			db := n.db
			if !works(ctx, db) {
				db = r.connect(n.addr)
			}
			rows := db.Query(`SELECT keyspace_name, columnfamily_name, compacted_at, bytes_in, bytes_out FROM system.compaction_history`).IterContext(ctx)
			for rows.Scan(&space, &table, &at, &in, &out) {
				fmt.Fprintf(w, "%d,%s,%s,%d,%d\n", at.UnixMilli(), space, table, in, out)
			}
			return rows.Close()
		})
	}
}

func (r *recorder) save(path string, write func(w io.Writer) error) {
	p, err := newPacked(filepath.Join(r.dir, path))
	if err == nil {
		err = errors.Join(write(p.w), p.close())
	}
	if err != nil {
		r.t.Error(err)
	}
}

// ready gives every round the same start: nothing of the round before is still
// in the memory of Cassandra, and it has this many write threads.
func (r *recorder) ready(writes int) {
	var wg sync.WaitGroup
	for _, n := range r.nodes {
		wg.Go(func() {
			out := inside(r.t, n.addr, fmt.Sprintf("nodetool flush && nodetool setconcurrency MutationStage %d && nodetool getconcurrency MutationStage", writes))
			if !strings.Contains(out, strconv.Itoa(writes)) {
				r.t.Errorf("%s: write threads: %q", n.name, out)
			}
		})
	}
	wg.Wait()
}
