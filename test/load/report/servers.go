package report

import (
	"bufio"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// Servers is what the backend had to do in a stage.
type Servers struct {
	Stage string `json:"stage"`
	// Requests to Cassandra for each confirmed message. Heavy writes are those with
	// a condition, which take several rounds between the replicas. In each of them
	// Cassandra reads once itself, and counts that as a read too.
	Heavy stats.Number `json:"heavy_writes_per_message"`
	Plain stats.Number `json:"plain_writes_per_message"`
	Reads stats.Number `json:"reads_per_message"`

	Kafka  stats.Number     `json:"kafka_oldest_s"` // the highest value: how old the oldest record was that waited
	Groups map[string]Group `json:"machines"`       // by their cluster

	Tasks  stats.Number `json:"waiting_tasks"`    // the most tasks of Chat that waited at one time
	Oldest stats.Number `json:"oldest_waiting_s"` // the highest age of any work that waited

	row int // number of the stage in the report; names can come twice
}

// wait is how old the oldest work was that waited at one moment.
type wait struct{ at, age float64 }

// waiting are the signals with the age of work that waits.
var waiting = []string{"chat_oldest_task", "kafka_oldest", "outbox_oldest"}

// Group are machines of one kind. Each value is that of the worst machine: its
// average for processors and network, its highest for memory and disk. What is not
// known is not a number.
type Group struct {
	CPU    stats.Number `json:"cpu"`
	Memory stats.Number `json:"memory"`
	Disk   stats.Number `json:"disk"`
	In     stats.Number `json:"network_in_bytes_per_s"`
	Out    stats.Number `json:"network_out_bytes_per_s"`
}

var nothing = stats.Number(math.NaN())

// raise keeps the higher value. The first one is higher than nothing.
func raise(n *stats.Number, v float64) {
	if math.IsNaN(float64(*n)) || v > float64(*n) {
		*n = stats.Number(v)
	}
}

// values are those of one series in one stage.
type values struct {
	sum, highest float64
	n            int
}

// servers reads the numbers of the monitor for all stages. The file is long, so
// it is read line by line.
func servers(path string, start time.Time, rows []Row) ([]Servers, []wait, error) {
	var waited []wait
	seen := make([]map[string]map[string]values, len(rows)) // stage, signal, labels
	err := scan(path, func(r monitor.Reading) {
		at := r.Time.Sub(start).Seconds()
		age := nothing
		for _, signal := range waiting {
			for _, v := range r.Values[signal] {
				if !math.IsNaN(float64(v)) {
					raise(&age, float64(v))
				}
			}
		}
		if at >= 0 && !math.IsNaN(float64(age)) {
			waited = append(waited, wait{at, float64(age)})
		}
		i := slices.IndexFunc(rows, func(x Row) bool { return x.From <= at && at < x.To })
		if i < 0 {
			return
		}
		if seen[i] == nil {
			seen[i] = map[string]map[string]values{}
		}
		for _, signal := range []string{"host_cpu", "host_memory", "host_disk", "host_network_in", "host_network_out", "kafka_oldest", "chat_oldest_task", "outbox_oldest", "chat_tasks_waiting", "cassandra_requests"} {
			if seen[i][signal] == nil {
				seen[i][signal] = map[string]values{}
			}
			for labels, value := range r.Values[signal] {
				v := float64(value)
				if math.IsNaN(v) {
					continue
				}
				s := seen[i][signal][labels]
				seen[i][signal][labels] = values{s.sum + v, max(s.highest, v), s.n + 1}
			}
		}
	})
	var all []Servers
	for i, x := range rows {
		if seen[i] != nil {
			s := summary(x, seen[i])
			s.row = i
			all = append(all, s)
		}
	}
	return all, waited, err
}

func summary(x Row, seen map[string]map[string]values) Servers {
	s := Servers{Stage: x.Stage, Kafka: nothing, Tasks: nothing, Oldest: nothing, Groups: map[string]Group{}}
	perMessage := func(scope string) stats.Number {
		v := seen["cassandra_requests"][`{scope="`+scope+`"}`]
		return stats.Number(v.sum / float64(v.n) / x.Confirmed) // not a number if one is missing
	}
	s.Heavy, s.Plain = perMessage("CASWrite"), perMessage("Write")
	s.Reads = perMessage("Read")
	for _, v := range seen["kafka_oldest"] {
		raise(&s.Kafka, v.highest)
	}
	for _, signal := range waiting {
		for _, v := range seen[signal] {
			raise(&s.Oldest, v.highest)
		}
	}
	for _, v := range seen["chat_tasks_waiting"] {
		raise(&s.Tasks, v.highest)
	}
	worst := func(signal string, set func(g *Group, v values)) {
		for labels, v := range seen[signal] {
			_, rest, _ := strings.Cut(labels, `cluster="`)
			cluster, _, _ := strings.Cut(rest, `"`)
			g, ok := s.Groups[cluster]
			if !ok {
				g = Group{nothing, nothing, nothing, nothing, nothing}
			}
			set(&g, v)
			s.Groups[cluster] = g
		}
	}
	worst("host_cpu", func(g *Group, v values) { raise(&g.CPU, v.sum/float64(v.n)) })
	worst("host_memory", func(g *Group, v values) { raise(&g.Memory, v.highest) })
	worst("host_disk", func(g *Group, v values) { raise(&g.Disk, v.highest) })
	worst("host_network_in", func(g *Group, v values) { raise(&g.In, v.sum/float64(v.n)) })
	worst("host_network_out", func(g *Group, v values) { raise(&g.Out, v.sum/float64(v.n)) })
	return s
}

// scan reads a file with a value in each line, up to its end or its first broken
// line.
func scan[T any](path string, f func(T)) error {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("report: %w", err)
	}
	defer func() { _ = file.Close() }()
	s := bufio.NewScanner(file)
	s.Buffer(nil, 64<<20)
	for s.Scan() {
		var v T
		if err := json.Unmarshal(s.Bytes(), &v); err != nil {
			return fmt.Errorf("report: %s: %w", filepath.Base(path), err)
		}
		f(v)
	}
	return s.Err()
}

func (r *Report) machines(line func(string, ...any)) {
	if len(r.Servers) == 0 {
		return
	}
	show := func(format string, n stats.Number, factor float64) string {
		if f := float64(n); math.IsNaN(f) || math.IsInf(f, 0) {
			return "–"
		}
		return fmt.Sprintf(format, float64(n)*factor)
	}
	perMessage := func(n stats.Number) string { return show("%.2f", n, 1) }
	percent := func(n stats.Number) string { return show("%.0f%%", n, 100) }
	mega := func(n stats.Number) string { return show("%.0f", n, 1e-6) }
	line("\n## What the servers did, stage by stage\n")
	line("Requests to Cassandra are for each confirmed message; *heavy* writes have a condition, and the reads include the one that Cassandra does itself for each of them. The machines are the worst of their group: processors (average), memory and disk (highest), network in and out in MB/s (average).\n")
	groups := map[string]bool{}
	for _, s := range r.Servers {
		for name := range s.Groups {
			groups[name] = true
		}
	}
	names := slices.Sorted(maps.Keys(groups))
	line("| Stage | Heavy writes | Plain writes | Reads | Kafka: oldest that waits | %s |", strings.Join(names, " | "))
	line("|---|---:|---:|---:|---:|%s", strings.Repeat("---|", len(names)))
	for _, s := range r.Servers {
		cells := make([]string, 0, len(names))
		for _, name := range names {
			g, ok := s.Groups[name]
			if !ok {
				cells = append(cells, "–")
				continue
			}
			cells = append(cells, fmt.Sprintf("%s, %s, %s, %s/%s", percent(g.CPU), percent(g.Memory), percent(g.Disk), mega(g.In), mega(g.Out)))
		}
		line("| %s | %s | %s | %s | %s | %s |", s.Stage, perMessage(s.Heavy), perMessage(s.Plain), perMessage(s.Reads), show("%.1f s", s.Kafka, 1), strings.Join(cells, " | "))
	}
}
