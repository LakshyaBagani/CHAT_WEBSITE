package host

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
)

// Samples reads all numbers about a machine. Without /proc there are only those
// of the disks.
func Samples(ctx context.Context, disks []string) []prom.Sample { return read(ctx, "/proc", disks) }

type reader struct {
	proc    string
	samples []prom.Sample
}

func (r *reader) add(name string, value float64, labels ...string) {
	var l prom.Labels
	for i := 0; i+1 < len(labels); i += 2 {
		if l == nil {
			l = prom.Labels{}
		}
		l[labels[i]] = labels[i+1]
	}
	r.samples = append(r.samples, prom.Sample{Name: "host_" + name, Labels: l, Value: value})
}

// lines gives the words of each line of a file. Files that do not exist have
// none.
func (r *reader) lines(name string) (lines [][]string) {
	f, err := os.Open(filepath.Join(r.proc, name))
	if err != nil {
		return nil
	}
	defer func() { _ = f.Close() }()
	for scan := bufio.NewScanner(f); scan.Scan(); {
		if words := strings.Fields(scan.Text()); len(words) > 0 {
			lines = append(lines, words)
		}
	}
	return lines
}

func number(words []string, i int) float64 {
	if i >= len(words) {
		return 0
	}
	v, _ := strconv.ParseFloat(words[i], 64)
	return v
}

func read(ctx context.Context, proc string, disks []string) []prom.Sample {
	r := &reader{proc: proc}
	r.processors()
	r.memory()
	r.blocks()
	r.network()
	r.pressure()
	for _, path := range disks {
		if used, whole := Disk(path); whole > 0 {
			r.add("disk_used_bytes", float64(used), "path", path)
			r.add("disk_size_bytes", float64(whole), "path", path)
		}
	}
	r.allowance(ctx)
	return r.samples
}

func (r *reader) processors() {
	n := 0
	for _, l := range r.lines("stat") {
		switch {
		case l[0] == "cpu":
			for i, mode := range []string{"user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"} {
				r.add("cpu_seconds_total", number(l, i+1)/ticksPerSecond, "mode", mode)
			}
		case strings.HasPrefix(l[0], "cpu"):
			n++
		case l[0] == "ctxt":
			r.add("context_switches_total", number(l, 1))
		case l[0] == "btime":
			r.add("boot_time_seconds", number(l, 1))
		}
	}
	if n > 0 {
		r.add("cpus", float64(n))
	}
	for _, l := range r.lines("loadavg") {
		r.add("load1", number(l, 0))
	}
	for _, l := range r.lines("sys/fs/file-nr") {
		r.add("files_open", number(l, 0))
	}
}

func (r *reader) memory() {
	for _, l := range r.lines("meminfo") {
		name := strings.TrimSuffix(l[0], ":")
		switch name {
		case "MemTotal", "MemAvailable", "Cached", "Dirty", "SwapTotal", "SwapFree":
			r.add("memory_bytes", number(l, 1)*1024, "kind", name)
		}
	}
	for _, l := range r.lines("vmstat") {
		if l[0] == "oom_kill" {
			r.add("oom_kills_total", number(l, 1))
		}
	}
}

var whole = regexp.MustCompile(`^(nvme\d+n\d+|xvd[a-z]+|sd[a-z]+|vd[a-z]+)$`) // disks, not their parts

func (r *reader) blocks() {
	const sector = 512
	for _, l := range r.lines("diskstats") {
		if len(l) < 14 || !whole.MatchString(l[2]) {
			continue
		}
		for kind, at := range map[string]int{"read": 3, "write": 7} {
			r.add("disk_operations_total", number(l, at), "device", l[2], "kind", kind)
			r.add("disk_bytes_total", number(l, at+2)*sector, "device", l[2], "kind", kind)
			r.add("disk_wait_seconds_total", number(l, at+3)/1000, "device", l[2], "kind", kind)
		}
		r.add("disk_busy_seconds_total", number(l, 12)/1000, "device", l[2])
	}
}

func (r *reader) network() {
	for _, l := range r.lines("net/dev") {
		device, first, ok := strings.Cut(strings.Join(l, " "), ":")
		if !ok || device == "lo" || strings.HasPrefix(device, "veth") || strings.HasPrefix(device, "br-") || device == "docker0" {
			continue
		}
		values := strings.Fields(first)
		for i, what := range []string{"bytes", "packets", "errors", "dropped"} {
			r.add("network_"+what+"_total", number(values, i), "device", device, "direction", "in")
			r.add("network_"+what+"_total", number(values, i+8), "device", device, "direction", "out")
		}
	}
	// Two lines for each protocol: the names, and the values.
	for _, file := range []string{"net/snmp", "net/netstat"} {
		lines := r.lines(file)
		for i := 0; i+1 < len(lines); i += 2 {
			for at, name := range lines[i] {
				if metric, ok := protocols[strings.TrimSuffix(lines[i][0], ":")+name]; ok {
					r.add(metric, number(lines[i+1], at))
				}
			}
		}
	}
	for _, l := range r.lines("sys/net/netfilter/nf_conntrack_count") {
		r.add("conntrack_entries", number(l, 0))
	}
}

var protocols = map[string]string{
	"TcpCurrEstab": "tcp_connections", "TcpRetransSegs": "tcp_retransmits_total", "TcpOutSegs": "tcp_segments_out_total",
	"TcpAttemptFails": "tcp_failed_connects_total", "TcpEstabResets": "tcp_resets_total",
	"TcpExtListenOverflows": "tcp_listen_overflows_total", "TcpExtListenDrops": "tcp_listen_drops_total", "TcpExtTCPTimeouts": "tcp_timeouts_total",
	"UdpInErrors": "udp_errors_in_total", "UdpRcvbufErrors": "udp_receive_buffer_full_total", "UdpSndbufErrors": "udp_send_buffer_full_total",
}

// pressure is the time in which programs had to wait for something.
func (r *reader) pressure() {
	for _, what := range []string{"cpu", "io", "memory"} {
		for _, l := range r.lines("pressure/" + what) {
			if _, total, ok := strings.Cut(l[len(l)-1], "total="); ok && l[0] == "some" {
				us, _ := strconv.ParseFloat(total, 64)
				r.add("waiting_seconds_total", us/1e6, "for", what)
			}
		}
	}
}

const toolLimit = 3 * time.Second

// allowance reads how often AWS has held back packets, because the machine was
// over the limits of its type. Nothing else shows this.
func (r *reader) allowance(ctx context.Context) {
	tool, err := exec.LookPath("ethtool")
	if err != nil {
		return
	}
	for _, l := range r.lines("net/dev") {
		device, _, ok := strings.Cut(l[0], ":")
		if !ok || !strings.HasPrefix(device, "e") { // eth0, ens5, enp0s1
			continue
		}
		ctx, cancel := context.WithTimeout(ctx, toolLimit)
		raw, err := exec.CommandContext(ctx, tool, "-S", device).Output() //nolint:gosec // a name from /proc
		cancel()
		if err == nil {
			r.exceeded(device, string(raw))
		}
	}
}

func (r *reader) exceeded(device, text string) {
	for line := range strings.Lines(text) {
		name, value, _ := strings.Cut(strings.TrimSpace(line), ":")
		if what, ok := strings.CutSuffix(name, "_allowance_exceeded"); ok {
			r.add("network_held_back_total", number(strings.Fields(value), 0), "device", device, "limit", what)
		}
	}
}
