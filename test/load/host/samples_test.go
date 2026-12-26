package host

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestSamplesOfLinux(t *testing.T) {
	proc := t.TempDir()
	for name, text := range map[string]string{
		"stat":           "cpu  100 0 50 800 25 0 25 0 0 0\ncpu0 1 1 1 1\ncpu1 1 1 1 1\nctxt 99\nbtime 1766700000\n",
		"loadavg":        "3.50 1.00 0.50 2/300 1234\n",
		"meminfo":        "MemTotal:        8000 kB\nMemFree:  10 kB\nMemAvailable:   2000 kB\n",
		"vmstat":         "nr_free 1\noom_kill 2\n",
		"net/dev":        "Inter-|   Receive\n face |bytes\n    lo: 1 1 0 0 0 0 0 0 1 1 0 0 0 0 0 0\n  ens5:1000 10 1 2 0 0 0 0 2000 20 3 4 0 0 0 0\n",
		"net/snmp":       "Ip: Forwarding DefaultTTL\nIp: 1 64\nTcp: ActiveOpens CurrEstab RetransSegs\nTcp: 5 777 12\nUdp: InErrors RcvbufErrors\nUdp: 3 4\n",
		"net/netstat":    "TcpExt: SyncookiesSent ListenDrops\nTcpExt: 0 6\n",
		"pressure/io":    "some avg10=0.00 avg60=0.00 avg300=0.00 total=2500000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=1\n",
		"diskstats":      " 259 0 nvme1n1 100 0 16 50 200 0 32 300 0 400 350 0 0 0 0\n 259 1 nvme1n1p1 1 1 1 1 1 1 1 1 1 1 1\n",
		"sys/fs/file-nr": "1234 0 99999\n",
	} {
		path := filepath.Join(proc, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got := map[string]float64{}
	for _, s := range read(context.Background(), proc, []string{t.TempDir()}) {
		got[s.Name+s.Labels.String()] = s.Value
	}
	for name, want := range map[string]float64{
		`host_cpu_seconds_total{mode="idle"}`:    8,
		`host_cpus`:                              2,
		`host_load1`:                             3.5,
		`host_memory_bytes{kind="MemAvailable"}`: 2000 * 1024,
		`host_oom_kills_total`:                   2,
		`host_network_bytes_total{device="ens5",direction="in"}`:    1000,
		`host_network_dropped_total{device="ens5",direction="out"}`: 4,
		`host_tcp_connections`:                                        777,
		`host_tcp_retransmits_total`:                                  12,
		`host_udp_receive_buffer_full_total`:                          4,
		`host_tcp_listen_drops_total`:                                 6,
		`host_waiting_seconds_total{for="io"}`:                        2.5,
		`host_disk_operations_total{device="nvme1n1",kind="write"}`:   200,
		`host_disk_bytes_total{device="nvme1n1",kind="write"}`:        32 * 512,
		`host_disk_wait_seconds_total{device="nvme1n1",kind="write"}`: 0.3,
		`host_disk_busy_seconds_total{device="nvme1n1"}`:              0.4,
		`host_files_open`:                                             1234,
	} {
		if v, ok := got[name]; !ok || v != want {
			t.Errorf("%s: got %v (%v), want %v", name, v, ok, want)
		}
	}
	for name := range got {
		if name == `host_network_bytes_total{device="lo",direction="in"}` || name == `host_disk_busy_seconds_total{device="nvme1n1p1"}` {
			t.Errorf("%s is not wanted", name)
		}
	}
	r := &reader{}
	r.exceeded("ens5", "NIC statistics:\n     tx_timeout: 0\n     bw_out_allowance_exceeded: 17\n     conntrack_allowance_available: 9\n")
	if len(r.samples) != 1 || r.samples[0].Value != 17 || r.samples[0].Labels["limit"] != "bw_out" {
		t.Errorf("got %+v", r.samples)
	}
}
