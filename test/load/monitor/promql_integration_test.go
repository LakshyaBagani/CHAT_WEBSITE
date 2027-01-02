//go:build integration

package monitor

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

// The same Prometheus that runs in deploy/compose.yaml.
const image = "prom/prometheus:v3.17.0"

type (
	object = map[string]any
	array  = []any
)

// Prometheus itself reads all expressions, and tries out those that stop a run.
func TestExpressionsInPrometheus(t *testing.T) {
	var rules array
	add := func(name, expr string) { rules = append(rules, object{"record": "x:" + name, "expr": expr}) }
	for _, s := range Signals {
		add("signal_"+s.Name, s.Expr)
	}
	for _, r := range Rules {
		add("rule_"+r.Name, r.Expr)
	}
	for _, f := range facts {
		add(f.Name, f.Expr)
	}
	add("servers", serversExpr)
	add("containers", containersExpr)

	in := func(series, values string) object { return object{"series": series, "values": values} }
	cpu := func(host, cluster string, idle string) array {
		return array{
			in(`host_cpu_seconds_total{host="`+host+`",cluster="`+cluster+`",mode="idle"}`, "0+"+idle+"x40"),
			in(`host_cpu_seconds_total{host="`+host+`",cluster="`+cluster+`",mode="user"}`, "0+10x40"),
			in(`host_cpus{host="`+host+`",cluster="`+cluster+`"}`, "4x40"),
		}
	}
	var tests array
	try := func(name string, series array, record string, want ...object) {
		var expected array
		for _, w := range want {
			expected = append(expected, w)
		}
		tests = append(tests, object{
			"name": name, "interval": "10s", "input_series": series,
			"promql_expr_test": array{object{"expr": "x:" + record, "eval_time": "5m", "exp_samples": expected}},
		})
	}
	is := func(record, labels string, v float64) object {
		return object{"labels": "x:" + record + labels, "value": v}
	}
	try("a busy app server, and a busy worker that does not matter", append(cpu("app-1", "app", "0.5"), cpu("worker-1", "workers", "0")...),
		"rule_app_cpu", is("rule_app_cpu", `{cluster="app",host="app-1"}`, 1-0.5/10.5))
	try("an app server with time left", cpu("app-1", "app", "10"), "rule_app_cpu")
	try("a shard without a master", array{
		in(`chat_master{shard="s0",instance="a"}`, "0x40"), in(`chat_master{shard="s0",instance="b"}`, "0x40"), in(`chat_master{shard="s1",instance="b"}`, "1x40"),
	}, "rule_no_master", is("rule_no_master", `{shard="s0"}`, 0))
	try("a shard with two masters", array{
		in(`chat_master{shard="s0",instance="a"}`, "1x40"), in(`chat_master{shard="s0",instance="b"}`, "1x40"), in(`chat_master{shard="s1",instance="b"}`, "1x40"),
	}, "rule_two_masters", is("rule_two_masters", `{shard="s0"}`, 2))
	try("one topic falls behind, one is late but catches up", array{
		in(`kafka_consumer_oldest_seconds{topic="chat.copies",instance="a"}`, "0+2x40"), in(`kafka_consumer_oldest_seconds{topic="chat.receipts",instance="a"}`, "400-10x40"),
	}, "rule_kafka_backlog", is("rule_kafka_backlog", `{topic="chat.copies"}`, 60))
	try("a disk of a bookie", array{
		in(`host_disk_used_bytes{cluster="bookie",host="c-1",path="/data"}`, "81x40"), in(`host_disk_size_bytes{cluster="bookie",host="c-1",path="/data"}`, "100x40"),
		in(`host_disk_used_bytes{cluster="app",host="app-1",path="/"}`, "81x40"), in(`host_disk_size_bytes{cluster="app",host="app-1",path="/"}`, "100x40"),
	}, "rule_bookkeeper_disk", is("rule_bookkeeper_disk", `{cluster="bookie",host="c-1",path="/data"}`, 0.81))
	try("disks of BookKeeper", array{
		in(`host_disk_used_bytes{cluster="bookie",host="b-1",path="/ledgers"}`, "81x40"), in(`host_disk_size_bytes{cluster="bookie",host="b-1",path="/ledgers"}`, "100x40"),
		in(`host_disk_used_bytes{cluster="bookie",host="b-2",path="/ledgers"}`, "79x40"), in(`host_disk_size_bytes{cluster="bookie",host="b-2",path="/ledgers"}`, "100x40"),
		in(`host_disk_used_bytes{cluster="app",host="app-1",path="/var/lib/chat-index"}`, "85x40"), in(`host_disk_size_bytes{cluster="app",host="app-1",path="/var/lib/chat-index"}`, "100x40"),
		in(`host_disk_used_bytes{cluster="app",host="app-1",path="/"}`, "85x40"), in(`host_disk_size_bytes{cluster="app",host="app-1",path="/"}`, "100x40"),
	}, "rule_bookkeeper_disk", is("rule_bookkeeper_disk", `{cluster="bookie",host="b-1",path="/ledgers"}`, 0.81),
		is("rule_bookkeeper_disk", `{cluster="app",host="app-1",path="/var/lib/chat-index"}`, 0.85))
	try("a bookie that is gone", array{in(`up{job="bookie",cluster="bookie",host="b-1"}`, "1x25 0x20")},
		"rule_silent", is("rule_silent", `{job="bookie",cluster="bookie",host="b-1"}`, 0))
	try("a program that has started again", array{
		in(`container_start_time_seconds{host="app-1",service="chat"}`, "100x25 500x20"), in(`container_start_time_seconds{host="app-1",service="user"}`, "100x40"),
	}, "rule_restart", is("rule_restart", `{host="app-1",service="chat"}`, 1))
	try("memory", array{
		in(`host_oom_kills_total{host="app-1"}`, "0x40"),
		in(`container_oom_killed{host="app-1",service="chat"}`, "0x25 1x20"), in(`container_oom_killed{host="app-1",service="user"}`, "1x40"), // that one is old
	}, "rule_out_of_memory", is("rule_out_of_memory", `{host="app-1",service="chat"}`, 1))
	try("a server that is gone", array{in(`up{job="services",service="chat",host="app-1"}`, "1x25 0x20"), in(`up{job="other"}`, "0x40")},
		"rule_silent", is("rule_silent", `{job="services",service="chat",host="app-1"}`, 0))
	try("a member of ZooKeeper that is gone", array{in(`up{job="zookeeper",cluster="kafka",host="kafka-1"}`, "1x25 0x20"), in(`up{job="kafka",cluster="kafka",host="kafka-1"}`, "1x40")},
		"rule_silent_other", is("rule_silent_other", `{job="zookeeper",service="zookeeper",cluster="kafka",host="kafka-1"}`, 0))
	try("Redis is gone", array{in(`redis_up{server="r"}`, "1x25 0x20"), in(`postgres_up{server="p"}`, "1x40")},
		"rule_silent_database", is("rule_silent_database", `{server="r",service="redis"}`, 0))
	try("who answers", array{
		in(`up{job="services",service="chat",host="app-1"}`, "1x40"), in(`up{job="bookie",host="c-1"}`, "0x40"), in(`up{job="agents",host="c-1"}`, "1x40"), in(`postgres_up{server="p"}`, "1x40"),
	}, "servers", is("servers", `{job="services",service="chat",host="app-1"}`, 1), is("servers", `{job="bookie",service="bookie",host="c-1"}`, 0), is("servers", `{service="postgres",server="p"}`, 1))
	box := func(service, runs, ill, starts string) array {
		labels := `{host="app-1",service="` + service + `"}`
		return array{in("container_running"+labels, runs), in("container_unhealthy"+labels, ill), in("container_starting"+labels, starts)}
	}
	try("containers", slices.Concat(box("chat", "1x40", "0x40", "0x40"), box("user", "1x40", "0x40", "1x40"), box("call", "0x40", "1x40", "0x40")),
		"containers", is("containers", `{host="app-1",service="chat"}`, 1), is("containers", `{host="app-1",service="user"}`, 0), is("containers", `{host="app-1",service="call"}`, -1))
	try("a queue that was full for the first time", array{
		in(`conn_queue_full_total{queue="send",instance="a"}`, "_x26 3x20"), in(`conn_queue_full_total{queue="calls",instance="a"}`, "5x40"),
	}, "rule_full_queue", is("rule_full_queue", `{queue="send"}`, 3))
	guess := 1.2 // Prometheus knows 50 of the 60 seconds
	try("a queue that was full again", array{in(`conn_queue_full_total{queue="send",instance="a"}`, "2x26 5x20")},
		"rule_full_queue", is("rule_full_queue", `{queue="send"}`, 3*guess))
	try("a record that was given up", array{in(`kafka_consumer_failed_total{service="chat",topic="chat.copies",instance="a"}`, "_x20 1x20")},
		"rule_given_up", is("rule_given_up", `{service="chat",topic="chat.copies"}`, 1))
	try("nothing is left to do", array{
		in(`chat_tasks_waiting{instance="a"}`, "0x40"), in(`kafka_consumer_oldest_seconds{topic="chat.copies"}`, "0.2x40"), in(`outbox_oldest_seconds{service="user"}`, "0x40"),
	}, "backlog", is("backlog", `{}`, 0))
	try("work is left", array{
		in(`chat_tasks_waiting{instance="a"}`, "7x40"), in(`kafka_consumer_oldest_seconds{topic="chat.copies"}`, "9x40"),
	}, "backlog", is("backlog", `{}`, 8))
	try("the oldest work", array{
		in(`chat_oldest_task_seconds{instance="a"}`, "7x40"), in(`kafka_consumer_oldest_seconds{topic="chat.copies"}`, "9x40"),
	}, "oldest", is("oldest", `{}`, 9))
	try("connections that are not spread evenly", array{
		in(`conn_open{instance="a",kind="app"}`, "1500x40"), in(`conn_open{instance="b",kind="app"}`, "500x40"),
	}, "spread", is("spread", `{}`, 1.5))
	try("too few connections to say that", array{
		in(`conn_open{instance="a",kind="app"}`, "15x40"), in(`conn_open{instance="b",kind="app"}`, "5x40"),
	}, "spread")
	try("a disk of a bookie that fills, and one that does not", array{
		in(`host_disk_used_bytes{cluster="bookie",host="c-1",path="/data"}`, "0+10x40"), in(`host_disk_size_bytes{cluster="bookie",host="c-1",path="/data"}`, "1000x40"),
		in(`host_disk_used_bytes{cluster="bookie",host="c-1",path="/log"}`, "700x40"), in(`host_disk_size_bytes{cluster="bookie",host="c-1",path="/log"}`, "1000x40"),
	}, "disk_left", is("disk_left", `{}`, 500))
	logs := func(used string) array {
		return array{
			in(`host_disk_used_bytes{cluster="bookie",host="c-1",path="/journal"}`, used), in(`host_disk_size_bytes{cluster="bookie",host="c-1",path="/journal"}`, "1000x40"),
		}
	}
	try("a commit log that fills its quarter", logs("0+10x40"), "disk_left")
	try("a commit log that grows far beyond it", logs("200+10x40"), "disk_left", is("disk_left", `{}`, 300))

	fills := func(cluster, path, used string) array {
		labels := `{cluster="` + cluster + `",host="h-1",path="` + path + `"}`
		return array{in("host_disk_used_bytes"+labels, used), in("host_disk_size_bytes"+labels, "1000x40")}
	}
	try("a bookie that fills", fills("bookie", "/ledgers", "0+10x40"), "disk_left", is("disk_left", `{}`, 500))
	try("the index of Chat that fills", fills("app", "/var/lib/chat-index", "0+10x40"), "disk_left", is("disk_left", `{}`, 500))
	try("the system disk of a bookie that fills", fills("bookie", "/", "0+10x40"), "disk_left", is("disk_left", `{}`, 500))
	try("the system disk of an app server is not this rule's", fills("app", "/", "0+10x40"), "disk_left")
	try("the journal of a bookie that begins", fills("bookie", "/journal", "0+10x40"), "disk_left")
	try("the journal of a bookie that does not stop", fills("bookie", "/journal", "200+10x40"), "disk_left", is("disk_left", `{}`, 300))

	dir := t.TempDir()
	write := func(name string, v any) { // JSON is YAML too
		raw, err := json.MarshalIndent(v, "", " ")
		if err == nil {
			err = os.WriteFile(filepath.Join(dir, name), raw, 0o644) //nolint:gosec // the container has another user
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(dir, 0o755); err != nil { //nolint:gosec // the same
		t.Fatal(err)
	}
	write("rules.yaml", object{"groups": array{object{"name": "load", "interval": "10s", "rules": rules}}})
	write("tests.yaml", object{"rule_files": array{"rules.yaml"}, "evaluation_interval": "10s", "tests": tests})
	for _, args := range [][]string{{"check", "rules", "--lint=none", "/work/rules.yaml"}, {"test", "rules", "/work/tests.yaml"}} {
		cmd := exec.CommandContext(t.Context(), "docker", append([]string{"run", "--rm", "--network", "none", "-v", dir + ":/work:ro", "--entrypoint", "promtool", image}, args...)...) //nolint:gosec // fixed words
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("promtool %s: %v\n%s", args[0], err, out)
		}
	}
}
