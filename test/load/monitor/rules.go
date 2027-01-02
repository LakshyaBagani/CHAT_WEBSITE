package monitor

import (
	"math"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

// Signal is an expression whose values are kept for the charts. Names have only
// words, because they are also names of charts.
type Signal struct {
	Name string
	Expr string
}

// Rule names something that is bad. Its expression gives a value only for what
// is bad now.
type Rule struct {
	Name string
	Text string
	Expr string
	For  time.Duration // it must be bad for so long
	Stop bool          // the run must end; else it is a hint for a bottleneck
	// Ceiling is what the rule means in a run that looks for limits. There, Down
	// and Goal end only the growth, and Safety is a danger that ends the run.
	// Setting is a limit that was configured.
	Ceiling search.Ceiling
}

const (
	hosts    = `(1 - sum by (host, cluster) (rate(host_cpu_seconds_total{mode=~"idle|iowait"}[30s])) / sum by (host, cluster) (rate(host_cpu_seconds_total[30s])))`
	disks    = `(host_disk_used_bytes / host_disk_size_bytes)`
	behind   = `max by (topic) (kafka_consumer_oldest_seconds)`
	masters  = `sum by (shard) (chat_master)`
	database = `histogram_quantile(0.99, sum by (le, service, dependency) (rate(dependency_duration_seconds_bucket[30s])))`
)

func quantile(q, metric, by string) string {
	labels := "le"
	if by != "" {
		labels += ", " + by
	}
	return "histogram_quantile(" + q + ", sum by (" + labels + ") (rate(" + metric + "_bucket[30s])))"
}

// index is the disk on which a Chat server finds its messages again.
const index = "/var/lib/chat-index"

// stores is an expression for all disks that grow with the messages: those of
// the bookies, and the index of Chat. What is before and after the labels is the same
// for both.
func stores(before, after string) string {
	return "(" + before + `{cluster="bookie"}` + after + " or " + before + `{path="` + index + `"}` + after + ")"
}

func rate(metric, by string) string { return "sum by (" + by + ") (rate(" + metric + "[30s]))" }

// grows finds counters that have become higher. The second part is for those that
// are new: they begin with 1 and not with 0, so nothing has increased.
func grows(metric, by, within string) string {
	sum := "sum by (" + by + ") "
	return sum + "(increase(" + metric + "[" + within + "])) > 0 or " + sum + "(" + metric + " unless " + metric + " offset " + within + ") > 0"
}

// storeWork is how much Chat sends to BookKeeper in a second.
func storeWork(kind string) string {
	return `label_replace(sum(rate(chat_bk_` + kind + `_total[30s])), "kind", "` + kind + `", "", "")`
}

// Signals are asked every ten seconds.
var Signals = []Signal{
	// Machines.
	{"host_cpu", hosts},
	{"host_cpus", `max by (host, cluster) (host_cpus)`},
	{"host_memory", `1 - sum by (host, cluster) (host_memory_bytes{kind="MemAvailable"}) / sum by (host, cluster) (host_memory_bytes{kind="MemTotal"})`},
	{"host_disk", `max by (host, cluster, path) ` + disks},
	{"host_disk_busy", `max by (host, cluster, device) (rate(host_disk_busy_seconds_total[30s]))`},
	{"host_disk_write_wait", `sum by (host, cluster) (rate(host_disk_wait_seconds_total{kind="write"}[30s])) / sum by (host, cluster) (rate(host_disk_operations_total{kind="write"}[30s]))`},
	{"host_network_in", `sum by (host, cluster) (rate(host_network_bytes_total{direction="in"}[30s]))`},
	{"host_network_out", `sum by (host, cluster) (rate(host_network_bytes_total{direction="out"}[30s]))`},
	{"host_network_held_back", rate("host_network_held_back_total", "host, cluster, limit")},
	{"host_waiting", `max by (host, cluster, for) (rate(host_waiting_seconds_total[30s]))`},
	{"host_tcp_connections", `sum by (host, cluster) (host_tcp_connections)`},
	{"host_tcp_retransmits", rate("host_tcp_retransmits_total", "host, cluster")},
	{"container_cpu", rate("container_cpu_seconds_total", "service")},
	{"container_memory", `max by (service) (container_memory_bytes)`},
	{"container_memory_share", `max by (service) (container_memory_bytes / container_memory_limit_bytes)`},

	// Every service.
	{"service_cpu", rate("process_cpu_seconds_total", "service")},
	{"service_memory", `max by (service) (process_resident_memory_bytes)`},
	{"service_goroutines", `max by (service) (go_goroutines)`},
	{"service_gc", rate("go_gc_duration_seconds_sum", "service")},
	{"service_files", `max by (service) (process_open_fds / process_max_fds)`},
	{"http_rate", rate("http_server_duration_seconds_count", "service")},
	{"http_p99", quantile("0.99", "http_server_duration_seconds", "service")},
	{"http_failed", `sum by (service) (rate(http_server_duration_seconds_count{status=~"5.."}[30s]))`},
	{"rpc_rate", rate("rpc_server_duration_seconds_count", "service")},
	{"rpc_p99", quantile("0.99", "rpc_server_duration_seconds", "service")},
	{"rpc_failed", `sum by (service, code) (rate(rpc_server_duration_seconds_count{code=~"Unavailable|DeadlineExceeded|Internal|Unknown|ResourceExhausted"}[30s]))`},
	{"dependency_rate", rate("dependency_duration_seconds_count", "service, dependency")},
	{"dependency_p50", quantile("0.50", "dependency_duration_seconds", "service, dependency")},
	{"dependency_p99", database},
	{"dependency_failed", `sum by (service, dependency, result) (rate(dependency_duration_seconds_count{result=~"error|timeout"}[30s]))`},
	{"breaker_open", `max by (service, dependency) (breaker_open)`},

	// Chat and Connection.
	{"chat_send_p50", quantile("0.50", "chat_send_seconds", "")},
	{"chat_send_p95", quantile("0.95", "chat_send_seconds", "")},
	{"chat_send_p99", quantile("0.99", "chat_send_seconds", "")},
	{"chat_delivery_p50", quantile("0.50", "chat_delivery_seconds", "")},
	{"chat_delivery_p95", quantile("0.95", "chat_delivery_seconds", "")},
	{"chat_delivery_p99", quantile("0.99", "chat_delivery_seconds", "")},
	{"chat_send_rate", rate("chat_send_total", "result")},
	{"chat_tasks_waiting", `sum(chat_tasks_waiting)`},
	{"chat_oldest_task", `max(chat_oldest_task_seconds)`},
	{"chat_masters", masters},
	{"chat_fenced", `sum(rate(chat_fenced_total[30s]))`},
	{"chat_actors", `sum(chat_actors)`},
	{"chat_cache_bytes", `max(chat_cache_bytes)`},
	{"store_append_p50", quantile("0.50", "chat_bk_append_seconds", "")},
	{"store_append_p99", quantile("0.99", "chat_bk_append_seconds", "")},
	{"store_append_p99_worst", `max(` + quantile("0.99", "chat_bk_append_seconds", "shard") + `)`},
	{"store_waiting", `sum(chat_bk_waiting_changes)`},
	{"store_pause_p99", quantile("0.99", "chat_bk_pause_seconds", "")},
	{"store_failures", `sum(rate(chat_bk_failures_total[30s]))`},
	{"store_work", storeWork("entries") + " or " + storeWork("changes") + " or " + storeWork("bytes")},
	{"store_live_bytes", `sum(chat_bk_live_bytes)`},
	{"chat_fanout_wait_p99", quantile("0.99", "chat_fanout_wait_seconds", "topic")},
	{"conn_open", `sum(conn_open)`},
	{"conn_open_most", `max(sum by (instance) (conn_open))`},
	{"conn_closed", rate("conn_closed_total", "code")},
	{"conn_frames", rate("conn_frames_total", "direction")},
	{"conn_frame_p99", quantile("0.99", "conn_frame_seconds", "")},
	{"conn_queue_full", rate("conn_queue_full_total", "queue")},
	{"conn_rate_limited", `sum(rate(conn_rate_limited_total[30s]))`},
	{"conn_attach_failed", `sum(rate(conn_attach_failed_total[30s]))`},

	// Work that waits.
	{"kafka_oldest", behind},
	{"kafka_failed", rate("kafka_consumer_failed_total", "service, topic")},
	{"outbox_oldest", `max by (service) (outbox_oldest_seconds)`},
	{"acl_unsynced_oldest", `max by (service) (acl_unsynced_oldest_seconds)`},
	{"push_age_p95", quantile("0.95", "push_age_seconds", "")},

	// Calls.
	{"call_active", `sum(call_active)`},
	{"livekit_rooms", `sum(livekit_room_total)`},
	{"livekit_people", `sum(livekit_participant_total)`},
	{"turn_bytes", `sum(rate(turn_total_traffic_sentb[30s]))`},

	// The gateway.
	{"gateway_rate", `sum by (envoy_response_code_class) (rate(envoy_cluster_upstream_rq_xx[30s]))`},
	{"gateway_connections", `sum(envoy_http_downstream_cx_active)`},
	{"gateway_overflow", `sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_cx_overflow[30s])) + sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_rq_pending_overflow[30s]))`},

	// The stores themselves. Times of a bookie come in milliseconds.
	{"bookie_add_p99", `max by (host) (bookkeeper_server_ADD_ENTRY_REQUEST{success="true",quantile="0.99"}) / 1e3`},
	{"bookie_adds", `sum by (host) (rate(bookkeeper_server_ADD_ENTRY_REQUEST_count{success="true"}[30s]))`},
	{"bookie_add_failed", `sum by (host) (rate(bookkeeper_server_ADD_ENTRY_REQUEST_count{success="false"}[30s]))`},
	{"bookie_sync_p99", `max by (host) (bookie_journal_JOURNAL_SYNC{success="true",quantile="0.99"}) / 1e3`},
	{"bookie_journal_waiting", `sum by (host) (bookie_journal_JOURNAL_QUEUE_SIZE)`},
	{"kafka_produce_p99", `max(kafka_network_requestmetrics_totaltimems_99thpercentile{request="Produce"}) / 1e3`},
	{"kafka_idle", `min(kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent_oneminuterate)`},
	{"redis_operations", `sum(rate(redis_commands_processed_total[30s]))`},
	{"redis_cpu", `sum(rate(redis_cpu_main_seconds_total[30s]))`},
	{"redis_memory", `max(redis_memory_used_bytes)`},
	{"redis_clients", `sum(redis_connected_clients)`},
	{"postgres_connections", `sum by (state) (postgres_connections)`},
	{"postgres_transactions", `sum by (database) (rate(postgres_commits_total[30s]) + rate(postgres_rollbacks_total[30s]))`},
	{"postgres_oldest_transaction", `max(postgres_oldest_transaction_seconds)`},
	{"postgres_waiting", `sum by (kind) (postgres_waiting)`},
}

// Rules are looked at every ten seconds. The first one that was broken is the
// best hint for the bottleneck.
var Rules = []Rule{
	{"app_cpu", "an app server uses more than 90% of its processors", hosts + ` > 0.9 and on (cluster) group by (cluster) (host_cpus{cluster=~"app|connection|chat|shared"})`, 2 * time.Minute, true, search.Goal},
	// From 95% on a bookie takes no more entries, and with too few of them nobody can write.
	{"bookkeeper_disk", "a disk of a bookie, or of the index of Chat, is 80% full", `host_disk_used_bytes{cluster="bookie"} / host_disk_size_bytes >= 0.8 or host_disk_used_bytes{path="` + index + `"} / host_disk_size_bytes >= 0.8`, 0, true, search.Safety},
	{"disk", "a disk is 90% full", `max by (host, cluster, path) ` + disks + ` >= 0.9`, 0, true, search.Safety},
	{"restart", "a program has started again", `changes(container_start_time_seconds[2m]) > 0`, 0, true, search.Down},
	{"out_of_memory", "the system has killed a program because there was no memory", `increase(host_oom_kills_total[2m]) > 0 or container_oom_killed > 0 unless container_oom_killed offset 3m > 0`, 0, true, search.Down},
	{"silent", "a service or a machine does not answer", `up{job=~"services|gateway|agents|bookie|kafka"} == 0`, time.Minute, true, search.Down},
	{"no_master", "a shard has no master", masters + ` == 0`, 30 * time.Second, true, search.Down},
	{"two_masters", "a shard has two masters", masters + ` > 1`, time.Minute, true, search.Safety},
	{"kafka_backlog", "a consumer of Kafka falls more and more behind", behind + ` > 30 and ` + behind + ` > max by (topic) (kafka_consumer_oldest_seconds offset 1m)`, 5 * time.Minute, true, search.Goal},
	{"chat_backlog", "work of Chat waits longer and longer", `max(chat_oldest_task_seconds) > 30 and max(chat_oldest_task_seconds) > max(chat_oldest_task_seconds offset 1m)`, 5 * time.Minute, true, search.Goal},

	// These two end no run. They say which program it is, for the repairs.
	{"silent_other", "a program that the services need does not answer", `label_replace(up{job=~"zookeeper|livekit|coturn"} == 0, "service", "$1", "job", "(.+)")`, time.Minute, false, ""},
	{"silent_database", "Redis or PostgreSQL does not answer", `label_replace(redis_up == 0, "service", "redis", "", "") or label_replace(postgres_up == 0, "service", "postgres", "", "")`, 20 * time.Second, false, ""},
	{"busy_machine", "a machine uses more than 85% of its processors", hosts + ` > 0.85`, 30 * time.Second, false, ""},
	{"memory", "a machine has less than 10% of its memory left", `sum by (host, cluster) (host_memory_bytes{kind="MemAvailable"}) / sum by (host, cluster) (host_memory_bytes{kind="MemTotal"}) < 0.1`, 30 * time.Second, false, ""},
	{"network_limit", "AWS holds back packets of a machine", rate("host_network_held_back_total", "host, cluster, limit") + ` > 0`, 20 * time.Second, false, ""},
	{"slow_disk", "writes to a disk take more than 20 ms", `sum by (host, cluster) (rate(host_disk_wait_seconds_total{kind="write"}[30s])) / sum by (host, cluster) (rate(host_disk_operations_total{kind="write"}[30s])) > 0.02`, 30 * time.Second, false, ""},
	{"slow_dependency", "5% of the requests to a database or service take more than 500 ms", quantile("0.95", "dependency_duration_seconds", "service, dependency") + ` > 0.5`, 30 * time.Second, false, ""},
	{"failing_dependency", "requests to a database or service fail", `sum by (service, dependency) (rate(dependency_duration_seconds_count{result=~"error|timeout"}[1m])) > 0.5`, 30 * time.Second, false, ""},
	// One that never tries again belongs to a server that nobody needs any more.
	{"breaker", "a service has stopped asking another one", `max by (service, dependency) (breaker_open > 0 unless (breaker_open offset 2m > 0 and min_over_time(breaker_open[2m]) > 0))`, 0, false, ""},
	{"gateway_full", "the gateway has no connection left", `sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_cx_overflow[30s]) + rate(envoy_cluster_upstream_rq_pending_overflow[30s])) > 0`, 0, false, search.Setting},
	{"full_queue", "a queue of Connection was full", grows("conn_queue_full_total", "queue", "1m"), 0, false, ""},
	{"attach_failed", "devices cannot reach Chat", `sum(rate(conn_attach_failed_total[30s])) > 1`, 20 * time.Second, false, ""},
	{"late_copies", "copies or ticks are more than 5 seconds late", behind + ` > 5`, 20 * time.Second, false, ""},
	{"given_up", "a record of Kafka could not be handled", grows("kafka_consumer_failed_total", "service, topic", "2m"), 0, false, ""},
	{"store_slow", "a shard waits more than 50 ms until its entries are on the disks of a quorum", quantile("0.99", "chat_bk_append_seconds", "shard") + ` > 0.05`, 20 * time.Second, false, ""},
	{"store_opened_again", "a shard had to open its entries in BookKeeper again", grows("chat_bk_failures_total", "shard", "1m"), 0, false, ""},
	{"fanout_slots", "Chat waits for a free place in its own limit of calls that give entries to other users", quantile("0.99", "chat_fanout_wait_seconds", "instance, topic") + ` > 0.05`, 20 * time.Second, false, ""},
	{"bookie_waiting", "entries wait inside a bookie for its journal", `sum by (host) (bookie_journal_JOURNAL_QUEUE_SIZE) > 1000`, 20 * time.Second, false, ""},
	{"bookie_failed", "a bookie has refused entries", `sum by (host) (increase(bookkeeper_server_ADD_ENTRY_REQUEST_count{success="false"}[1m])) > 0`, 0, false, ""},
	{"redis_busy", "Redis uses more than 80% of its processor", `sum by (instance) (rate(redis_cpu_main_seconds_total[30s])) > 0.8`, 30 * time.Second, false, ""},
	{"redis_evicts", "Redis has removed keys because it is full", `sum(increase(redis_evicted_keys_total[1m])) > 0`, 0, false, ""},
	{"postgres_locks", "statements of PostgreSQL wait for locks", `sum(postgres_waiting{kind="Lock"}) > 5`, 20 * time.Second, false, ""},
}

// backlog is 0 when the backend has done all that it has promised.
const backlog = `(sum(chat_tasks_waiting) or vector(0)) + (sum(` + behind + ` > bool 1) or vector(0)) + (sum(outbox_oldest_seconds > bool 1) or vector(0))`

// facts are single numbers that the controller must know.
var facts = []Signal{
	{backlogFact, backlog},
	{oldestFact, `max({__name__=~"chat_oldest_task_seconds|kafka_consumer_oldest_seconds|outbox_oldest_seconds"})`},
	// With few connections, one more or less looks like a lot.
	{spreadFact, `max(sum by (instance) (conn_open)) / avg(sum by (instance) (conn_open)) and avg(sum by (instance) (conn_open)) >= 500`},
	// Every connection that Connection has now. It knows nothing of who it is: the
	// workers count the people.
	{connectedFact, `sum(conn_open)`},
	// The journal of a bookie keeps some old files and deletes the others, so its disk
	// does not go on filling.
	{diskFact, `min((0.8 * ` + stores("host_disk_size_bytes", "") + ` - ` + stores("host_disk_used_bytes", "") + `) / ((` + stores("deriv(host_disk_used_bytes", "[10m])") + `) > 0)` +
		` unless host_disk_used_bytes{cluster="bookie",path="/journal"} / host_disk_size_bytes < 0.4)`},
}

const (
	backlogFact = "backlog"
	oldestFact  = "oldest"
	spreadFact  = "spread"
	diskFact    = "disk_left"

	connectedFact = "connected"
)

// Incident is a time in which a rule was broken.
type Incident struct {
	Rule   string      `json:"rule"`
	Text   string      `json:"text"`
	Labels prom.Labels `json:"labels,omitempty"`
	From   time.Time   `json:"from"`
	To     time.Time   `json:"to,omitzero"` // not there while it goes on
	Peak   float64     `json:"peak"`        // the worst value
	Stop   bool        `json:"stop,omitempty"`
	// Ceiling is that of the rule.
	Ceiling search.Ceiling `json:"ceiling,omitempty"`
}

// String is the incident as a line to read.
func (i Incident) String() string { return strings.TrimSpace(i.Text + " " + i.Labels.String()) }

// trouble is a rule that is broken now. It becomes an incident after some time.
type trouble struct {
	Incident

	open bool
}

// judge remembers for how long each rule has been broken, and by what.
type judge struct{ state map[string]*trouble }

func newJudge() *judge { return &judge{state: map[string]*trouble{}} }

// look takes what an expression gives at a time. It returns the incidents that
// begin or end now.
func (j *judge) look(now time.Time, r Rule, bad []prom.Series) (began, ended []Incident) {
	seen := map[string]bool{}
	for _, s := range bad {
		if math.IsNaN(s.Point.Value) {
			continue
		}
		key := r.Name + s.Labels.String()
		seen[key] = true
		t := j.state[key]
		if t == nil {
			labels := prom.Labels{}
			for k, v := range s.Labels {
				if k != "__name__" && k != "job" && k != "instance" || k == "instance" && s.Labels["host"] == "" {
					labels[k] = v
				}
			}
			t = &trouble{Incident: Incident{Rule: r.Name, Text: r.Text, Labels: labels, From: now, Peak: s.Point.Value, Stop: r.Stop, Ceiling: r.Ceiling}}
			j.state[key] = t
		}
		if math.Abs(s.Point.Value) > math.Abs(t.Peak) {
			t.Peak = s.Point.Value
		}
		if !t.open && now.Sub(t.From) >= r.For {
			t.open = true
			began = append(began, t.Incident)
		}
	}
	for key, t := range j.state {
		if strings.HasPrefix(key, r.Name) && (len(key) == len(r.Name) || key[len(r.Name)] == '{') && !seen[key] {
			if t.open {
				t.To = now
				ended = append(ended, t.Incident)
			}
			delete(j.state, key)
		}
	}
	slices.SortFunc(ended, func(a, b Incident) int { return a.From.Compare(b.From) })
	return began, ended
}

// open lists the incidents that go on.
func (j *judge) open() []Incident { return j.list(func(t *trouble) bool { return t.open }) }

// doubts lists what would end a run if it went on.
func (j *judge) doubts() []Incident {
	return j.list(func(t *trouble) bool { return !t.open && t.Stop })
}

func (j *judge) list(want func(*trouble) bool) (list []Incident) {
	for _, t := range j.state {
		if want(t) {
			list = append(list, t.Incident)
		}
	}
	slices.SortFunc(list, func(a, b Incident) int { return a.From.Compare(b.From) })
	return list
}
