package monitor

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

const databaseLimit = 5 * time.Second // for all that is asked at once

// redisServer is asked directly, because it shows no metrics for Prometheus.
type redisServer struct {
	name   string
	client *redis.Client
	last   int64 // the newest slow command that is known
	known  bool
}

func newRedis(s site.Store, password string) *redisServer {
	o := &redis.Options{Addr: s.Addr, Username: s.User, Password: password, PoolSize: 2, DialTimeout: databaseLimit, ReadTimeout: databaseLimit, DisableIdentity: true}
	if s.TLS {
		o.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return &redisServer{name: s.Addr, client: redis.NewClient(o)}
}

// redisFields are the lines of INFO that are kept, with their names here.
var redisFields = map[string]string{
	"uptime_in_seconds": "uptime_seconds", "connected_clients": "connected_clients", "blocked_clients": "blocked_clients", "maxclients": "max_clients",
	"used_memory": "memory_used_bytes", "maxmemory": "memory_max_bytes", "mem_fragmentation_ratio": "memory_fragmentation",
	"total_connections_received": "connections_total", "total_commands_processed": "commands_processed_total", "rejected_connections": "rejected_connections_total",
	"total_net_input_bytes": "network_in_bytes_total", "total_net_output_bytes": "network_out_bytes_total",
	"expired_keys": "expired_keys_total", "evicted_keys": "evicted_keys_total", "keyspace_hits": "hits_total", "keyspace_misses": "misses_total",
	"total_error_replies": "errors_total", "client_output_buffer_limit_disconnections": "slow_clients_closed_total",
	"used_cpu_sys_main_thread": "cpu_main_sys_seconds_total", "used_cpu_user_main_thread": "cpu_main_user_seconds_total",
	"used_cpu_sys": "cpu_sys_seconds_total", "used_cpu_user": "cpu_user_seconds_total",
	"connected_slaves": "replicas", "rdb_changes_since_last_save": "changes_since_save", "pubsub_channels": "channels", "pubsubshard_channels": "shard_channels",
}

// parseInfo reads the answer to INFO.
func parseInfo(text string, labels prom.Labels) (list []prom.Sample) {
	add := func(name string, v float64, more ...string) {
		l := prom.Labels{}
		for k, v := range labels {
			l[k] = v
		}
		for i := 0; i+1 < len(more); i += 2 {
			l[more[i]] = more[i+1]
		}
		list = append(list, prom.Sample{Name: "redis_" + name, Labels: l, Value: v})
	}
	main := 0.0
	for lines := bufio.NewScanner(strings.NewReader(text)); lines.Scan(); {
		key, value, ok := strings.Cut(strings.TrimSpace(lines.Text()), ":")
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(value, 64)
		if name, wanted := redisFields[key]; wanted && err == nil {
			add(name, v)
		}
		if strings.HasSuffix(key, "_main_thread") && err == nil {
			main += v
		}
		parts := map[string]float64{} // "calls=1,usec=2,p99=3"
		for pair := range strings.SplitSeq(value, ",") {
			k, text, _ := strings.Cut(pair, "=")
			if n, err := strconv.ParseFloat(text, 64); err == nil {
				parts[k] = n
			}
		}
		if command, ok := strings.CutPrefix(key, "cmdstat_"); ok {
			add("command_calls_total", parts["calls"], "command", command)
			add("command_seconds_total", parts["usec"]/1e6, "command", command)
			add("command_failed_total", parts["failed_calls"], "command", command)
		}
		if command, ok := strings.CutPrefix(key, "latency_percentiles_usec_"); ok {
			add("command_p99_seconds", parts["p99"]/1e6, "command", command)
		}
		if database, ok := strings.CutPrefix(key, "db"); ok && parts["keys"] > 0 {
			add("keys", parts["keys"], "database", database)
		}
	}
	if main > 0 {
		add("cpu_main_seconds_total", main)
	}
	return list
}

func (r *redisServer) samples(ctx context.Context) ([]prom.Sample, error) {
	labels := prom.Labels{"server": r.name}
	text, err := r.client.Info(ctx, "all").Result()
	if err != nil {
		return []prom.Sample{{Name: "redis_up", Labels: labels, Value: 0}}, fmt.Errorf("redis: %w", err)
	}
	return append(parseInfo(text, labels), prom.Sample{Name: "redis_up", Labels: labels, Value: 1}), nil
}

// slow lists the slow commands since the last look. Only their names: the
// arguments hold the data of users.
func (r *redisServer) slow(ctx context.Context) ([]logs.Entry, error) {
	list, err := r.client.SlowLogGet(ctx, 128).Result()
	if err != nil {
		return nil, fmt.Errorf("redis: %w", err)
	}
	var entries []logs.Entry
	last := r.last
	for _, s := range list {
		if s.ID <= r.last && r.known {
			continue
		}
		last = max(last, s.ID)
		if !r.known { // these are from before the run
			continue
		}
		command := "?"
		if len(s.Args) > 0 {
			command = strings.ToUpper(s.Args[0])
		}
		entries = append(entries, logs.Entry{
			Time: s.Time.UTC(), Cluster: "redis", Host: r.name, Service: "redis", Level: logs.Warn,
			Text: fmt.Sprintf("slow command %s with %d arguments took %.1f ms", command, max(len(s.Args)-1, 0), float64(s.Duration.Microseconds())/1000),
		})
	}
	r.last, r.known = last, true
	return entries, nil
}

// postgresServer is asked for its own statistics.
type postgresServer struct {
	name   string
	config *pgx.ConnConfig
	conn   *pgx.Conn
}

func newPostgres(s site.Store, password string) (*postgresServer, error) {
	mode := "disable"
	if s.TLS {
		mode = "require"
	}
	u := url.URL{Scheme: "postgres", User: url.UserPassword(s.User, password), Host: s.Addr, Path: "/" + s.Name, RawQuery: "sslmode=" + mode + "&application_name=load-monitor"}
	c, err := pgx.ParseConfig(u.String())
	if err != nil {
		return nil, fmt.Errorf("postgres at %s: the settings are wrong", s.Addr) // the error of pgx can hold the password
	}
	return &postgresServer{name: s.Addr, config: c}, nil
}

// postgresQueries give a name, up to one label and a value in each row.
var postgresQueries = []struct{ label, sql string }{
	{"state", `SELECT 'connections', coalesce(state, 'none'), count(*)::float8 FROM pg_stat_activity WHERE backend_type = 'client backend' GROUP BY 2`},
	{"kind", `SELECT 'waiting', wait_event_type, count(*)::float8 FROM pg_stat_activity WHERE state = 'active' AND wait_event_type IS NOT NULL GROUP BY 2`},
	{"", `SELECT 'oldest_transaction_seconds', '', coalesce(max(extract(epoch FROM now() - xact_start)), 0)::float8 FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()`},
	{"", `SELECT 'max_connections', '', setting::float8 FROM pg_settings WHERE name = 'max_connections'`},
	{"database", `SELECT v.name, d.datname, v.value FROM pg_stat_database d, LATERAL (VALUES
		('commits_total', d.xact_commit::float8), ('rollbacks_total', d.xact_rollback::float8), ('blocks_read_total', d.blks_read::float8),
		('blocks_hit_total', d.blks_hit::float8), ('rows_written_total', (d.tup_inserted + d.tup_updated + d.tup_deleted)::float8),
		('deadlocks_total', d.deadlocks::float8), ('temp_bytes_total', d.temp_bytes::float8)) v (name, value)
		WHERE d.datname IS NOT NULL AND d.datname NOT LIKE 'template%'`},
}

func (p *postgresServer) samples(ctx context.Context) (list []prom.Sample, err error) {
	defer func() {
		up := 1.0
		if err != nil {
			up = 0
			if p.conn != nil {
				_ = p.conn.Close(context.WithoutCancel(ctx))
				p.conn = nil
			}
			err = fmt.Errorf("postgres: %w", err)
		}
		list = append(list, prom.Sample{Name: "postgres_up", Labels: prom.Labels{"server": p.name}, Value: up})
	}()
	if p.conn == nil {
		if p.conn, err = pgx.ConnectConfig(ctx, p.config); err != nil {
			return nil, err
		}
	}
	for _, q := range postgresQueries {
		rows, err := p.conn.Query(ctx, q.sql)
		if err != nil {
			return list, err
		}
		for rows.Next() {
			var name, label string
			var value float64
			if err := rows.Scan(&name, &label, &value); err != nil {
				rows.Close()
				return list, err
			}
			labels := prom.Labels{"server": p.name}
			if q.label != "" {
				labels[q.label] = label
			}
			list = append(list, prom.Sample{Name: "postgres_" + name, Labels: labels, Value: value})
		}
		if err := rows.Err(); err != nil {
			return list, err
		}
	}
	return list, nil
}
