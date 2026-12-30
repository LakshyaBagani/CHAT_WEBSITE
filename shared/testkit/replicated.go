package testkit

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Node is one server of a cluster.
type Node struct {
	Addr      string // host:port for clients
	Container testcontainers.Container
}

// CassandraNodes starts a cluster that saves as in production: a node confirms a
// write only when it is on its disk. Each node has all data if the keyspace asks
// for as many copies as there are nodes. The data centre is datacenter1. Clients
// outside reach a node only at its own Addr.
func CassandraNodes(t testing.TB, count int) []Node {
	t.Helper()
	inside := newNetwork(t)
	const command = `sed -i -e 's/^commitlog_sync: .*/commitlog_sync: batch/' -e 's/^commitlog_sync_period:/# &/' /etc/cassandra/cassandra.yaml
		grep -qx 'commitlog_sync: batch' /etc/cassandra/cassandra.yaml
		if [ -n "$MORE_SETTINGS" ]; then
			awk -v keys="$(printf '%s\n' "$MORE_SETTINGS" | sed -n 's/^\([a-z_]*:\).*/\1/p' | tr '\n' ' ')" \
				'BEGIN { split(keys, k, " "); for (i in k) drop[k[i]] = 1 } /^[^ #]/ { skip = ($1 in drop) } !skip' /etc/cassandra/cassandra.yaml > /tmp/settings
			printf '\n%s\n' "$MORE_SETTINGS" >> /tmp/settings
			cat /tmp/settings > /etc/cassandra/cassandra.yaml
		fi
		exec docker-entrypoint.sh cassandra -f`
	nodes := make([]Node, count)
	for i := range nodes {
		name := fmt.Sprintf("cassandra-%d", i+1)
		nodes[i].Container = run(t, cassandraImage, []string{"9042/tcp"},
			network.WithNetwork([]string{name}, inside),
			testcontainers.WithEntrypoint("bash", "-ec", command),
			testcontainers.WithEnv(map[string]string{"MAX_HEAP_SIZE": cmp.Or(os.Getenv("TESTKIT_CASSANDRA_HEAP"), "512M"), "HEAP_NEWSIZE": "128M", "CASSANDRA_SEEDS": "cassandra-1",
				"JVM_EXTRA_OPTS": "-Dcassandra.ring_delay_ms=5000 " + os.Getenv("TESTKIT_CASSANDRA_JVM"),
				"MORE_SETTINGS":  os.Getenv("TESTKIT_CASSANDRA_YAML")}), // these settings instead of the same ones of cassandra.yaml
			testcontainers.WithWaitStrategyAndDeadline(startWithin, wait.ForLog("Starting listening for CQL clients").WithStartupTimeout(startWithin)),
			onlyOn("TESTKIT_CASSANDRA_CPUS", i),
		)
		nodes[i].Addr = address(t, nodes[i].Container, "9042/tcp")
	}
	return nodes
}

// KafkaNodes starts brokers that keep three copies of their own topics if there
// are enough of them. Topics are not created automatically.
func KafkaNodes(t testing.TB, count int) []Node {
	t.Helper()
	inside := newNetwork(t)
	var voters []string
	for i := range count {
		voters = append(voters, fmt.Sprintf("%d@kafka-%d:9093", i+1, i+1))
	}
	copies := min(count, 3)
	const script = "/tmp/start.sh"
	nodes := make([]Node, count)
	for i := range nodes {
		name := fmt.Sprintf("kafka-%d", i+1)
		configure := testcontainers.ContainerLifecycleHooks{
			PostStarts: []testcontainers.ContainerHook{func(ctx context.Context, c testcontainers.Container) error {
				addr, err := hostPort(ctx, c, "9092/tcp")
				if err != nil {
					return err
				}
				run := "export KAFKA_ADVERTISED_LISTENERS=HOST://" + addr + ",INTERNAL://" + name + ":9094\nexec /etc/kafka/docker/run\n"
				return c.CopyToContainer(ctx, []byte(run), script, 0o755)
			}},
		}
		nodes[i].Container = run(t, kafkaImage, []string{"9092/tcp"},
			network.WithNetwork([]string{name}, inside),
			testcontainers.WithEntrypoint("sh", "-c", "until [ -s "+script+" ]; do sleep 0.1; done; sleep 0.1; exec sh "+script),
			testcontainers.WithEnv(map[string]string{
				"KAFKA_NODE_ID":                                  fmt.Sprint(i + 1),
				"KAFKA_PROCESS_ROLES":                            "broker,controller",
				"KAFKA_LISTENERS":                                "HOST://:9092,INTERNAL://:9094,CONTROLLER://:9093",
				"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "HOST:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
				"KAFKA_INTER_BROKER_LISTENER_NAME":               "INTERNAL",
				"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
				"KAFKA_CONTROLLER_QUORUM_VOTERS":                 strings.Join(voters, ","),
				"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         fmt.Sprint(copies),
				"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": fmt.Sprint(copies),
				"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            fmt.Sprint(max(1, copies-1)),
				"KAFKA_MIN_INSYNC_REPLICAS":                      fmt.Sprint(max(1, copies-1)),
				"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
				"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
				"KAFKA_HEAP_OPTS":                                "-Xmx384m",
			}),
			testcontainers.WithLifecycleHooks(configure),
			onlyOn("TESTKIT_KAFKA_CPUS", i),
			// The first one is ready only when there is a majority, so nobody waits here.
			testcontainers.WithWaitStrategyAndDeadline(startWithin, wait.ForListeningPort("9092/tcp").SkipInternalCheck().WithStartupTimeout(startWithin)),
		)
		nodes[i].Addr = address(t, nodes[i].Container, "9092/tcp")
	}
	return nodes
}

// onlyOn lets server i use only the processors that a variable names, for
// example "0-1 2-3 4-5" for three servers. So the servers of a benchmark do not
// take time from each other, and no limit makes them wait in the middle of their
// work. Without the variable they use all processors.
func onlyOn(variable string, i int) testcontainers.ContainerCustomizer {
	list := strings.Fields(os.Getenv(variable))
	return testcontainers.WithHostConfigModifier(func(c *container.HostConfig) {
		if i < len(list) {
			c.CpusetCpus = list[i]
		}
	})
}

func newNetwork(t testing.TB) *testcontainers.DockerNetwork {
	t.Helper()
	n, err := network.New(t.Context())
	testcontainers.CleanupNetwork(t, n)
	if err != nil {
		t.Fatalf("make a network: %v", err)
	}
	return n
}
