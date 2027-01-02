package testkit

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// The images are the ones in deploy/compose.yaml; a test compares them.
const (
	postgresImage   = "postgres:18.7"
	redisImage      = "redis:8.12.2"
	kafkaImage      = "apache/kafka:4.4.0"
	bookKeeperImage = "chatapp/bookkeeper" // our own: make bookkeeper-image
	zookeeperImage  = "zookeeper:3.9.7"
	storageImage    = "pgsty/minio:RELEASE.2026-08-04T00-00-00Z@sha256:b6bfe7239bfc83fb90d31612d9704d86039dd714f7904b3f1ad68f211e602372"
)

// startWithin is for each container. The wait strategies need it too: without their
// own limit they give up after a minute.
const startWithin = 3 * time.Minute

// Postgres starts PostgreSQL and returns the address of an empty database.
func Postgres(t testing.TB) (dsn string) {
	t.Helper()
	addr := start(t, postgresImage, "5432/tcp",
		testcontainers.WithEnv(map[string]string{"POSTGRES_PASSWORD": "test", "POSTGRES_DB": "test"}),
		// The image starts the server twice; the first one accepts no TCP.
		testcontainers.WithWaitStrategyAndDeadline(startWithin,
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(startWithin),
			wait.ForListeningPort("5432/tcp").WithStartupTimeout(startWithin)),
	)
	return "postgres://postgres:test@" + addr + "/test?sslmode=disable"
}

// ZooKeeper starts one server and returns host:port. It allows session timeouts
// from 1 second, so that tests of a lost session are quick.
func ZooKeeper(t testing.TB) (addr string) {
	t.Helper()
	return zooKeeper(t).Addr
}

func zooKeeper(t testing.TB, more ...testcontainers.ContainerCustomizer) Node {
	t.Helper()
	c := run(t, zookeeperImage, []string{"2181/tcp"}, append(more,
		testcontainers.WithEnv(map[string]string{"ZOO_TICK_TIME": "500", "JVMFLAGS": "-Xmx128m"}),
		// Its last line at the start. Between "binding to port" and this one it
		// still refuses clients.
		testcontainers.WithWaitStrategyAndDeadline(startWithin, wait.ForLog("ZooKeeper audit is").WithStartupTimeout(startWithin)),
	)...)
	return Node{Addr: address(t, c, "2181/tcp"), Container: c}
}

// Storage is S3-compatible file storage without buckets.
type Storage struct {
	Endpoint  string // host:port, without TLS
	AccessKey string
	SecretKey string
}

// ObjectStorage starts file storage.
func ObjectStorage(t testing.TB) Storage {
	t.Helper()
	s := Storage{AccessKey: "test", SecretKey: "test-secret"}
	s.Endpoint = start(t, storageImage, "9000/tcp",
		testcontainers.WithEnv(map[string]string{"MINIO_ROOT_USER": s.AccessKey, "MINIO_ROOT_PASSWORD": s.SecretKey}),
		testcontainers.WithCmd("server", "/data"),
		// /minio/health/ready answers a moment before the storage does.
		testcontainers.WithWaitStrategyAndDeadline(startWithin, wait.ForHTTP("/minio/health/cluster").WithPort("9000/tcp").WithStartupTimeout(startWithin)),
	)
	return s
}

// Kafka starts one broker and returns host:port. As in deploy/, topics are not
// created automatically.
func Kafka(t testing.TB) (broker string) {
	t.Helper()
	// The broker tells clients its address, but the host port is known only
	// once the container runs. So the container waits for this script.
	const script = "/tmp/start.sh"
	configure := testcontainers.ContainerLifecycleHooks{
		PostStarts: []testcontainers.ContainerHook{func(ctx context.Context, c testcontainers.Container) error {
			addr, err := hostPort(ctx, c, "9092/tcp")
			if err != nil {
				return err
			}
			run := "export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://" + addr + "\nexec /etc/kafka/docker/run\n"
			return c.CopyToContainer(ctx, []byte(run), script, 0o755)
		}},
	}
	return start(t, kafkaImage, "9092/tcp",
		testcontainers.WithEntrypoint("sh", "-c", "until [ -s "+script+" ]; do sleep 0.1; done; sleep 0.1; exec sh "+script),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_LISTENERS":                                "PLAINTEXT://:9092,CONTROLLER://:9093",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
			"KAFKA_HEAP_OPTS":                                "-Xmx384m",
		}),
		testcontainers.WithLifecycleHooks(configure),
		testcontainers.WithWaitStrategyAndDeadline(startWithin, wait.ForLog("Kafka Server started").WithStartupTimeout(startWithin)),
	)
}

// start runs an image until the test ends and returns the host address of port.
func start(t testing.TB, image, port string, opts ...testcontainers.ContainerCustomizer) string {
	t.Helper()
	return address(t, run(t, image, []string{port}, opts...), port)
}

// run runs an image until the test ends.
func run(t testing.TB, image string, ports []string, opts ...testcontainers.ContainerCustomizer) testcontainers.Container {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), startWithin+time.Minute) // plus the download
	defer cancel()
	dir := dataFolder(t, image)
	// Only on 127.0.0.1: on all addresses, the random port is often one that a
	// connection of a browser already uses, and then Docker gives up.
	local := func(c *container.HostConfig) {
		c.PortBindings = network.PortMap{}
		for _, port := range ports {
			c.PortBindings[network.MustParsePort(port)] = []network.PortBinding{{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "0"}}
		}
		c.CpusetCpus = os.Getenv("TESTKIT_CPUS") // empty: all
		if dir != "" {
			c.LogConfig = container.LogConfig{Type: "json-file", Config: map[string]string{"max-size": "20m", "max-file": "2"}}
			for i, inside := range dataOf[image] {
				c.Binds = append(c.Binds, filepath.Join(dir, strconv.Itoa(i))+":"+inside)
			}
		}
	}
	opts = append([]testcontainers.ContainerCustomizer{testcontainers.WithExposedPorts(ports...), testcontainers.WithHostConfigModifier(local),
		testcontainers.WithLabels(labels())}, opts...)
	c, err := testcontainers.Run(ctx, image, opts...)
	testcontainers.CleanupContainer(t, c) // before the check: a failed start can leave a container
	if err != nil {
		t.Fatalf("start %s: %v", image, err)
	}
	return c
}

// dataOf are the folders in which the images save.
var dataOf = map[string][]string{
	bookKeeperImage: {"/journal", "/ledgers"},
	kafkaImage:      {"/tmp/kraft-combined-logs"},
	zookeeperImage:  {"/data", "/datalog"},
}

// dataFolder makes a folder for the data of one container below TESTKIT_DATA_DIR,
// for a machine where Docker's own disk is small or slow. Empty without the variable.
func dataFolder(t testing.TB, image string) string {
	t.Helper()
	root := os.Getenv("TESTKIT_DATA_DIR")
	if root == "" || len(dataOf[image]) == 0 {
		return ""
	}
	name, _, _ := strings.Cut(filepath.Base(image), ":")
	dir, err := os.MkdirTemp(root, name+"-")
	if err != nil {
		t.Fatal(err)
	}
	for i := range dataOf[image] {
		if err := os.Mkdir(filepath.Join(dir, strconv.Itoa(i)), 0o777); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { // after the container is gone; its files belong to other users
		out, err := exec.Command("docker", "run", "--rm", "--network", "none", "-v", dir+":/old", "--entrypoint", "sh", redisImage, "-c", "rm -rf /old/*").CombinedOutput()
		if err = errors.Join(err, os.RemoveAll(dir)); err != nil {
			t.Logf("%s stays: %v %s", dir, err, out)
		}
	})
	return dir
}

// labels are NAME=VALUE in TESTKIT_LABEL, so that whoever started a test finds what it left.
func labels() map[string]string {
	name, value, ok := strings.Cut(os.Getenv("TESTKIT_LABEL"), "=")
	if !ok {
		return nil
	}
	return map[string]string{name: value}
}

// address returns the host address of a port of a container.
func address(t testing.TB, c testcontainers.Container, port string) string {
	t.Helper()
	addr, err := hostPort(t.Context(), c, port)
	if err != nil {
		state, stateErr := c.State(t.Context())
		t.Fatalf("%v; the container is %+v, %v", err, state, stateErr)
	}
	return addr
}

func hostPort(ctx context.Context, c testcontainers.Container, port string) (string, error) {
	host, err := c.Host(ctx)
	if err != nil {
		return "", fmt.Errorf("container host: %w", err)
	}
	mapped, err := c.MappedPort(ctx, port)
	if err != nil {
		return "", fmt.Errorf("container port %s: %w", port, err)
	}
	return net.JoinHostPort(host, mapped.Port()), nil
}
