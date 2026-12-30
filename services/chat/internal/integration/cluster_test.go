//go:build integration

// Package integration runs the real program, several servers of it, against real
// Cassandra, Kafka, Redis and ZooKeeper. Connection, User and Group are
// stand-ins in the test.
package integration

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"log/slog"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

const (
	servers  = 3
	keyspace = "chat"
)

// installation says how Chat is installed for a test.
type installation struct {
	settings []string // besides the usual ones
	copies   int      // of all data in Cassandra and Kafka, each on its own node; 0: one node
	quick    bool     // build without the race detector, to measure times
}

// plainWrites turns on all tables of plain writes.
var plainWrites = []string{"CHAT_SPLIT_READ=true", "CHAT_SPLIT_RECEIPTS=true", "CHAT_SPLIT_TASKS=true", "CHAT_SPLIT_PROGRESS=true",
	"CHAT_ACTOR_IDLE=10s"} // what devices confirm is saved when an actor stops, at the latest

// withJournal is all that somebody has to set to use the journal.
var withJournal = []string{"CHAT_JOURNAL=true"}

// withGroupLogs is the journal, with a log for each group instead of copies.
var withGroupLogs = []string{withJournal[0], "CHAT_GROUP_LOG=full"}

// journal reports whether only messages are saved with a condition.
func (in installation) journal() bool { return slices.Contains(in.settings, withJournal[0]) }

// groupLogs reports whether the members of a group have no copies of its messages.
func (in installation) groupLogs() bool { return slices.Contains(in.settings, withGroupLogs[1]) }

// cleanUp is how long a row may stay that nobody needs any more. The journal
// deletes it when the user is at rest, after two waits of 30 s.
func (in installation) cleanUp() time.Duration {
	if in.journal() {
		return 2 * time.Minute
	}
	return soon
}

// cluster is the whole installation.
type cluster struct {
	installation
	cassandra     []testkit.Node // with more than one copy
	kafkas        []testkit.Node
	t             *testing.T
	binary        string
	env           []string
	brokers       string
	zooKeeper     string
	cassandraAddr string
	kafka         *kgo.Client
	tries         map[string]float64 // of calls; guarded by mu
	redis         *redis.Client
	db            *gocql.Session
	watcher       *shardroute.Watcher
	servers       []*server
	people        *directory
	devices       *devices

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// server is one Chat process.
type server struct {
	name, addr, admin string
	log               *os.File

	mu  sync.Mutex // guards cmd
	cmd *exec.Cmd
}

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

func must[T any](t testing.TB) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func startCluster(t *testing.T, in installation) *cluster {
	c := &cluster{t: t, installation: in, conns: map[string]*grpc.ClientConn{}}
	dir := t.TempDir()
	var cassandraAddr, redisAddr, zooAddr string
	var wg sync.WaitGroup // testkit's Fatal ends only its goroutine; the check below notices
	wg.Go(func() {
		if c.copies == 0 {
			cassandraAddr = testkit.Cassandra(t)
			return
		}
		c.cassandra = testkit.CassandraNodes(t, c.copies)
		cassandraAddr = c.cassandra[0].Addr // it passes everything on to the others
	})
	wg.Go(func() { redisAddr = testkit.Redis(t) })
	wg.Go(func() {
		if c.copies == 0 {
			c.brokers = testkit.Kafka(t)
			return
		}
		c.kafkas = testkit.KafkaNodes(t, c.copies)
		var addrs []string
		for _, n := range c.kafkas {
			addrs = append(addrs, n.Addr)
		}
		c.brokers = strings.Join(addrs, ",")
	})
	wg.Go(func() { zooAddr = testkit.ZooKeeper(t) })
	wg.Go(func() {
		c.binary = filepath.Join(dir, "chat")
		build := []string{"build", "-race", "-o", c.binary, "../../cmd/chat"}
		if c.quick {
			build = slices.Delete(build, 1, 2)
		}
		if out, err := exec.Command("go", build...).CombinedOutput(); err != nil {
			t.Errorf("build: %v\n%s", err, out)
		}
	})
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}

	c.redis = redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = c.redis.Close() })
	c.kafka = must[*kgo.Client](t)(kgo.NewClient(kgo.SeedBrokers(strings.Split(c.brokers, ",")...)))
	t.Cleanup(c.kafka.Close)
	c.createTopics()
	c.cassandraAddr, c.zooKeeper = cassandraAddr, zooAddr
	c.connectCassandra()
	c.createKeyspace()
	c.people = newDirectory(t, c.redis)
	c.devices = newDevices(t, c)

	c.env = []string{
		"APP_ENV=dev", "SERVICE_NAME=chat", "LOG_LEVEL=info", "PATH=" + os.Getenv("PATH"),
		"CASSANDRA_HOSTS=" + cassandraAddr, "CASSANDRA_KEYSPACE=" + keyspace, "ZOOKEEPER_SERVERS=" + zooAddr,
		"REDIS_ADDR=" + redisAddr, "KAFKA_BROKERS=" + c.brokers,
		"USER_ADDR=" + c.people.addr, "GROUP_ADDR=" + c.people.addr,
		"ZK_SESSION_TIMEOUT=3s", "CHAT_SWEEP_EVERY=5s", "CHAT_PUSH_WAIT=2s",
		"CHAT_BALANCE_AFTER=2s", // so that shards also move while masters are killed and paused
	}
	c.env = append(c.env, c.settings...)
	c.run("migrate")
	c.run("migrate") // it can be repeated
	c.run("ring", "init", "s0", "s1")
	c.run("ring", "init", "s0", "s1")

	session := must[*shardroute.Session](t)(shardroute.Dial([]string{zooAddr}, 5*time.Second, slog.New(slog.DiscardHandler)))
	c.watcher = shardroute.NewWatcher(session, slog.New(slog.DiscardHandler))
	ctx, stop := context.WithCancel(context.Background())
	watched := make(chan struct{})
	go func() { defer close(watched); _ = c.watcher.Run(ctx) }()
	t.Cleanup(func() { stop(); <-watched; session.Close() })

	if keep := os.Getenv("CHAT_TEST_LOGS"); keep != "" { // to read them after the test
		check(t, os.MkdirAll(keep, 0o755))
		dir = keep
		t.Cleanup(func() { // before the container goes
			out, _ := exec.Command("docker", "logs", containerID(t, cassandraAddr)).CombinedOutput()
			check(t, os.WriteFile(filepath.Join(keep, "cassandra.log"), out, 0o600))
		})
	}
	for i := range servers {
		s := &server{name: fmt.Sprintf("chat-%d", i+1), addr: freeAddr(t), admin: freeAddr(t)}
		s.log = must[*os.File](t)(os.Create(filepath.Join(dir, s.name+".log")))
		c.servers = append(c.servers, s)
		c.start(s)
	}
	t.Cleanup(func() {
		for _, s := range c.servers {
			s.signal(syscall.SIGKILL)
			s.wait()
		}
	})
	c.waitForMasters()
	return c
}

func (c *cluster) createTopics() {
	list := must[*os.File](c.t)(os.Open("../../../../deploy/kafka/topics.txt"))
	defer func() { _ = list.Close() }()
	admin := kadm.NewClient(c.kafka)
	for lines := bufio.NewScanner(list); lines.Scan(); {
		fields := strings.Fields(lines.Text())
		if len(fields) != 3 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		partitions := must[int](c.t)(strconv.Atoi(fields[1]))
		_, err := admin.CreateTopic(c.t.Context(), int32(partitions), int16(max(1, c.copies)), nil, fields[0])
		check(c.t, err)
	}
}

// connectCassandra opens the test's own connection. With one fixed address the
// driver can lose it for good while the node is away, so a test that stops
// Cassandra calls this again. The servers connect in another way.
func (c *cluster) connectCassandra() {
	host, port, err := net.SplitHostPort(c.cassandraAddr)
	check(c.t, err)
	config := gocql.NewCluster(host)
	config.Port = must[int](c.t)(strconv.Atoi(port))
	config.DisableInitialHostLookup = true
	config.Timeout, config.ConnectTimeout = 30*time.Second, 30*time.Second
	config.Logger = gocql.NewLogger(gocql.LogLevelNone)
	config.Consistency = gocql.LocalQuorum
	c.db = must[*gocql.Session](c.t)(config.CreateSession())
	c.t.Cleanup(c.db.Close)
}

// awake returns a session that works. After a very high load the driver can have
// lost its only connection for good.
func (c *cluster) awake(ctx context.Context) *gocql.Session {
	if !works(ctx, c.db) {
		c.connectCassandra()
	}
	return c.db
}

func works(ctx context.Context, db *gocql.Session) bool {
	for range 3 {
		if db.Query("SELECT release_version FROM system.local").ExecContext(ctx) == nil {
			return true
		}
		time.Sleep(time.Second)
	}
	return false
}

func (c *cluster) createKeyspace() {
	check(c.t, c.db.Query(fmt.Sprintf(`CREATE KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': %d}`,
		keyspace, max(1, c.copies))).ExecContext(c.t.Context()))
}

// rows counts the rows of a user.
func (c *cluster) rows(user, kind string) (n int) {
	id := gocql.UUID(uuid.MustParse(user))
	err := c.db.Query(`SELECT COUNT(sort_key) FROM `+keyspace+`.user_log WHERE user_id = ? AND kind = ?`, id, kind).ScanContext(c.t.Context(), &n)
	if err != nil {
		c.t.Error(err)
	}
	return n
}

// left is what waits in the tables of a user.
type left struct {
	messages, ticks, tasks int // that a new master would give to a device or to Kafka; with the journal, ticks also are copies
	late                   int // rows that every device has: the next write of the user or their TTL removes them
}

func (l left) waiting() int { return l.messages + l.ticks + l.tasks }

func (c *cluster) left(user string) (l left) {
	id := gocql.UUID(uuid.MustParse(user))
	var err error
	each := func(query string, args []any, scan func(*gocql.Iter) bool) {
		rows := c.db.Query(strings.ReplaceAll(query, "KS", keyspace), args...).IterContext(c.t.Context())
		for scan(rows) {
		}
		err = errors.Join(err, rows.Close())
	}
	var name, key string
	var body []byte
	var number int64

	confirmed := map[string]int64{}
	each(`SELECT device_id, up_to FROM KS.receipt_progress WHERE user_id = ?`, []any{id}, func(rows *gocql.Iter) bool {
		ok := rows.Scan(&name, &number)
		if ok {
			confirmed[name] = number
		}
		return ok
	})
	lowest := int64(math.MaxInt64)
	each(`SELECT sort_key, body FROM KS.user_log WHERE user_id = ? AND kind = 'dev'`, []any{id}, func(rows *gocql.Iter) bool {
		ok := rows.Scan(&key, &body)
		if ok {
			row := &chatv1.DeviceRow{}
			err = errors.Join(err, proto.Unmarshal(body, row))
			if row.State != chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED {
				lowest = min(lowest, max(row.AckedSeq, confirmed[key]))
			}
		}
		return ok
	})
	tick := func(seq int64) {
		if seq <= lowest {
			l.late++
		} else {
			l.ticks++
		}
	}
	each(`SELECT body FROM KS.user_log WHERE user_id = ? AND kind = 'msg'`, []any{id}, func(rows *gocql.Iter) bool {
		ok := rows.Scan(&body)
		if ok {
			row := &chatv1.LogEntry{}
			err = errors.Join(err, proto.Unmarshal(body, row))
			if row.GetReceipts() != nil || c.journal() && row.Seq <= lowest {
				tick(row.Seq)
			} else {
				l.messages++
			}
		}
		return ok
	})
	each(`SELECT seq FROM KS.user_entries WHERE user_id = ?`, []any{id}, func(rows *gocql.Iter) bool {
		ok := rows.Scan(&number)
		if ok {
			tick(number)
		}
		return ok
	})
	finished := map[string]string{}
	each(`SELECT work, up_to FROM KS.finished_tasks WHERE user_id = ?`, []any{id}, func(rows *gocql.Iter) bool {
		ok := rows.Scan(&name, &number)
		if ok {
			finished[name] = userlog.SeqKey(number)
		}
		return ok
	})
	task := func(rows *gocql.Iter) bool {
		ok := rows.Scan(&key, &body)
		if ok {
			row := &chatv1.TaskRow{}
			err = errors.Join(err, proto.Unmarshal(body, row))
			field := row.ProtoReflect().WhichOneof(row.ProtoReflect().Descriptor().Oneofs().ByName("work"))
			if field == nil || key[:16] > finished[string(field.Name())] {
				l.tasks++
			}
		}
		return ok
	}
	each(`SELECT sort_key, body FROM KS.user_log WHERE user_id = ? AND kind = 'task'`, []any{id}, task)
	each(`SELECT task_key, body FROM KS.plain_tasks WHERE user_id = ?`, []any{id}, task)
	if err != nil {
		c.t.Error(err)
	}
	return l
}

// run runs a subcommand of the program.
func (c *cluster) run(args ...string) {
	c.t.Helper()
	cmd := exec.Command(c.binary, args...)
	cmd.Env = c.env
	if out, err := cmd.CombinedOutput(); err != nil {
		c.t.Fatalf("%v: %v\n%s", args, err, out)
	}
}

func (c *cluster) start(s *server) {
	cmd := exec.Command(c.binary)
	cmd.Env = append([]string{"INSTANCE_ID=" + s.name, "ADVERTISE_ADDR=" + s.addr, "GRPC_ADDR=" + s.addr, "ADMIN_ADDR=" + s.admin}, c.env...)
	if c.quick && len(c.cassandra) > 0 && os.Getenv("BENCHMARK") != "slow" {
		// In production the driver uses all nodes. Here it can only reach the one
		// that it is given, so each server gets another one.
		node := c.cassandra[slices.Index(c.servers, s)%len(c.cassandra)]
		cmd.Env = append(cmd.Env, "CASSANDRA_HOSTS="+node.Addr) // the last one counts
	}
	cmd.Stdout, cmd.Stderr = s.log, s.log
	if err := cmd.Start(); err != nil {
		c.t.Error(err)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cmd = cmd
}

func (s *server) signal(sig syscall.Signal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmd != nil {
		_ = s.cmd.Process.Signal(sig) // it may have ended
	}
}

// wait returns how the process ended.
func (s *server) wait() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmd == nil {
		return nil
	}
	err := s.cmd.Wait()
	s.cmd = nil
	return err
}

func (c *cluster) waitForMasters() {
	c.t.Helper()
	testkit.Eventually(c.t, 40*time.Second, "a master for each shard", func() bool {
		for _, shard := range []shardroute.ShardID{"s0", "s1"} {
			master, ok := c.watcher.Table().Master(shard)
			if !ok || c.metric(c.at(master.Addr), "chat_master", `shard="`+string(shard)+`"`) != 1 {
				return false
			}
		}
		return true
	})
}

func (c *cluster) at(addr string) *server {
	for _, s := range c.servers {
		if s.addr == addr {
			return s
		}
	}
	return nil
}

func (c *cluster) masterOf(user string) (*server, int64) {
	master, ok := c.watcher.Table().MasterOf(uuid.MustParse(user))
	if !ok {
		return nil, 0
	}
	return c.at(master.Addr), master.Epoch
}

// metric adds up a metric of one server. It is -1 if the server does not answer.
func (c *cluster) metric(s *server, name, label string) (sum float64) {
	if s == nil {
		return -1
	}
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + s.admin + "/metrics")
	if err != nil {
		return -1
	}
	defer func() { _ = resp.Body.Close() }()
	for lines := bufio.NewScanner(resp.Body); lines.Scan(); {
		line := lines.Text()
		rest, ok := strings.CutPrefix(line, name)
		if ok && (rest[0] == '{' || rest[0] == ' ') && strings.Contains(rest, label) {
			value, _ := strconv.ParseFloat(line[strings.LastIndex(line, " ")+1:], 64)
			sum += value
		}
	}
	return sum
}

func (c *cluster) conn(addr string) *grpc.ClientConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conns[addr] == nil {
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(),
			grpc.WithConnectParams(grpc.ConnectParams{MinConnectTimeout: time.Second,
				Backoff: backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.5, MaxDelay: 500 * time.Millisecond}}))
		if err != nil {
			panic(err)
		}
		c.conns[addr] = conn
	}
	return c.conns[addr]
}

var errGaveUp = errors.New("no answer for two minutes")

// tried counts every try of a call, by its kind and its result.
func (c *cluster) tried(response string, code codes.Code) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tries == nil {
		c.tries = map[string]float64{}
	}
	c.tries["tries."+strings.TrimSuffix(response[strings.LastIndex(response, ".")+1:], "Response")+"."+code.String()]++
}

// call repeats a call until it has a final answer. It mostly goes to the user's
// master, and sometimes to any server.
func call[Resp any](c *cluster, user string, f func(chatv1.ChatServiceClient, context.Context) (Resp, error)) (Resp, error) {
	deadline := time.Now().Add(2 * time.Minute)
	for wait := 50 * time.Millisecond; ; wait = min(2*wait, time.Second) { // as the apps do: a thousand callers must not keep a busy server down
		target := c.servers[rand.N(len(c.servers))]
		if master, _ := c.masterOf(user); master != nil && rand.N(10) > 0 {
			target = master
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := f(chatv1.NewChatServiceClient(c.conn(target.addr)), ctx)
		cancel()
		c.tried(fmt.Sprintf("%T", resp), status.Code(err))
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Canceled:
		default:
			return resp, err
		}
		if time.Now().After(deadline) {
			return resp, fmt.Errorf("%w: %w", errGaveUp, err)
		}
		time.Sleep(wait/2 + rand.N(wait))
	}
}

// logs returns everything that the servers have logged.
func (c *cluster) logs() string {
	var all strings.Builder
	for _, s := range c.servers {
		f := must[*os.File](c.t)(os.Open(s.log.Name()))
		_, err := io.Copy(&all, f)
		check(c.t, errors.Join(err, f.Close()))
	}
	return all.String()
}

// container runs a docker command on the test's container behind an address.
func container(t *testing.T, action, addr string) {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	check(t, err)
	id := strings.TrimSpace(string(must[[]byte](t)(exec.Command("docker", "ps", "--quiet", "--filter", "publish="+port).Output())))
	if id == "" || strings.Contains(id, "\n") {
		t.Fatalf("containers at port %s: %q", port, id)
	}
	if out, err := exec.Command("docker", action, id).CombinedOutput(); err != nil {
		t.Fatalf("docker %s: %v\n%s", action, err, out)
	}
}
