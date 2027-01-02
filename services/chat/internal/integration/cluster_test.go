//go:build integration

// Package integration runs the real program, several servers of it, against real
// BookKeeper, Kafka, Redis and ZooKeeper. Connection, User and Group are
// stand-ins in the test.
package integration

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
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

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"log/slog"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/bkstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/lane"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

const servers = 3

// cleanUp is how long a row may stay that nobody needs any more. It goes when the
// user is at rest, after two waits of 30 s.
const cleanUp = 2 * time.Minute

// endsWithin is the time that a server has to end. Docker gives it 30 s.
const endsWithin = 40 * time.Second

// installation says how Chat is installed for a test.
type installation struct {
	settings []string // besides the usual ones
	copies   int      // of all data in Kafka, each on its own broker; 0: one broker
	index    bool     // the rows are on the disk, as in production, and not in memory
}

// cluster is the whole installation.
type cluster struct {
	installation
	t          *testing.T
	binary     string // the program of the servers
	deployed   string // the same program as it is deployed, without the race detector
	env        []string
	bookKeeper testkit.BookKeeper
	namespace  string            // in BookKeeper
	bridges    []*bkstore.Bridge // connections of the test itself
	kafkas     []testkit.Node
	brokers    string
	kafka      *kgo.Client
	tries      map[string]float64 // of calls; guarded by mu
	redis      *redis.Client
	watcher    *shardroute.Watcher
	servers    []*server
	people     *directory
	devices    *devices

	arrived sync.Map // user and message, for each message that a device has

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn // by the stand-in of Connection and the Chat server
	lanes map[string]*lane.Client     // the same, with TEST_LANES
}

// server is one Chat process.
type server struct {
	t                 *testing.T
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
	c := &cluster{t: t, installation: in, conns: map[string]*grpc.ClientConn{}, lanes: map[string]*lane.Client{}}
	t.Cleanup(c.closeLanes)
	dir := t.TempDir()
	var redisAddr string
	var wg sync.WaitGroup // testkit's Fatal ends only its goroutine; the check below notices
	wg.Go(func() { c.bookKeeper = testkit.BookKeeperNodes(t, servers) })
	wg.Go(func() { redisAddr = testkit.Redis(t) })
	wg.Go(func() {
		c.kafkas = testkit.KafkaNodes(t, max(1, c.copies))
		var addrs []string
		for _, n := range c.kafkas {
			addrs = append(addrs, n.Addr)
		}
		c.brokers = strings.Join(addrs, ",")
	})
	wg.Go(func() {
		c.binary = filepath.Join(dir, "chat")
		build := []string{"build", "-race", "-o", c.binary, "../../cmd/chat"}
		if os.Getenv("CHAT_TEST_NO_RACE") != "" { // the detector makes a server many times slower
			build = slices.Delete(build, 1, 2)
		}
		if out, err := exec.Command("go", build...).CombinedOutput(); err != nil {
			t.Errorf("build: %v\n%s", err, out)
		}
	})
	wg.Go(func() { // with the settings of deploy/image/Dockerfile
		c.deployed = filepath.Join(dir, "chat-deployed")
		cmd := exec.Command("go", "build", "-trimpath", "-ldflags=-s -w", "-o", c.deployed, "../../cmd/chat")
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("build as deployed: %v\n%s", err, out)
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
	for _, node := range c.bookKeeper.Bridges {
		bridge := must[*bkstore.Bridge](t)(bkstore.Dial(node.Addr))
		t.Cleanup(func() { _ = bridge.Close() })
		c.bridges = append(c.bridges, bridge)
	}
	c.waitForBookies()
	c.namespace = "test-" + uuid.NewString()[:8]
	c.people = newDirectory(t, c.redis)
	c.devices = newDevices(t, c)

	c.env = []string{
		"APP_ENV=dev", "SERVICE_NAME=chat", "LOG_LEVEL=info", "PATH=" + os.Getenv("PATH"),
		"BK_BRIDGE=" + c.bookKeeper.Bridges[0].Addr, "BK_NAMESPACE=" + c.namespace, "ZOOKEEPER_SERVERS=" + c.bookKeeper.ZooKeeper.Addr,
		"REDIS_ADDR=" + redisAddr, "KAFKA_BROKERS=" + c.brokers,
		"USER_ADDR=" + c.people.addr, "GROUP_ADDR=" + c.people.addr,
		"ZK_SESSION_TIMEOUT=3s", "CHAT_SWEEP_EVERY=5s", "CHAT_PUSH_WAIT=2s",
		"CHAT_BALANCE_AFTER=2s", // so that shards also move while masters are killed and paused
		// Not the settings of deploy, which are 256 MB: so small, there are checkpoints in these
		// tests, and ledgers go. It also makes a shard move quickly. With 256 MB a move takes
		// longer than the 2 s that testHandover allows: that is a known limit, not solved here.
		"BK_ROTATE_BYTES=8388608", "BK_CHECKPOINT_BYTES=16777216",
	}
	c.env = append(c.env, c.settings...)
	if c.index {
		c.env = append(c.env, "BK_INDEX_DIR="+filepath.Join(dir, "index"))
	}
	c.run("ring", "init", "s0", "s1")
	c.run("ring", "init", "s1", "s0") // it can be repeated, and the order means nothing

	session := must[*shardroute.Session](t)(shardroute.Dial([]string{c.bookKeeper.ZooKeeper.Addr}, 5*time.Second, slog.New(slog.DiscardHandler)))
	c.watcher = shardroute.NewWatcher(session, slog.New(slog.DiscardHandler))
	ctx, stop := context.WithCancel(context.Background())
	watched := make(chan struct{})
	go func() { defer close(watched); _ = c.watcher.Run(ctx) }()
	t.Cleanup(func() { stop(); <-watched; session.Close() })

	if keep := os.Getenv("CHAT_TEST_LOGS"); keep != "" { // to read them after the test
		dir = filepath.Join(keep, t.Name())
		check(t, os.MkdirAll(dir, 0o755))
	}
	for i := range servers {
		s := &server{t: t, name: fmt.Sprintf("chat-%d", i+1), addr: freeAddr(t), admin: freeAddr(t)}
		s.log = must[*os.File](t)(os.Create(filepath.Join(dir, s.name+".log")))
		c.servers = append(c.servers, s)
		c.start(s)
	}
	killAll := func() {
		for _, s := range c.servers {
			s.signal(syscall.SIGKILL)
		}
	}
	t.Cleanup(func() {
		killAll()
		for _, s := range c.servers {
			_ = s.wait() // "killed"
		}
	})
	if end, ok := t.Deadline(); ok { // then the test program ends without any Cleanup
		last := time.AfterFunc(time.Until(end)-5*time.Second, killAll)
		t.Cleanup(func() { last.Stop() })
	}
	c.waitForMasters()
	return c
}

func (c *cluster) createTopics() {
	list := must[*os.File](c.t)(os.Open("../../../../deploy/kafka/topics.txt"))
	defer func() { _ = list.Close() }()
	admin := kadm.NewClient(c.kafka)
	// Docker opens the port before Kafka does.
	testkit.Eventually(c.t, time.Minute, "all Kafka brokers", func() bool {
		brokers, err := admin.ListBrokers(c.t.Context())
		return err == nil && len(brokers) == len(c.kafkas)
	})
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

// waitForBookies waits until all bookies take entries.
func (c *cluster) waitForBookies() {
	c.t.Helper()
	testkit.Eventually(c.t, time.Minute, "all bookies", func() bool {
		writable, _, err := c.bridges[0].Bookies(c.t.Context())
		return err == nil && len(writable) == len(c.bookKeeper.Bookies)
	})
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

// refuses runs the program, which must end with an error, and returns what it said.
func (c *cluster) refuses(env []string, args ...string) string {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.binary, args...)
	cmd.Env = slices.Concat(c.env, env) // the last one counts
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil || err == nil {
		c.t.Errorf("%v %v did not end with an error: %v\n%s", env, args, err, out)
	}
	return string(out)
}

// asDeployed runs f while all servers run the program as it is deployed.
func (c *cluster) asDeployed(f func()) {
	usual := c.binary
	c.replace(c.deployed)
	defer c.replace(usual)
	f()
}

// replace ends all servers, as Docker does, and starts them with another program.
func (c *cluster) replace(binary string) {
	var stops sync.WaitGroup
	for _, s := range c.servers {
		stops.Go(func() {
			s.signal(syscall.SIGTERM)
			if err := s.wait(); err != nil {
				c.t.Errorf("%s: %v", s.name, err)
			}
		})
	}
	stops.Wait()
	c.binary = binary
	for _, s := range c.servers {
		c.start(s)
	}
	c.waitForMasters()
}

func (c *cluster) start(s *server) {
	cmd := exec.Command(c.binary)
	// Each server has a bridge of its own, as in production. The last value counts.
	bridge := c.bridgeOf(s)
	cmd.Env = append(slices.Clone(c.env), "INSTANCE_ID="+s.name, "ADVERTISE_ADDR="+s.addr, "GRPC_ADDR="+s.addr, "ADMIN_ADDR="+s.admin, "BK_BRIDGE="+bridge.Addr)
	if push, _, on := lanesOn(); on {
		cmd.Env = append(cmd.Env, "CHAT_LANES=true", "CHAT_LANES_WAIT="+push.String())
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

// wait returns how the process ended. One that does not end writes into its log what
// all its goroutines do, is killed, and the test fails.
func (s *server) wait() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmd == nil {
		return nil
	}
	ended := make(chan error, 1)
	go func() { ended <- s.cmd.Wait() }()
	var err error
	select {
	case err = <-ended:
	case <-time.After(endsWithin):
		s.t.Errorf("%s (process %d) HANGS: it has not ended in %v; see its goroutines at the end of %s", s.name, s.cmd.Process.Pid, endsWithin, s.log.Name())
		_ = s.cmd.Process.Signal(syscall.SIGQUIT)
		select {
		case err = <-ended:
		case <-time.After(5 * time.Second):
			_ = s.cmd.Process.Kill()
			err = <-ended
		}
	}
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

// on says whether CHAT_RELAY or CHAT_PLAIN_PROVES is on, as they are without a setting.
func (c *cluster) on(name string) bool {
	for _, setting := range slices.Backward(c.env) { // the last one counts
		if value, ok := strings.CutPrefix(setting, name+"="); ok {
			return value == "true"
		}
	}
	return true
}

// bridgeOf returns the bridge that only this server uses.
func (c *cluster) bridgeOf(s *server) testkit.Node {
	return c.bookKeeper.Bridges[slices.Index(c.servers, s)%len(c.bookKeeper.Bridges)]
}

// waitUntilEven waits until each shard is on a server of its own. After that no shard
// moves by itself, as it can in the first seconds of a cluster.
func (c *cluster) waitUntilEven(t *testing.T) {
	t.Helper()
	testkit.Eventually(t, time.Minute, "masters on two servers", func() bool {
		one, ok1 := c.watcher.Table().Master("s0")
		two, ok2 := c.watcher.Table().Master("s1")
		return ok1 && ok2 && one.Addr != two.Addr
	})
	c.waitForMasters()
}

// apart returns two people whose masters are different servers, with a bridge each.
func (c *cluster) apart(t *testing.T) (alice, bob *device) {
	t.Helper()
	c.waitUntilEven(t)
	alice = c.user(t)
	testkit.Eventually(t, time.Minute, "somebody with another master", func() bool {
		bob = c.user(t)
		his, _ := c.masterOf(bob.user)
		hers, _ := c.masterOf(alice.user)
		return his != nil && hers != nil && his != hers
	})
	return alice, bob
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

// lanesOn reads TEST_LANES=PUSH,ACK, for example 5ms,20ms: Chat and the stand-ins for
// Connection use lanes, and pushes and acks wait so long for others.
func lanesOn() (push, ack time.Duration, on bool) {
	first, second, on := strings.Cut(os.Getenv("TEST_LANES"), ",")
	if !on {
		return 0, 0, false
	}
	push, err := time.ParseDuration(first)
	ack, err2 := time.ParseDuration(second)
	if err := errors.Join(err, err2); err != nil {
		panic(err)
	}
	return push, ack, true
}

func (c *cluster) closeLanes() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, l := range c.lanes {
		l.Close()
	}
}

// api is the way from the user's stand-in for Connection to a Chat server. Like
// Connection itself it does not hear what became of an ack in a lane.
func (c *cluster) api(user, addr string) chatv1.ChatServiceClient {
	from := c.devices.of(user)
	conn := c.conn(from, addr)
	_, ack, on := lanesOn()
	if !on {
		return chatv1.NewChatServiceClient(conn)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lanes[from+addr] == nil {
		c.lanes[from+addr] = lane.NewClient(conn, map[string]lane.Manners{chatv1.ChatService_AckLog_FullMethodName: {Wait: ack, OneWay: true}}, nil)
	}
	return chatv1.NewChatServiceClient(c.lanes[from+addr])
}

func (c *cluster) conn(from, addr string) *grpc.ClientConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conns[from+addr] == nil {
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(),
			grpc.WithConnectParams(grpc.ConnectParams{MinConnectTimeout: time.Second,
				Backoff: backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.5, MaxDelay: 500 * time.Millisecond}}))
		if err != nil {
			panic(err)
		}
		c.conns[from+addr] = conn
	}
	return c.conns[from+addr]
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
		resp, err := f(c.api(user, target.addr), ctx)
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

// container runs a docker command on one container of the test.
func container(t *testing.T, action string, n testkit.Node) {
	t.Helper()
	if err := docker(action, n); err != nil {
		t.Fatal(err)
	}
}

// pause stops containers until resume is called, or the test ends.
func pause(t *testing.T, nodes ...testkit.Node) (resume func()) {
	t.Helper()
	resume = sync.OnceFunc(func() {
		for _, n := range nodes {
			if err := docker("unpause", n); err != nil {
				t.Error(err)
			}
		}
	})
	t.Cleanup(resume)
	for _, n := range nodes {
		container(t, "pause", n)
	}
	return resume
}

func docker(action string, n testkit.Node) error {
	if out, err := exec.Command("docker", action, n.Container.GetContainerID()).CombinedOutput(); err != nil {
		return fmt.Errorf("docker %s: %w\n%s", action, err, out)
	}
	return nil
}
