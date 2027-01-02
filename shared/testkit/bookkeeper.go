package testkit

import (
	"fmt"
	"net"
	"net/netip"
	"sync"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	tcnetwork "github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// bookies is one more than an entry has copies, so that one can be away.
const bookies = 4

// BookKeeper is a cluster that saves as in production: each entry is on three
// bookies, and two of them must have it on their disks before anybody hears so.
type BookKeeper struct {
	ZooKeeper Node // it also takes other clients
	Bookies   []Node
	// Clients speak to a bridge. Each keeps its address when it is started again.
	Bridges []Node
}

// BookKeeperNodes starts such a cluster. Bookies have no address outside.
func BookKeeperNodes(t testing.TB, bridges int) BookKeeper {
	t.Helper()
	inside := newNetwork(t)
	b := BookKeeper{ZooKeeper: zooKeeper(t, tcnetwork.WithNetwork([]string{"zookeeper"}, inside))}
	// The cluster must exist before the first bookie. The container ends after that.
	run(t, bookKeeperImage, nil, tcnetwork.WithNetwork(nil, inside), testcontainers.WithCmd("init"),
		testcontainers.WithWaitStrategyAndDeadline(startWithin, wait.ForLog("BookKeeper: the cluster is there").WithStartupTimeout(startWithin)))
	b.Bookies, b.Bridges = make([]Node, bookies), make([]Node, bridges)
	var starts sync.WaitGroup // a Fatal ends only its goroutine; the check below notices
	for i := range bookies {
		starts.Go(func() { b.Bookies[i] = bookie(t, i+1, inside) })
	}
	for i := range bridges {
		starts.Go(func() { b.Bridges[i] = bridge(t, i+1, inside) })
	}
	starts.Wait()
	if t.Failed() {
		t.FailNow()
	}
	return b
}

func bookie(t testing.TB, number int, inside *testcontainers.DockerNetwork) Node {
	t.Helper()
	name := fmt.Sprintf("bookie-%d", number)
	return Node{Container: run(t, bookKeeperImage, nil, tcnetwork.WithNetwork([]string{name}, inside), testcontainers.WithCmd("bookie"), listens(3181),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.Hostname = name }),
		// A bookie that was away for longer than its session in ZooKeeper ends itself.
		testcontainers.WithHostConfigModifier(func(c *container.HostConfig) { c.RestartPolicy.Name = container.RestartPolicyUnlessStopped }))}
}

func bridge(t testing.TB, number int, inside *testcontainers.DockerNetwork) Node {
	t.Helper()
	const port = "9500/tcp"
	addr := freeAddr(t)
	return Node{Addr: addr.String(), Container: run(t, bookKeeperImage, []string{port}, testcontainers.WithCmd("bridge"), listens(9500),
		tcnetwork.WithNetwork([]string{fmt.Sprintf("bridge-%d", number)}, inside),
		testcontainers.WithHostConfigModifier(func(c *container.HostConfig) {
			c.PortBindings[network.MustParsePort(port)] = []network.PortBinding{{HostIP: addr.Addr(), HostPort: fmt.Sprint(addr.Port())}}
		}))}
}

// listens waits until a port is open inside the container.
func listens(port int) testcontainers.CustomizeRequestOption {
	return testcontainers.WithWaitStrategyAndDeadline(startWithin,
		wait.ForExec([]string{"bash", "-c", fmt.Sprintf("exec 3<>/dev/tcp/127.0.0.1/%d", port)}).WithStartupTimeout(startWithin))
}

func freeAddr(t testing.TB) netip.AddrPort {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return netip.MustParseAddrPort(l.Addr().String())
}
