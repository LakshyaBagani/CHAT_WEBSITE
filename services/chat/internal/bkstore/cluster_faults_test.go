//go:build integration

package bkstore

import (
	"context"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// docker does something with containers that this test has started.
func docker(t *testing.T, action string, nodes ...testkit.Node) {
	t.Helper()
	args := []string{action}
	for _, n := range nodes {
		args = append(args, n.Container.GetContainerID())
	}
	if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("docker %s: %v: %s", action, err, out)
	}
}

// testFaults kills servers of the cluster while people write, as a crash of the program
// would. Loss of power is NOT tested here. Docker does not start a killed container again,
// so the test does it.
func testFaults(t *testing.T, in installation) {
	r := in.open(t, Options{RotateBytes: 3 << 20, CheckpointBytes: 9 << 20, Tick: 200 * time.Millisecond})
	c := startCrowd(t, r, 30)
	time.Sleep(3 * time.Second)
	for _, fault := range []struct {
		name      string
		nodes     []testkit.Node
		away      time.Duration
		mustWrite bool // also while they are away
		mustStop  bool // nobody may get an answer while they are away
	}{
		{"one bookie", in.Bookies[:1], 12 * time.Second, true, false},
		{"two bookies", in.Bookies[1:3], 12 * time.Second, false, false},
		{"three bookies", in.Bookies[:3], 12 * time.Second, false, true},
		{"all bookies", in.Bookies, 5 * time.Second, false, true},
		{"zookeeper", []testkit.Node{in.ZooKeeper}, 12 * time.Second, false, false},
		{"bridge", in.Bridges, time.Second, false, true},
	} {
		c.longest()
		docker(t, "kill", fault.nodes...)
		time.Sleep(500 * time.Millisecond) // answers that were on their way
		before := c.saved.Load()
		time.Sleep(fault.away)
		during := c.saved.Load() - before
		docker(t, "start", fault.nodes...)
		// Then it must go on.
		started := time.Now()
		for at := c.saved.Load(); c.saved.Load() < at+100; time.Sleep(20 * time.Millisecond) {
			if time.Since(started) > 2*time.Minute {
				t.Fatalf("%s: nobody can write 2 minutes later", fault.name)
			}
		}
		t.Logf("%s away for %v: %d saved meanwhile, at most %v without any", fault.name, fault.away, during, c.longest())
		if fault.mustWrite && during == 0 {
			t.Errorf("%s: nobody could write", fault.name)
		}
		if fault.mustStop && during > 0 {
			t.Errorf("%s: %d writes were confirmed", fault.name, during)
		}
		time.Sleep(5 * time.Second)
		in.allBookies(t)
	}
	c.finish(in.open(t, Options{}))
}

// testColdRestart kills all servers of the cluster while people write, and starts them
// again with their disks. A new owner must find everything.
func testColdRestart(t *testing.T, in installation) {
	r := in.open(t, Options{})
	c := startCrowd(t, r, 100)
	time.Sleep(20 * time.Second)
	all := slices.Concat([]testkit.Node{in.ZooKeeper}, in.Bookies, in.Bridges)
	docker(t, "kill", all...)
	at := c.saved.Load()
	r.Close() // the server of Chat is gone too, with all that it had in memory
	docker(t, "start", all...)
	started := time.Now()
	next := in.open(t, Options{})
	for {
		err := within(10*time.Second, func(ctx context.Context) error {
			_, err := next.Claim(ctx, userlog.UserID(uuid.New()), 2, actor.ClaimOptions{})
			return err
		})
		if err == nil {
			break
		}
		if time.Since(started) > 5*time.Minute {
			t.Fatalf("the range does not open 5 minutes after the start: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("%d messages were saved before; it serves again after %v", at, time.Since(started))
	c.finish(next)
	in.allBookies(t)
}

// allBookies waits until all bookies are back. One that starts before ZooKeeper has
// forgotten its old session ends itself after zkTimeout, and its container starts it again.
func (c installation) allBookies(t *testing.T) {
	t.Helper()
	testkit.Eventually(t, 90*time.Second, "all bookies", func() bool {
		writable, _, err := c.bridge.Bookies(t.Context())
		return err == nil && len(writable) == len(c.Bookies)
	})
}

// testReclamation follows messages until their ledgers are gone. What the one who never
// comes still needs must stay until its time is over. When the bytes leave the disks is
// up to the bookies (gcWaitTime, compaction), and is not tested here.
func testReclamation(t *testing.T, in installation) {
	now := &clock{now: time.Now()}
	r := in.open(t, Options{Now: now.Now, Retention: 20 * day, RotateBytes: 2 << 20, CheckpointBytes: 1 << 40, Tick: 100 * time.Millisecond, CacheBytes: 1 << 20})
	const users, each = 20, 200
	text := strings.Repeat("y", 4<<10)
	ids, last := make([]userlog.UserID, users), make([]int64, users)
	var all sync.WaitGroup
	for i := range ids {
		all.Go(func() {
			ids[i] = userlog.UserID(uuid.New())
			for n := range each {
				last[i] = owner{t, r, 1}.save(ids[i], fmt.Sprint(i, "-", n), text, now.Now())
			}
		})
	}
	all.Wait()
	const written = users * each * 4 << 10
	if got := in.bytes(t); got < written*3/4 { // without the one that is open
		t.Fatalf("the ledgers have %d bytes, but %d were written", got, int64(written))
	}
	// One person never comes. All others confirm.
	for i := 1; i < users; i++ {
		if err := r.WritePlain(t.Context(), ids[i], userlog.PlainWrite{DeleteMessagesTo: last[i]}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := in.bytes(t); got > written/4 {
		t.Errorf("the ledgers still have %d of %d bytes, and one of %d people needs his", got, int64(written), users)
	}
	if got := (owner{t, r, 1}).texts(ids[0]); len(got) != each {
		t.Errorf("the person who is away has %d of %d messages", len(got), each)
	}
	now.add(20 * day) // then that one has nothing either
	if got := (owner{t, r, 1}).texts(ids[0]); len(got) != 0 {
		t.Errorf("after 20 days there are still %d messages", len(got))
	}
	if err := r.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := in.bytes(t); got > written/10 { // ids stay for longer
		t.Errorf("nobody needs a message, but the ledgers have %d bytes", got)
	}
}

// bytes is the length of all ledgers of this test.
func (c installation) bytes(t *testing.T) (n int64) {
	t.Helper()
	all, err := c.bridge.List(t.Context(), map[string]string{"namespace": c.namespace})
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range all {
		n += l.Bytes
	}
	return n
}
