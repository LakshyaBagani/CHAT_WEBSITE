//go:build integration

package bkstore

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// installation is a real cluster with one bridge, and a namespace for one test.
type installation struct {
	testkit.BookKeeper
	bridge    *Bridge
	namespace string
}

// TestCluster runs everything that needs real bookies against one cluster, one test after
// the other: the last ones kill its servers.
func TestCluster(t *testing.T) {
	nodes := testkit.BookKeeperNodes(t, 1)
	b, err := Dial(nodes.Bridges[0].Addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	testkit.Eventually(t, time.Minute, "all bookies to be known", func() bool {
		writable, _, err := b.Bookies(t.Context())
		return err == nil && len(writable) == len(nodes.Bookies)
	})
	for _, tt := range []struct {
		name string
		test func(*testing.T, installation)
	}{
		{"places of an entry", testPlacement},
		{"contract of the store", testContract},
		{"owners take over from each other", testTakeOver},
		{"reads stay within memory", testReadsStayWithinMemory},
		{"everybody comes back", testEverybodyComesBack},
		{"ledgers are deleted", testReclamation},
		{"killed servers", testFaults},
		{"cold restart", testColdRestart},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.test(t, installation{BookKeeper: nodes, bridge: b, namespace: "t-" + uuid.NewString()[:8]})
		})
	}
}

func (c installation) open(t *testing.T, o Options) *Range {
	t.Helper()
	o.Namespace, o.Name = c.namespace, "s0"
	r := New(c.bridge, indexed(t, o))
	t.Cleanup(r.Close)
	return r
}

func testPlacement(t *testing.T, c installation) {
	b := c.bridge
	writable, readOnly, err := b.Bookies(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(writable) != 4 || len(readOnly) != 0 {
		t.Fatalf("writable %v, read-only %v; want 4 and 0", writable, readOnly)
	}
	r := c.open(t, Options{})
	if _, err := r.Claim(t.Context(), userlog.UserID(uuid.New()), 1, actor.ClaimOptions{}); err != nil {
		t.Fatal(err)
	}
	all, err := b.Details(t.Context(), map[string]string{"namespace": c.namespace})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) == 0 {
		t.Fatal("no ledger")
	}
	for _, l := range all {
		slices.Sort(l.Bookies)
		if len(slices.Compact(l.Bookies)) != 3 || l.WriteQuorum != 3 || l.AckQuorum != 2 {
			t.Errorf("ledger %d is on %v, write quorum %d, ack quorum %d; want 3 bookies, 3 and 2", l.Id, l.Bookies, l.WriteQuorum, l.AckQuorum)
		}
		t.Logf("ledger %d: %v, write quorum %d, ack quorum %d", l.Id, l.Bookies, l.WriteQuorum, l.AckQuorum)
	}
}

func testContract(t *testing.T, c installation) { storetest.Run(t, c.open(t, Options{})) }

// testTakeOver lets new owners take a range from one that is writing.
func testTakeOver(t *testing.T, in installation) {
	const users, owners = 20, 8
	type witness struct {
		id    userlog.UserID
		mu    sync.Mutex
		saved map[string]int64
		tried map[string]bool
	}
	all := make([]*witness, users)
	for i := range all {
		all[i] = &witness{id: userlog.UserID(uuid.New()), saved: map[string]int64{}, tried: map[string]bool{}}
	}
	var writers sync.WaitGroup
	var took []time.Duration
	for epoch := int64(1); epoch <= owners; epoch++ {
		r := in.open(t, Options{RotateBytes: 100_000, CheckpointBytes: 300_000, Tick: 50 * time.Millisecond})
		started := time.Now()
		for i, w := range all {
			c, err := r.Claim(t.Context(), w.id, epoch, actor.ClaimOptions{})
			if err != nil {
				t.Fatalf("owner %d: %v", epoch, err)
			}
			if i == 0 {
				took = append(took, time.Since(started))
			}
			list, err := r.Messages(t.Context(), w.id, 0, maxSeq, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			w.mu.Lock()
			there := map[string]bool{}
			for _, e := range list {
				if there[e.EntryId] || !w.tried[e.EntryId] {
					t.Errorf("%s is there twice, or was never written", e.EntryId)
				}
				there[e.EntryId] = true
			}
			for id, seq := range w.saved {
				if !there[id] {
					t.Errorf("owner %d: %s with seq %d was saved and is lost", epoch, id, seq)
				}
			}
			w.mu.Unlock()
			writers.Go(func() {
				static := c.Static
				for {
					e := message(uuid.NewString(), strings.Repeat("x", 500), static.LogSeq+1, time.Now())
					next := batchOf(static, e)
					w.mu.Lock()
					w.tried[e.EntryId] = true
					w.mu.Unlock()
					if err := r.Write(t.Context(), w.id, epoch, next); err != nil {
						return
					}
					w.mu.Lock()
					w.saved[e.EntryId] = e.Seq
					w.mu.Unlock()
					static = next.Static
				}
			})
		}
		time.Sleep(500 * time.Millisecond)
		if epoch == owners {
			r.Close()
		}
	}
	writers.Wait()
	n := 0
	for _, w := range all {
		n += len(w.saved)
	}
	t.Logf("%d owners, %d messages saved, none lost; taking over took %v", owners, n, took)
}

// testReadsStayWithinMemory asks for much more at once than the bridge has
// memory: 48 callers with 32 entries of 512 KB each are 786 MB.
func testReadsStayWithinMemory(t *testing.T, c installation) {
	b := c.bridge
	l, err := b.Create(t.Context(), map[string]string{"namespace": c.namespace})
	if err != nil {
		t.Fatal(err)
	}
	a, err := b.Append(t.Context(), l)
	if err != nil {
		t.Fatal(err)
	}
	const entries, size = 200, 512 << 10
	for i := range int64(entries) {
		if err := a.Send([][]byte{bytes.Repeat([]byte{byte(i)}, size)}); err != nil {
			t.Fatal(err)
		}
		for last := int64(-1); last < i; {
			if last, err = a.Recv(); err != nil {
				t.Fatal(err)
			}
		}
	}
	started := time.Now()
	var all sync.WaitGroup
	for caller := range uint64(48) {
		all.Go(func() {
			rnd := rand.New(rand.NewPCG(caller, 1))
			for range 2 {
				ids := make([]int64, fetchMost)
				for i := range ids {
					ids[i] = rnd.Int64N(entries)
				}
				var got [][]byte
				err := errWrong
				for try := 0; err != nil && try < 10; try++ { // who waits for longer than a call may take comes again
					err = within(time.Minute, func(ctx ctx) (err error) { got, err = b.Fetch(ctx, l, ids); return err })
				}
				if err != nil {
					t.Errorf("caller %d: %v", caller, err)
					return
				}
				for i, id := range ids {
					if len(got[i]) != size || got[i][0] != byte(id) || got[i][size-1] != byte(id) {
						t.Errorf("caller %d: entry %d is wrong", caller, id)
					}
				}
			}
		})
	}
	all.Wait()
	t.Logf("3,072 entries of 512 KB in %s", time.Since(started))
}

// testEverybodyComesBack lets a new owner open a range in which nobody has
// read anything, and then all people come at once for all their messages. Each of these
// lies in an entry with those of about 40 others, so much more is read than is wanted.
func testEverybodyComesBack(t *testing.T, c installation) {
	const people, each = 200, 300
	r := c.open(t, Options{})
	ids := make([]userlog.UserID, people)
	text := func(i, n int) string { return strings.Repeat(fmt.Sprintf("%d of %d. ", n, i), 150) }
	var all sync.WaitGroup
	for i := range ids {
		ids[i] = userlog.UserID(uuid.New())
		all.Go(func() {
			for n := range each {
				owner{t, r, 1}.save(ids[i], fmt.Sprint(i, "-", n), text(i, n), time.Now())
			}
		})
	}
	all.Wait()
	if err := r.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.Close()
	next := c.open(t, Options{})
	started := time.Now()
	for i, id := range ids {
		all.Go(func() {
			var err error
			for try := 0; try < 20; try++ { // as Chat does
				err = within(20*time.Second, func(ctx ctx) error {
					if _, err := next.Claim(ctx, id, 2, actor.ClaimOptions{}); err != nil {
						return err
					}
					if _, err := next.Load(ctx, id); err != nil {
						return err
					}
					list, err := next.Messages(ctx, id, 0, maxSeq, each+1)
					if err != nil {
						return err
					}
					if len(list) != each {
						return errors.Join(errWrong, fmt.Errorf("%d messages, not %d", len(list), each))
					}
					for n, e := range list {
						if e.GetMessage().GetContent().GetText().GetText() != text(i, n) {
							return errors.Join(errWrong, fmt.Errorf("message %d is another one", n))
						}
					}
					return nil
				})
				if err == nil || errors.Is(err, errWrong) {
					break
				}
				t.Logf("person %d, try %d: %v", i, try, err)
			}
			if err != nil {
				t.Errorf("person %d: %v", i, err)
			}
		})
	}
	all.Wait()
	t.Logf("%d people have all %d messages after %s", people, people*each, time.Since(started))
}

var errWrong = errors.New("wrong answer")
