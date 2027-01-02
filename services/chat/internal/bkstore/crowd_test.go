package bkstore

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// crowd writes for some users all the time and remembers what was saved.
type crowd struct {
	t     *testing.T
	r     *Range
	stop  chan struct{}
	all   sync.WaitGroup
	users []*crowdUser
	saved atomic.Int64

	mu     sync.Mutex
	lastOK time.Time
	gap    time.Duration // the longest time without any saved write
}

type crowdUser struct {
	id    userlog.UserID
	saved []string // ids
	tried map[string]int
}

func startCrowd(t *testing.T, r *Range, users int) *crowd {
	c := &crowd{t: t, r: r, stop: make(chan struct{}), lastOK: time.Now()}
	for range users {
		u := &crowdUser{id: userlog.UserID(uuid.New()), tried: map[string]int{}}
		c.users = append(c.users, u)
		c.all.Go(func() { c.write(u) })
	}
	return c
}

func (c *crowd) write(u *crowdUser) {
	highest := int64(0)
	for {
		select {
		case <-c.stop:
			return
		default:
		}
		var static userlog.Static
		if within(3*time.Second, func(ctx ctx) error {
			claimed, err := c.r.Claim(ctx, u.id, 1, actor.ClaimOptions{})
			static = claimed.Static
			return err
		}) != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		highest = max(highest, static.LogSeq)
		for {
			select {
			case <-c.stop:
				return
			case <-time.After(10 * time.Millisecond):
			}
			highest++
			name := uuid.NewString()
			e := message(name, textOf(name), highest, time.Now())
			b := batchOf(static, e)
			u.tried[e.EntryId]++
			if within(3*time.Second, func(ctx ctx) error { return c.r.Write(ctx, u.id, 1, b) }) != nil {
				break
			}
			u.saved = append(u.saved, e.EntryId)
			static = b.Static
			c.saved.Add(1)
			c.mu.Lock()
			c.gap, c.lastOK = max(c.gap, time.Since(c.lastOK)), time.Now()
			c.mu.Unlock()
		}
	}
}

// textOf is what the message with this id says, so that a wrong text is seen.
func textOf(id string) string { return strings.Repeat(id, 8) }

// longest returns the longest gap since the last call.
func (c *crowd) longest() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	gap := c.gap
	c.gap = 0
	return gap
}

// finish compares what a new owner reads with what was saved.
func (c *crowd) finish(next *Range) {
	c.t.Helper()
	close(c.stop)
	c.all.Wait()
	lost, twice, unknown, changed := 0, 0, 0, 0
	for _, u := range c.users {
		if _, err := next.Claim(c.t.Context(), u.id, 2, actor.ClaimOptions{}); err != nil {
			c.t.Fatal(err)
		}
		list, err := next.Messages(c.t.Context(), u.id, 0, maxSeq, 1<<20)
		if err != nil {
			c.t.Fatal(err)
		}
		l, w, n := compare(u, list)
		lost, twice, unknown = lost+l, twice+w, unknown+n
		changed += changes(list)
	}
	c.t.Logf("%d saved; %d lost, %d twice, %d that nobody wrote, %d with a wrong text or place", c.saved.Load(), lost, twice, unknown, changed)
	if lost+twice+unknown+changed > 0 {
		c.t.Error("the ledgers do not have what was confirmed")
	}
}

// changes counts the messages that say something else than what was written, or
// that do not come in the order of their numbers.
func changes(list []*entry) (n int) {
	last := int64(0)
	for _, e := range list {
		if e.GetMessage().GetContent().GetText().GetText() != textOf(e.EntryId) || e.Seq <= last {
			n++
		}
		last = e.Seq
	}
	return n
}

func compare(u *crowdUser, list []*entry) (lost, twice, unknown int) {
	there := map[string]int{}
	for _, e := range list {
		there[e.EntryId]++
		if there[e.EntryId] == 2 {
			twice++
		}
		if u.tried[e.EntryId] == 0 {
			unknown++
		}
	}
	for _, id := range u.saved {
		if there[id] == 0 {
			lost++
		}
	}
	return lost, twice, unknown
}

// TestTheWitnessSeesFaults is the control of all these tests: a comparison that
// finds nothing must also be able to find something.
func TestTheWitnessSeesFaults(t *testing.T) {
	u := &crowdUser{saved: []string{"a", "b"}, tried: map[string]int{"a": 1, "b": 1, "c": 1}}
	e := func(id string) *entry { return message(id, "x", 1, time.Now()) }
	for _, tt := range []struct {
		name                 string
		list                 []*entry
		lost, twice, unknown int
	}{
		{"all is well, and one without an answer is there", []*entry{e("a"), e("b"), e("c")}, 0, 0, 0},
		{"one is lost", []*entry{e("a")}, 1, 0, 0},
		{"one is there twice", []*entry{e("a"), e("b"), e("b")}, 0, 1, 0},
		{"one that nobody wrote", []*entry{e("a"), e("b"), e("z")}, 0, 0, 1},
	} {
		if l, w, n := compare(u, tt.list); l != tt.lost || w != tt.twice || n != tt.unknown {
			t.Errorf("%s: %d lost, %d twice, %d unknown", tt.name, l, w, n)
		}
	}
}

func TestTheWitnessSeesChanges(t *testing.T) {
	e := func(id, text string, seq int64) *entry { return message(id, text, seq, time.Now()) }
	for _, tt := range []struct {
		name string
		list []*entry
		want int
	}{
		{"all is well", []*entry{e("a", textOf("a"), 1), e("b", textOf("b"), 2)}, 0},
		{"the text of another one", []*entry{e("a", textOf("b"), 1)}, 1},
		{"no text", []*entry{e("a", "", 1)}, 1},
		{"wrong order", []*entry{e("b", textOf("b"), 2), e("a", textOf("a"), 1)}, 1},
	} {
		if got := changes(tt.list); got != tt.want {
			t.Errorf("%s: %d, want %d", tt.name, got, tt.want)
		}
	}
}
