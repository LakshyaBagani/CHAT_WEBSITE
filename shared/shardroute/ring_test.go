package shardroute

import (
	"fmt"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
)

func shardNames(n int) []ShardID {
	names := make([]ShardID, n)
	for i := range names {
		names[i] = ShardID(fmt.Sprintf("s%d", i))
	}
	return names
}

func mustRing(t *testing.T, shards ...ShardID) *Ring {
	t.Helper()
	r, err := NewRing(1, DefaultVNodes, shards)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// These values must never change: the store holds slot numbers, and servers of
// different versions must agree on the owner.
func TestSlotsAndOwnersAreFixed(t *testing.T) {
	ring := mustRing(t, "s0", "s1", "s2")
	tests := []struct {
		user  string
		slot  Slot
		owner ShardID
	}{
		{"00000000-0000-0000-0000-000000000000", 3122, "s2"},
		{"0197e2a0-0000-7000-8000-000000000001", 1216, "s0"},
		{"ffffffff-ffff-ffff-ffff-ffffffffffff", 1092, "s1"},
	}
	for _, tt := range tests {
		slot := SlotOf(uuid.MustParse(tt.user))
		if slot != tt.slot || ring.Owner(slot) != tt.owner {
			t.Errorf("{%q, %d, %q},", tt.user, slot, ring.Owner(slot))
		}
	}
}

func TestRingDoesNotDependOnOrder(t *testing.T) {
	a, b := mustRing(t, "s0", "s1", "s2"), mustRing(t, "s2", "s0", "s1")
	if a.owners != b.owners {
		t.Error("the order of the shards changed the owners")
	}
}

func TestEveryShardGetsAFairShare(t *testing.T) {
	const shards = 4
	count := map[ShardID]int{}
	ring := mustRing(t, shardNames(shards)...)
	for slot := range Slot(Slots) {
		count[ring.Owner(slot)]++
	}
	fair := Slots / shards
	for _, shard := range ring.Shards() {
		if count[shard] < fair*7/10 || count[shard] > fair*13/10 {
			t.Errorf("shard %s has %d slots, want about %d", shard, count[shard], fair)
		}
	}
}

func TestAddingAShardMovesOnlyItsOwnSlots(t *testing.T) {
	before, after := mustRing(t, shardNames(100)...), mustRing(t, shardNames(101)...)
	moved := 0
	for slot := range Slot(Slots) {
		if before.Owner(slot) == after.Owner(slot) {
			continue
		}
		moved++
		if after.Owner(slot) != "s100" {
			t.Fatalf("slot %d moved to the old shard %s", slot, after.Owner(slot))
		}
	}
	if percent := float64(moved) / Slots * 100; percent < 0.3 || percent > 2.5 {
		t.Errorf("%.2f%% of the slots moved, want about 1%%", percent)
	}
}

func TestNewRingRefuses(t *testing.T) {
	tests := map[string]struct {
		vnodes int
		shards []ShardID
	}{
		"no shards":    {128, nil},
		"no vnodes":    {0, []ShardID{"s0"}},
		"listed twice": {128, []ShardID{"s0", "s1", "s0"}},
		"empty name":   {128, []ShardID{""}},
		"path":         {128, []ShardID{"a/b"}},
		"parent":       {128, []ShardID{".."}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := NewRing(1, tt.vnodes, tt.shards); err == nil {
				t.Error("no error")
			}
		})
	}
}

// Chat saves this text and refuses a ring with another one. So it can never change.
func TestStringOfARing(t *testing.T) {
	ring := mustRing(t, "s1", "s0")
	if got, want := ring.String(), `["s0" "s1"] with 128 places each`; got != want {
		t.Errorf("%s, want %s", got, want)
	}
	for _, names := range [][]ShardID{{"s0"}, {"s0", "s1", "s2"}, {`s0" "s1`}, {"s0 s1"}} {
		if other := mustRing(t, names...); other.String() == ring.String() {
			t.Errorf("%q has the same text", names)
		}
	}
	other, err := NewRing(0, DefaultVNodes+1, ring.Shards())
	if err != nil || other.String() == ring.String() {
		t.Errorf("other places have the same text: %v", err)
	}
}

func TestRingSurvivesEncoding(t *testing.T) {
	want := mustRing(t, "s0", "s1")
	data, err := want.encode()
	if err != nil {
		t.Fatal(err)
	}
	if got := string(data); got != `{"vnodes":128,"shards":["s0","s1"]}` {
		t.Errorf("content is %s", got)
	}
	got, err := decodeRing(1, data)
	if err != nil {
		t.Fatal(err)
	}
	if got.owners != want.owners || got.Version != 1 {
		t.Error("the decoded ring is different")
	}
}

func TestTableWithoutAnswers(t *testing.T) {
	user := uuid.New()
	if _, ok := (&Table{}).MasterOf(user); ok {
		t.Error("an empty table named a master")
	}
	ring := mustRing(t, "s0")
	if _, ok := (&Table{ring: ring}).MasterOf(user); ok {
		t.Error("a table without masters named one")
	}
	want := Master{Shard: "s0", Addr: "chat-1:9090", Epoch: 3}
	table := &Table{ring: ring, masters: map[ShardID]Master{"s0": want}}
	if got, ok := table.MasterOf(user); !ok || got != want {
		t.Errorf("MasterOf = %v, %v, want %v", got, ok, want)
	}
}

func TestDecodeMasterRefuses(t *testing.T) {
	for name, data := range map[string]string{
		"not JSON": "x", "no address": `{"epoch":1}`, "no epoch": `{"addr":"a:1"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeMaster("s0", []byte(data)); err == nil {
				t.Error("no error")
			}
		})
	}
}

func TestSpreadIsAFraction(t *testing.T) {
	seen := map[float64]bool{}
	for i := range 100 {
		f := spread(fmt.Sprintf("chat-%d/s0", i))
		if f < 0 || f >= 1 {
			t.Fatalf("spread = %v", f)
		}
		seen[f] = true
	}
	if len(seen) < 95 {
		t.Errorf("only %d different values for 100 names", len(seen))
	}
}

func TestLimitedConnNeverWaitsForEver(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	conn := &limitedConn{Conn: client, limit: 30 * time.Millisecond}
	for name, deadline := range map[string]time.Time{"none": {}, "far away": time.Now().Add(time.Hour)} {
		if err := conn.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Read(make([]byte, 1)); err == nil {
			t.Errorf("deadline %s: read returned without data", name)
		}
	}
}

func TestCandidateNeedsAnAddress(t *testing.T) {
	for name, self := range map[string]Server{"no address": {Instance: "chat-1"}, "no instance": {Addr: "a:1"}} {
		t.Run(name, func(t *testing.T) {
			c := NewCandidate(nil, "s0", self, slog.New(slog.DiscardHandler))
			if err := c.Run(t.Context(), nil); err == nil {
				t.Error("no error")
			}
		})
	}
}
