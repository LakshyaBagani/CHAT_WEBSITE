// Package shardroute decides which Chat server is responsible for a user.
// Connection and Chat share it, because they must always agree.
//
// A user belongs to one of 4,096 slots, a slot to a shard, and a shard has one
// master at a time. The list of shards and the masters are in ZooKeeper.
package shardroute

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/google/uuid"
)

// Slots is the number of slots. It can never change: Chat saves slot numbers.
const Slots = 4096

// DefaultVNodes is the number of places each shard has on the ring.
const DefaultVNodes = 128

// Slot is one of the 4,096 groups of users.
type Slot uint16

// SlotOf returns the slot of a user.
func SlotOf(user uuid.UUID) Slot { return Slot(xxhash.Sum64(user[:]) % Slots) }

// ShardID names a shard, for example "s0".
type ShardID string

// Ring assigns every slot to a shard, by consistent hashing. Adding a shard
// moves only the slots that the new shard takes. A Ring never changes.
type Ring struct {
	Version int32 // the ZooKeeper version of /chat/ring
	VNodes  int
	shards  []ShardID
	owners  [Slots]ShardID
}

// NewRing computes the ring. The order of shards does not matter.
func NewRing(version int32, vnodes int, shards []ShardID) (*Ring, error) {
	if vnodes < 1 {
		return nil, fmt.Errorf("shardroute: ring needs at least 1 virtual node, got %d", vnodes)
	}
	if len(shards) == 0 {
		return nil, errors.New("shardroute: ring without shards")
	}
	r := &Ring{Version: version, VNodes: vnodes, shards: slices.Sorted(slices.Values(shards))}
	if len(slices.Compact(slices.Clone(r.shards))) != len(shards) {
		return nil, fmt.Errorf("shardroute: a shard is listed twice in %v", shards)
	}

	type point struct {
		hash  uint64
		shard ShardID
	}
	points := make([]point, 0, vnodes*len(shards))
	for _, shard := range r.shards {
		// The name becomes part of a ZooKeeper path.
		if shard == "" || shard == "." || shard == ".." || strings.ContainsAny(string(shard), "/#\x00") {
			return nil, fmt.Errorf("shardroute: %q is not a shard name", shard)
		}
		for i := range vnodes {
			points = append(points, point{xxhash.Sum64String(string(shard) + "#" + strconv.Itoa(i)), shard})
		}
	}
	// Equal hashes are ordered by name, so that every server gets the same ring.
	slices.SortFunc(points, func(a, b point) int {
		return cmp.Or(cmp.Compare(a.hash, b.hash), cmp.Compare(a.shard, b.shard))
	})
	for slot := range r.owners {
		hash := xxhash.Sum64String("slot#" + strconv.Itoa(slot))
		i, _ := slices.BinarySearchFunc(points, hash, func(p point, h uint64) int { return cmp.Compare(p.hash, h) })
		r.owners[slot] = points[i%len(points)].shard // after the last point comes the first
	}
	return r, nil
}

// Owner returns the shard of a slot.
func (r *Ring) Owner(s Slot) ShardID { return r.owners[s%Slots] }

// Shards returns the shards in alphabetical order.
func (r *Ring) Shards() []ShardID { return slices.Clone(r.shards) }

// String has all that decides which shard a user belongs to. It is the same for two
// rings if and only if they divide the users in the same way. Chat saves it.
func (r *Ring) String() string {
	names := make([]string, len(r.shards))
	for i, s := range r.shards {
		names[i] = strconv.Quote(string(s))
	}
	return fmt.Sprintf("[%s] with %d places each", strings.Join(names, " "), r.VNodes)
}

// ringData is the content of /chat/ring.
type ringData struct {
	VNodes int       `json:"vnodes"`
	Shards []ShardID `json:"shards"`
}

func (r *Ring) encode() ([]byte, error) {
	return json.Marshal(ringData{VNodes: r.VNodes, Shards: r.shards})
}

func decodeRing(version int32, data []byte) (*Ring, error) {
	var d ringData
	if err := json.Unmarshal(data, &d); err != nil {
		return nil, fmt.Errorf("shardroute: content of %s: %w", ringPath, err)
	}
	return NewRing(version, d.VNodes, d.Shards)
}

// Master is the server that owns a shard now.
type Master struct {
	Shard ShardID
	Addr  string
	// Epoch grows with each new master of any shard, and with each change of
	// the ring. The database refuses writes with a lower number.
	Epoch int64
}

// Table is one view of the ring and the masters. A Table never changes, so one
// request that uses one Table sees no mix of old and new.
type Table struct {
	ring    *Ring
	masters map[ShardID]Master
	since   time.Time // when the last change was seen
}

// NewTable makes a table with these masters.
func NewTable(ring *Ring, masters map[ShardID]Master) *Table {
	return &Table{ring: ring, masters: masters}
}

// Ring returns the ring, or nil while it has not been read yet.
func (t *Table) Ring() *Ring { return t.ring }

// MasterOf returns the master for a user. It is false while the ring is unknown
// or the shard has no master.
func (t *Table) MasterOf(user uuid.UUID) (Master, bool) {
	if t.ring == nil {
		return Master{}, false
	}
	return t.Master(t.ring.Owner(SlotOf(user)))
}

// Master returns the master of a shard.
func (t *Table) Master(shard ShardID) (Master, bool) {
	m, ok := t.masters[shard]
	return m, ok
}

// spread turns a name into a fraction from 0 to 1 that is always the same.
func spread(name string) float64 { return float64(uint32(xxhash.Sum64String(name))) / (1 << 32) }
