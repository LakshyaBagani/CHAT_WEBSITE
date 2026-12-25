package shardroute

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Watcher keeps a Table in step with ZooKeeper. If ZooKeeper is away, the last
// Table stays: a server that is no longer master refuses the calls anyway.
type Watcher struct {
	session *Session
	log     *slog.Logger
	table   atomic.Pointer[Table]
	changes chan struct{}
}

// NewWatcher makes a watcher. Its Table is empty until Run has read ZooKeeper.
func NewWatcher(s *Session, log *slog.Logger) *Watcher {
	w := &Watcher{session: s, log: log, changes: make(chan struct{}, 1)}
	w.table.Store(&Table{})
	return w
}

// Table returns the newest view. It never blocks and never returns nil.
func (w *Watcher) Table() *Table { return w.table.Load() }

// Changes gets a value after the Table has changed: "look again". Several
// changes can cause one value. It is for one reader.
func (w *Watcher) Changes() <-chan struct{} { return w.changes }

func (w *Watcher) publish(ring *Ring, masters map[ShardID]Master) {
	w.table.Store(&Table{ring: ring, masters: maps.Clone(masters), since: time.Now()})
	select {
	case w.changes <- struct{}{}:
	default: // the reader has not looked yet and will see this change too
	}
}

// follower reads one path again and again, in its own goroutine.
type follower struct {
	shard ShardID // empty for the ring
	stop  context.CancelFunc
}

type update struct {
	from *follower
	node node
}

// Run follows the ring and the master of each shard until ctx ends.
func (w *Watcher) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()

	updates := make(chan update)
	start := func(shard ShardID, path string) *follower {
		ctx, stop := context.WithCancel(ctx)
		f := &follower{shard: shard, stop: stop}
		wg.Go(func() { w.follow(ctx, path, f, updates) })
		return f
	}

	var ring *Ring
	masters := map[ShardID]Master{}
	ringFollower := start("", ringPath)
	followers := map[ShardID]*follower{} // one for each shard of the ring
	for {
		var u update
		select {
		case <-ctx.Done():
			return nil
		case u = <-updates:
		}
		switch {
		case u.from == ringFollower:
			next := w.readRing(u.node)
			if next == nil {
				continue
			}
			ring = next
			for _, shard := range ring.shards {
				if followers[shard] == nil {
					followers[shard] = start(shard, masterPath(shard))
				}
			}
			for shard, f := range followers {
				if !slices.Contains(ring.shards, shard) {
					f.stop()
					delete(followers, shard)
					delete(masters, shard)
				}
			}
		case u.from != followers[u.from.shard]:
			continue // sent just before it was stopped
		case !u.node.exists:
			delete(masters, u.from.shard)
		default:
			master, err := decodeMaster(u.from.shard, u.node.data)
			if err != nil {
				w.log.Error("the master node is not valid", "err", err)
				continue
			}
			masters[u.from.shard] = master
		}
		w.publish(ring, masters)
	}
}

// readRing returns nil if there is no ring that can be used.
func (w *Watcher) readRing(n node) *Ring {
	if !n.exists {
		w.log.Warn("the shard ring does not exist", "path", ringPath)
		return nil
	}
	ring, err := decodeRing(n.version, n.data)
	if err != nil {
		w.log.Error("the shard ring is not valid; keeping the old one", "err", err)
		return nil
	}
	return ring
}

// follow sends the content of path now and after each change, until ctx ends.
func (w *Watcher) follow(ctx context.Context, path string, from *follower, updates chan<- update) {
	for {
		if _, _, err := w.session.waitLive(ctx); err != nil {
			return
		}
		n, err := watchNode(ctx, w.session, path)
		if err != nil {
			if ctx.Err() == nil {
				w.log.Warn("cannot watch ZooKeeper, trying again", "err", err)
			}
			if !pause(ctx, retryWait) {
				return
			}
			continue
		}
		select {
		case updates <- update{from, n}:
		case <-ctx.Done():
			return
		}
		select {
		case <-n.changed:
		case <-ctx.Done():
			return
		}
	}
}

// masterData is the content of a master node, and without the epoch of a
// candidate node.
type masterData struct {
	Addr     string `json:"addr"`
	Instance string `json:"instance"`
	Epoch    int64  `json:"epoch,omitempty"`
}

func decodeMaster(shard ShardID, data []byte) (Master, error) {
	var d masterData
	if err := json.Unmarshal(data, &d); err != nil {
		return Master{}, fmt.Errorf("shardroute: content of %s: %w", masterPath(shard), err)
	}
	if d.Addr == "" || d.Epoch < 1 {
		return Master{}, fmt.Errorf("shardroute: content of %s: no address or epoch", masterPath(shard))
	}
	return Master{Shard: shard, Addr: d.Addr, Epoch: d.Epoch}, nil
}
