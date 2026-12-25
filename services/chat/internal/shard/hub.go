package shard

import (
	"log/slog"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	followerQueue = 1000
	// maxUpdate is the largest update that is sent. A user with more waiting is
	// loaded from the database after a takeover.
	maxUpdate = 16 << 20
)

// Hub passes the saved batches of one shard to its slaves.
type Hub struct {
	log *slog.Logger

	mu        sync.Mutex
	followers map[*Follower]bool
	joined    uint64 // grows when a slave joins
}

// Follower is one slave that follows. Gone is closed when it was too slow or the
// shard has a new master.
type Follower struct {
	Updates chan *chatv1.CacheUpdate
	Gone    chan struct{}
}

// NewHub makes a hub without slaves.
func NewHub(log *slog.Logger) *Hub { return &Hub{log: log, followers: map[*Follower]bool{}} }

// Join adds a slave. Leave must be called.
func (h *Hub) Join() *Follower {
	h.mu.Lock()
	defer h.mu.Unlock()
	f := &Follower{Updates: make(chan *chatv1.CacheUpdate, followerQueue), Gone: make(chan struct{})}
	h.followers[f] = true
	h.joined++
	return f
}

// Leave removes a slave.
func (h *Hub) Leave(f *Follower) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.removeLocked(f)
}

func (h *Hub) removeLocked(f *Follower) {
	if h.followers[f] {
		delete(h.followers, f)
		close(f.Gone)
	}
}

// Close disconnects all slaves.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for f := range h.followers {
		h.removeLocked(f)
	}
}

func (h *Hub) state() (joined uint64, listening bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.joined, len(h.followers) > 0
}

// Publish implements actor.Publisher. It never waits: a slave whose queue is
// full is disconnected and starts again.
func (h *Hub) Publish(s *userlog.State, b *userlog.Batch, seen uint64) uint64 {
	joined, listening := h.state()
	if !listening {
		return seen
	}
	if joined != seen {
		b = s.Snapshot(time.Now())
	}
	update, err := b.CacheUpdate(s.Owner())
	if err != nil || proto.Size(update) > maxUpdate {
		// The slaves notice the missing revision and drop their copy.
		h.log.Warn("a change was not sent to the slaves", "err", err)
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for f := range h.followers {
		select {
		case f.Updates <- update:
		default:
			h.log.Warn("a slave is too slow and was disconnected")
			h.removeLocked(f)
		}
	}
	return joined
}
