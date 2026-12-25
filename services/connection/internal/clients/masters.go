package clients

import (
	"context"
	"sync"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// Table is the source of the masters: a *shardroute.Watcher.
type Table interface {
	Table() *shardroute.Table
	Changes() <-chan struct{}
}

// Masters tells everyone who waits that the list of masters has changed. The
// watcher itself can tell only one reader.
type Masters struct {
	table Table

	mu      sync.Mutex
	changed chan struct{}
}

// NewMasters makes Masters. Run must run for Changed to work.
func NewMasters(t Table) *Masters { return &Masters{table: t, changed: make(chan struct{})} }

// Run passes changes on until ctx ends.
func (m *Masters) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-m.table.Changes():
			m.mu.Lock()
			close(m.changed)
			m.changed = make(chan struct{})
			m.mu.Unlock()
		}
	}
}

// Changed returns a channel that is closed at the next change.
func (m *Masters) Changed() <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.changed
}

// MasterOf returns the Chat server that is responsible for a user.
func (m *Masters) MasterOf(u connection.UserID) (shardroute.Master, bool) {
	return m.table.Table().MasterOf(uuid.UUID(u))
}
