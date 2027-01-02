package cluster

import (
	"context"
	"sync"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	// Ticks for a user wait this long for more of them. They come from many servers:
	// all members of a group confirm a message at about the same time.
	gatherTicks = 150 * time.Millisecond
	gatherLimit = 2 * time.Second // to save them
	// This many ticks can wait for others. More are saved one by one, as without a
	// gatherer.
	maxGathered = 16 << 10
)

// gatherer makes one entry of the ticks that come for a user at about the same time.
type gatherer struct {
	merge func([]*chatv1.LogEntry) *chatv1.LogEntry
	save  func(context.Context, userlog.UserID, *chatv1.LogEntry) (wait func() (any, error), err error)

	running sync.WaitGroup // one for each gathering

	mu      sync.Mutex
	stopped bool
	open    *gathering // nil: no ticks wait
	held    int        // entries that are not saved yet, also of gatherings that are closed
}

// gathering has the ticks of a moment.
type gathering struct {
	entries map[userlog.UserID][]*chatv1.LogEntry
	results map[userlog.UserID]error // set before done is closed
	done    chan struct{}
}

// add puts ticks to the others. wait returns when they are saved, or why they are not.
// When ctx ends first, nobody knows yet, and the giver must repeat them.
// false: too many wait already, or the server stops, and the caller must save these itself.
func (g *gatherer) add(ctx context.Context, u userlog.UserID, e *chatv1.LogEntry) (wait func() (any, error), ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped || g.held >= maxGathered {
		return nil, false
	}
	g.held++
	now := g.open
	if now == nil {
		now = &gathering{entries: map[userlog.UserID][]*chatv1.LogEntry{}, results: map[userlog.UserID]error{}, done: make(chan struct{})}
		g.open = now
		g.running.Add(1)
		time.AfterFunc(gatherTicks, g.close)
	}
	now.entries[u] = append(now.entries[u], e)
	return func() (any, error) {
		select {
		case <-now.done:
			return nil, now.results[u]
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}, true
}

// close saves what was gathered.
func (g *gatherer) close() {
	defer g.running.Done()
	g.mu.Lock()
	now := g.open
	g.open = nil
	g.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), gatherLimit)
	defer cancel()
	waits := make(map[userlog.UserID]func() (any, error), len(now.entries))
	for u, entries := range now.entries {
		e := entries[0]
		if len(entries) > 1 {
			e = g.merge(entries)
		}
		wait, err := g.save(ctx, u, e)
		if err != nil {
			now.results[u] = err
			continue
		}
		waits[u] = wait
	}
	for u, wait := range waits {
		_, now.results[u] = wait()
	}
	g.mu.Lock()
	for _, entries := range now.entries {
		g.held -= len(entries)
	}
	g.mu.Unlock()
	close(now.done)
}

// stop takes no more ticks and waits until those that it has are saved.
func (g *gatherer) stop() {
	g.mu.Lock()
	g.stopped = true
	g.mu.Unlock()
	g.running.Wait()
}

// GatherTicks turns gathering on. Call it before the first Append.
func (r *Router) GatherTicks(merge func([]*chatv1.LogEntry) *chatv1.LogEntry) {
	r.gather = &gatherer{merge: merge, save: func(ctx context.Context, u userlog.UserID, e *chatv1.LogEntry) (func() (any, error), error) {
		actors, ok := r.local(u)
		if !ok {
			return nil, actor.ErrUnavailable // it has moved in the meantime
		}
		return actors.Start(ctx, u, actor.Append{Entry: e})
	}}
}
