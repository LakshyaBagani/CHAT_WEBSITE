package shard

import (
	"container/list"
	"sync"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// copies are the logs that a slave keeps in memory for the case that it becomes
// master. Losing one is harmless: it is then loaded from the database.
type copies struct {
	limits userlog.Limits
	budget *actor.Budget

	mu    sync.Mutex
	users map[userlog.UserID]*list.Element
	order *list.List // of *copied, the last changed first
}

type copied struct {
	user  userlog.UserID
	state *userlog.State
	bytes int
}

func newCopies(limits userlog.Limits, budget *actor.Budget) *copies {
	return &copies{limits: limits, budget: budget, users: map[userlog.UserID]*list.Element{}, order: list.New()}
}

func (c *copies) apply(u *chatv1.CacheUpdate) error {
	user, err := userlog.ParseID[userlog.UserID](u.UserId)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var old *userlog.State
	if e := c.users[user]; e != nil {
		old = e.Value.(*copied).state
	}
	state, err := userlog.ApplyUpdate(old, user, c.limits, u, time.Now())
	c.removeLocked(user)
	if err != nil || state == nil {
		return err
	}
	entry := &copied{user, state, state.Bytes()}
	c.users[user] = c.order.PushFront(entry)
	if c.budget.Add(entry.bytes) {
		c.removeLocked(c.order.Back().Value.(*copied).user)
	}
	return nil
}

func (c *copies) removeLocked(u userlog.UserID) {
	if e := c.users[u]; e != nil {
		delete(c.users, u)
		c.budget.Add(-c.order.Remove(e).(*copied).bytes)
	}
}

// take removes a copy and returns it, or nil.
func (c *copies) take(u userlog.UserID) *userlog.State {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.users[u]
	if e == nil {
		return nil
	}
	state := e.Value.(*copied).state
	c.removeLocked(u)
	return state
}

func (c *copies) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for u := range c.users {
		c.removeLocked(u)
	}
}

func (c *copies) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.users)
}
