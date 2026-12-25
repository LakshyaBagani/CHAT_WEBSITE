package call

import (
	"context"
	"sync"
	"time"
)

// tasks runs work that goes on after a request was answered. The number of
// tasks at once is limited, and each has a time limit.
type tasks struct {
	slots   chan struct{}
	running sync.WaitGroup
}

func newTasks(atOnce int) *tasks { return &tasks{slots: make(chan struct{}, atOnce)} }

// start runs f in the background. When all slots are taken, it runs f itself,
// which slows down whoever makes too much work.
func (t *tasks) start(ctx context.Context, limit time.Duration, f func(context.Context)) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), limit)
	select {
	case t.slots <- struct{}{}:
		t.running.Go(func() {
			defer func() { <-t.slots }()
			defer cancel()
			f(ctx)
		})
	default:
		defer cancel()
		f(ctx)
	}
}

func (t *tasks) wait() { t.running.Wait() }
