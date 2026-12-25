// Package jobs repeats background work, each kind on one server at a time.
package jobs

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/postgres"
)

// Job is one kind of background work.
type Job struct {
	Name  string
	Lock  postgres.Lock
	Every time.Duration
	Do    func(context.Context) error
	// Otherwise runs instead of Do while another server does the work. It can be
	// nil.
	Otherwise func(context.Context) error
}

// Run repeats the jobs until ctx ends and waits for them. The first run comes
// after a random part of the interval: so a job with a long one also runs when
// the service restarts often, and the servers do not all start it at once.
func Run(ctx context.Context, db *postgres.DB, log *slog.Logger, list []Job) {
	var wg sync.WaitGroup
	for _, job := range list {
		wg.Go(func() {
			for wait := rand.N(job.Every); ; wait = job.Every {
				select {
				case <-ctx.Done():
					return
				case <-time.After(wait):
				}
				if err := once(ctx, db, job); err != nil && ctx.Err() == nil {
					log.ErrorContext(ctx, "background job", "job", job.Name, "err", err)
				}
			}
		})
	}
	wg.Wait()
}

func once(ctx context.Context, db *postgres.DB, job Job) error {
	held, err := db.WithLock(ctx, job.Lock, func(ctx context.Context, _ *postgres.Conn) error { return job.Do(ctx) })
	if err == nil && !held && job.Otherwise != nil {
		return job.Otherwise(ctx)
	}
	return err
}
