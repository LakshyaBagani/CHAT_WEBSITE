package notification

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"
)

const (
	// keepRemoved is how long removed devices and deleted users are remembered.
	// User lets an access token live for at most an hour; the second hour is for
	// clocks and slow requests. It starts when the event is handled, not when the
	// device was removed, so a late event is remembered just as long.
	keepRemoved = 2 * time.Hour
	cleanEvery  = 10 * time.Minute
	cleanAtOnce = 1000
)

// RemovedLogins are the devices and users that may not save anything.
type RemovedLogins interface {
	// ForgetRemoved deletes up to limit of those noted before a time, and returns
	// how many it deleted.
	ForgetRemoved(ctx context.Context, before time.Time, limit int) (int, error)
}

// Cleanup forgets removed devices and deleted users when their access tokens
// have ended. Several servers can do it at once.
type Cleanup struct {
	store RemovedLogins
	log   *slog.Logger
	now   func() time.Time
}

// NewCleanup makes the job. Run starts it.
func NewCleanup(store RemovedLogins, log *slog.Logger, now func() time.Time) *Cleanup {
	return &Cleanup{store: store, log: log, now: now}
}

// Run repeats the job until ctx ends. The first run comes after a random part of
// the interval, so that the servers do not all start it at once.
func (c *Cleanup) Run(ctx context.Context) {
	for wait := rand.N(cleanEvery); sleep(ctx, wait) == nil; wait = cleanEvery {
		if err := c.clean(ctx); err != nil && ctx.Err() == nil {
			c.log.WarnContext(ctx, "removed devices are forgotten later", "err", err)
		}
	}
}

func (c *Cleanup) clean(ctx context.Context) error {
	before := c.now().Add(-keepRemoved)
	for {
		n, err := c.store.ForgetRemoved(ctx, before, cleanAtOnce)
		if err != nil || n < cleanAtOnce {
			return err
		}
	}
}
