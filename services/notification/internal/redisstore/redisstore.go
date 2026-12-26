// Package redisstore remembers which events are finished, in notif:seen:*. No
// other service uses these keys.
package redisstore

import (
	"context"
	"crypto/tls"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	tryLimit  = 100 * time.Millisecond
	firstWait = 50 * time.Millisecond
	maxTries  = 2
	callLimit = 400 * time.Millisecond // both tries, and connecting
	maxConns  = 64

	// dialLimit is longer than a call waits. The pool goes on without the call
	// and keeps the connection for the next one. A shorter limit would make a
	// Redis that is busy with TLS handshakes start them again and again.
	dialLimit = time.Second
)

// Options say where Redis is.
type Options struct {
	Addr     string
	Password logging.Secret
	TLS      *tls.Config // nil: without TLS
}

// Store is a pool of connections to Redis.
type Store struct {
	client    *redis.Client
	telemetry *telemetry.Telemetry
	breaker   *breaker.Breaker
}

// Open connects when the first command runs.
func Open(o Options, t *telemetry.Telemetry) *Store {
	return &Store{
		client: redis.NewClient(&redis.Options{
			Addr: o.Addr, Password: o.Password.Reveal(), TLSConfig: o.TLS,
			DialTimeout: dialLimit, DialerRetries: 1, ReadTimeout: tryLimit, WriteTimeout: tryLimit, PoolTimeout: tryLimit,
			PoolSize: maxConns, MaxRetries: -1, // call repeats
			ContextTimeoutEnabled: true,
		}),
		telemetry: t,
		breaker:   breaker.New("redis", func(error) bool { return true }, t.SetBreaker),
	}
}

// Close closes all connections.
func (s *Store) Close() error { return s.client.Close() }

// call limits and measures one use of Redis. It repeats fn after an error,
// because all uses can be repeated.
func (s *Store) call(ctx context.Context, operation string, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	done := s.telemetry.Dependency(ctx, "redis", operation)
	err := s.breaker.Do(func() (err error) {
		for try := range maxTries {
			if try > 0 {
				select {
				case <-time.After(firstWait/2 + rand.N(firstWait/2)):
				case <-ctx.Done():
					return err
				}
			}
			if err = fn(ctx); err == nil {
				return nil
			}
		}
		return err
	})
	done(err)
	if err != nil {
		return fmt.Errorf("redis: %s: %w", operation, err)
	}
	return nil
}

const (
	sent     = "sent"
	sentLife = 24 * time.Hour
)

func key(e notification.EventID) string { return "notif:seen:" + e.String() }

func claimed(by notification.ClaimID) string { return "claimed:" + by.String() }

// claimScript answers "sent", "taken" or "claimed". ARGV: the claim, and its
// life in milliseconds. Running it twice does no harm.
var claimScript = redis.NewScript(`
local before = redis.call('GET', KEYS[1])
if before == 'sent' then return 'sent' end
if before and before ~= ARGV[1] then return 'taken' end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return 'claimed'`)

var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0`)

// Claim takes an event for some time, unless someone else has it or it is
// finished. The same claim is renewed.
func (s *Store) Claim(ctx context.Context, e notification.EventID, by notification.ClaimID, life time.Duration) (state notification.SeenState, err error) {
	err = s.call(ctx, "claim", func(ctx context.Context) error {
		answer, err := claimScript.Run(ctx, s.client, []string{key(e)}, claimed(by), life.Milliseconds()).Text()
		if err != nil {
			return err
		}
		switch answer {
		case sent:
			state = notification.Sent
		case "taken":
			state = notification.Taken
		default:
			state = notification.Claimed
		}
		return nil
	})
	return state, err
}

// MarkSent notes for a day that an event is finished.
func (s *Store) MarkSent(ctx context.Context, e notification.EventID) error {
	return s.call(ctx, "mark sent", func(ctx context.Context) error {
		return s.client.Set(ctx, key(e), sent, sentLife).Err()
	})
}

// Release gives a claim back, so that the event can be tried again at once.
func (s *Store) Release(ctx context.Context, e notification.EventID, by notification.ClaimID) error {
	return s.call(ctx, "release", func(ctx context.Context) error {
		return releaseScript.Run(ctx, s.client, []string{key(e)}, claimed(by)).Err()
	})
}
