// Package redisstore writes the copy of the member lists that the other services
// read. No other service writes these keys.
package redisstore

import (
	"context"
	"crypto/tls"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	tryLimit  = 250 * time.Millisecond // a member list has up to 50 KB
	firstWait = 50 * time.Millisecond
	waitLimit = 100 * time.Millisecond // for the standbys, part of tryLimit
	maxTries  = 2
	callLimit = 750 * time.Millisecond // both tries, and connecting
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
	// WaitReplicas is how many standbys must have a member list before it counts.
	WaitReplicas int
}

// Store is a pool of connections to Redis.
type Store struct {
	client       *redis.Client
	waitReplicas int
	telemetry    *telemetry.Telemetry
	breaker      *breaker.Breaker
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
		waitReplicas: o.WaitReplicas,
		telemetry:    t,
		breaker:      breaker.New("redis", func(error) bool { return true }, t.SetBreaker),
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
