// Package redisstore reads and writes this service's keys in Redis: the copy of
// block lists for the other services, cached profiles, link sessions and, in
// development, the last login codes.
package redisstore

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	tryLimit  = 100 * time.Millisecond
	callLimit = 500 * time.Millisecond // both tries, and connecting
	maxConns  = 64

	// dialLimit is longer than a call waits. The pool goes on without the call
	// and keeps the connection for the next one. A shorter limit would make a
	// Redis that is busy with TLS handshakes start them again and again.
	dialLimit = time.Second
)

// ErrNotFound means that the key does not exist (any more).
var ErrNotFound = errors.New("not found")

// Options say where Redis is.
type Options struct {
	Addr     string
	Password logging.Secret
	TLS      *tls.Config // nil: without TLS
	// WaitReplicas is how many standbys must have a block before it counts.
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
			PoolSize: maxConns, MaxRetries: 1, ContextTimeoutEnabled: true,
		}),
		waitReplicas: o.WaitReplicas,
		telemetry:    t,
		breaker: breaker.New("redis", func(err error) bool {
			return !errors.Is(err, redis.Nil) && !errors.Is(err, ErrNotFound)
		}, t.SetBreaker),
	}
}

// Close closes all connections.
func (s *Store) Close() error { return s.client.Close() }

// call limits and measures one use of Redis.
func (s *Store) call(ctx context.Context, operation string, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	done := s.telemetry.Dependency(ctx, "redis", operation)
	err := s.breaker.Do(func() error { return fn(ctx) })
	if errors.Is(err, redis.Nil) || errors.Is(err, ErrNotFound) {
		done(nil)
		return ErrNotFound
	}
	done(err)
	if err != nil {
		return fmt.Errorf("redis: %s: %w", operation, err)
	}
	return nil
}
