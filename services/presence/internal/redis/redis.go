// Package redis keeps open apps and open chats in Redis, and reads the copy of
// blocks and members there.
// docs/contracts/redis.md describes the keys.
package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/sony/gobreaker/v2"
)

const (
	tryFor      = 100 * time.Millisecond
	tryBatchFor = 250 * time.Millisecond // for a pipeline or a long list
	tries       = 2
	poolSize    = 64

	breakAfter = 5
	breakFor   = 5 * time.Second
)

// Dependency measures one call; see telemetry.Telemetry.
type Dependency func(ctx context.Context, dependency, operation string) (done func(error))

// Client runs commands with a time limit and a breaker.
type Client struct {
	rdb     *redis.Client
	breaker *gobreaker.CircuitBreaker[struct{}]
	measure Dependency
}

// New makes a client. It does not connect yet. tlsConfig is nil for a Redis
// without TLS.
func New(addr, password string, tlsConfig *tls.Config, measure Dependency, setBreaker func(string, bool)) *Client {
	return &Client{
		rdb: redis.NewClient(&redis.Options{
			Addr: addr, Password: password, TLSConfig: tlsConfig,
			PoolSize:              poolSize,
			MaxRetries:            -1, // repeated here
			DialerRetries:         1,
			DialTimeout:           time.Second, // each command has a shorter limit of its own
			ContextTimeoutEnabled: true,
			// These two ask for features that only a paid Redis has.
			DisableIdentity:          true,
			MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		}),
		breaker: gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
			Name:        "redis",
			Timeout:     breakFor,
			MaxRequests: 1,
			ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= breakAfter },
			IsExcluded:  func(err error) bool { return errors.Is(err, context.Canceled) },
			OnStateChange: func(_ string, _, to gobreaker.State) {
				setBreaker("redis", to == gobreaker.StateOpen)
			},
		}),
		measure: measure,
	}
}

// Close closes all connections.
func (c *Client) Close() error {
	if err := c.rdb.Close(); err != nil {
		return fmt.Errorf("redis: close: %w", err)
	}
	return nil
}

// do tries f up to n times. Only use n > 1 for what can be repeated.
func (c *Client) do(ctx context.Context, operation string, n int, within time.Duration, f func(context.Context) error) error {
	var err error
	for range n {
		_, err = c.breaker.Execute(func() (struct{}, error) {
			ctx, cancel := context.WithTimeout(ctx, within)
			defer cancel()
			done := c.measure(ctx, "redis", operation)
			err := f(ctx)
			done(err)
			return struct{}{}, err
		})
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
			break
		}
	}
	return fmt.Errorf("redis: %s: %w", operation, err)
}

// Ping reports whether Redis answers.
func (c *Client) Ping(ctx context.Context) error {
	if err := c.rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis: ping: %w", err)
	}
	return nil
}
