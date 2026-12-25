// Package rpc makes calls to other services with time limits, retries, a
// breaker and a limit on calls at the same time.
package rpc

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	tryLimit  = 500 * time.Millisecond
	callLimit = 2 * time.Second
	maxTries  = 3
	firstWait = 50 * time.Millisecond
	maxCalls  = 256 // at the same time
)

// Caller makes the calls to one service.
type Caller struct {
	breaker *breaker.Breaker
	slots   chan struct{}
}

// NewCaller makes it. The name is the service's, for the metrics.
func NewCaller(name string, t *telemetry.Telemetry) *Caller {
	return &Caller{breaker: breaker.New(name, isTemporary, t.SetBreaker), slots: make(chan struct{}, maxCalls)}
}

// Do makes one call, which must be safe to repeat.
func (c *Caller) Do(ctx context.Context, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	case <-ctx.Done():
		return fmt.Errorf("too many calls: %w", ctx.Err())
	}
	wait := firstWait
	for try := 1; ; try++ {
		err := c.breaker.Do(func() error {
			ctx, cancel := context.WithTimeout(ctx, tryLimit)
			defer cancel()
			return call(ctx)
		})
		if err == nil || try == maxTries || !isTemporary(err) {
			return err
		}
		select {
		case <-time.After(wait/2 + rand.N(wait/2)):
			wait *= 2
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
}

// isTemporary is false for an open breaker, which has no gRPC status.
func isTemporary(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	}
	return false
}
