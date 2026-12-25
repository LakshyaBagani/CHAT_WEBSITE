// Package remote calls other services: with a time limit, a few tries, a limit of
// calls at the same time, and a breaker.
package remote

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/breaker"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	tryLimit  = 500 * time.Millisecond
	callLimit = 2 * time.Second
	maxTries  = 3
	firstWait = 50 * time.Millisecond
	maxCalls  = 256 // at the same time
)

// Service is one neighbour. Every call to it must be safe to repeat.
type Service struct {
	breaker *breaker.Breaker
	slots   chan struct{}
}

// New names the neighbour as in the metrics.
func New(name string, t *telemetry.Telemetry) *Service {
	return &Service{breaker: breaker.New(name, isTemporary, t.SetBreaker), slots: make(chan struct{}, maxCalls)}
}

// Call runs fn, and again after an error that can pass.
func (s *Service) Call(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-ctx.Done():
		return fmt.Errorf("too many calls: %w", ctx.Err())
	}
	wait := firstWait
	for try := 1; ; try++ {
		err := s.breaker.Do(func() error {
			ctx, cancel := context.WithTimeout(ctx, tryLimit)
			defer cancel()
			return fn(ctx)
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
