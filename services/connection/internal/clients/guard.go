// Package clients calls the other services, with time limits, retries, a
// breaker and a limit of calls at the same time for each of them.
package clients

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/sony/gobreaker/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxCalls = 256 // at the same time, for each client

	breakAfter = 5
	breakFor   = 5 * time.Second
	// The master of a shard has no other server beside it, and most of its slow moments
	// are short. A longer stop would add to each of them.
	chatBreakFor = 500 * time.Millisecond

	firstWait = 50 * time.Millisecond
	maxWait   = time.Second
)

// limits say how long and how often a call is tried.
type limits struct {
	try   time.Duration
	total time.Duration
	tries int
	// unheard: the call does not wait for an answer, so its result says nothing about
	// the server, and the breaker must not count it.
	unheard bool
	// sending: the call has a breaker and places of its own, so that no other kind of
	// call can stop it.
	sending bool
}

var (
	usual    = limits{try: 500 * time.Millisecond, total: 2 * time.Second, tries: 3}
	messages = limits{try: time.Second, total: 3 * time.Second, tries: 3, sending: true}
	// once is for calls that something else repeats, or that are not worth it.
	once = limits{try: 500 * time.Millisecond, total: 500 * time.Millisecond, tries: 1}
)

// guard protects one dependency, and protects this server from it.
type guard struct {
	slots   chan struct{}
	breaker *gobreaker.CircuitBreaker[struct{}]
}

// newGuard makes a guard. Its breaker stays open for stop, and onChange is told when it
// opens or closes.
func newGuard(name string, stop time.Duration, onChange func(open bool)) *guard {
	return &guard{
		slots: make(chan struct{}, maxCalls),
		breaker: gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
			Name:        name,
			Timeout:     stop,
			MaxRequests: 1,
			ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= breakAfter },
			// Other errors are answers: the dependency works.
			IsSuccessful: func(err error) bool {
				code := status.Code(err)
				return code != codes.Unavailable && code != codes.DeadlineExceeded
			},
			// The connection ended while the call was running.
			IsExcluded: func(err error) bool { return status.Code(err) == codes.Canceled },
			OnStateChange: func(_ string, _, to gobreaker.State) {
				onChange(to == gobreaker.StateOpen)
			},
		}),
	}
}

// try makes one call. Its errors always have a gRPC status code.
func (g *guard) try(ctx context.Context, within time.Duration, call func(context.Context) error) error {
	select {
	case g.slots <- struct{}{}:
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
	defer func() { <-g.slots }()

	_, err := g.breaker.Execute(func() (struct{}, error) {
		ctx, cancel := context.WithTimeout(ctx, within)
		defer cancel()
		return struct{}{}, call(ctx)
	})
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		return status.Error(codes.Unavailable, "calls are stopped for a moment")
	}
	return err
}

// retry repeats a call that can succeed later. wait returns false when ctx ends.
func retry(ctx context.Context, l limits, wait func(ctx context.Context, failed int) bool, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, l.total)
	defer cancel()
	for failed := 1; ; failed++ {
		err := call(ctx)
		if err == nil || !canRetry(err) || failed >= l.tries || !wait(ctx, failed) {
			return err
		}
	}
}

func canRetry(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	}
	return false
}

// pause waits 50 ms, doubling up to 1 s, half of it random.
func pause(ctx context.Context, failed int) bool {
	d := min(firstWait<<(failed-1), maxWait)
	return sleep(ctx, d/2+rand.N(d/2+1), nil)
}

// sleep waits for d or until early is closed. It returns false when ctx ends.
func sleep(ctx context.Context, d time.Duration, early <-chan struct{}) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-early:
		return true
	case <-ctx.Done():
		return false
	}
}
