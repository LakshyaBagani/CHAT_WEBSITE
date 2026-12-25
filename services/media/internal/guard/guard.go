// Package guard protects a dependency from this server, and this server from
// it: time limits, retries, a breaker and a limit of calls at the same time.
package guard

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/sony/gobreaker/v2"
)

const (
	failuresToOpen = 5
	openFor        = 5 * time.Second

	firstWait = 50 * time.Millisecond
	maxWait   = time.Second
)

// Limits say how long and how often a call is tried.
type Limits struct {
	Try   time.Duration
	Total time.Duration
	Tries int
}

// Guard is for one dependency.
type Guard struct {
	name      string
	slots     chan struct{}
	breaker   *gobreaker.CircuitBreaker[struct{}]
	temporary func(error) bool
}

// New makes a guard for at most maxCalls calls at the same time. temporary says
// which errors mean that the dependency is in trouble; an answer such as "not
// found" is none. Only those errors are tried again and open the breaker: 5 in
// a row, for 5 seconds. changed is told when it opens or closes.
func New(name string, maxCalls int, temporary func(error) bool, changed func(name string, open bool)) *Guard {
	return &Guard{
		name:      name,
		slots:     make(chan struct{}, maxCalls),
		temporary: temporary,
		breaker: gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
			Name:         name,
			MaxRequests:  1,
			Timeout:      openFor,
			ReadyToTrip:  func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= failuresToOpen },
			IsSuccessful: func(err error) bool { return err == nil || !temporary(err) },
			// The caller left: that says nothing about the dependency.
			IsExcluded: func(err error) bool { return errors.Is(err, context.Canceled) },
			OnStateChange: func(name string, _, to gobreaker.State) {
				changed(name, to != gobreaker.StateClosed)
			},
		}),
	}
}

// Do makes a call that is safe to repeat.
func (g *Guard) Do(ctx context.Context, l Limits, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, l.Total)
	defer cancel()
	wait := firstWait
	for try := 1; ; try++ {
		err := g.try(ctx, l.Try, call)
		if err == nil || try >= l.Tries || ctx.Err() != nil || isOpen(err) || !g.temporary(err) {
			return err
		}
		timer := time.NewTimer(wait/2 + rand.N(wait/2))
		select {
		case <-timer.C:
			wait = min(2*wait, maxWait)
		case <-ctx.Done():
			timer.Stop()
			return err
		}
	}
}

func (g *Guard) try(ctx context.Context, within time.Duration, call func(context.Context) error) error {
	select {
	case g.slots <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("%s: too many calls: %w", g.name, ctx.Err())
	}
	defer func() { <-g.slots }()
	_, err := g.breaker.Execute(func() (struct{}, error) {
		ctx, cancel := context.WithTimeout(ctx, within)
		defer cancel()
		return struct{}{}, call(ctx)
	})
	if isOpen(err) {
		return fmt.Errorf("%s: %w", g.name, err)
	}
	return err
}

func isOpen(err error) bool {
	return errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests)
}
