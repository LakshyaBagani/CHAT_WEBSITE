// Package breaker stops calls to a dependency that keeps failing.
package breaker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/sony/gobreaker/v2"
)

const (
	failuresToOpen = 5
	openFor        = 5 * time.Second
)

// Breaker opens after 5 failures in a row, for 5 seconds. Then one call may try.
type Breaker struct {
	name string
	cb   *gobreaker.CircuitBreaker[struct{}]
}

// New makes a breaker. isFailure says which errors mean that the dependency is
// in trouble; an answer such as "not found" is none. changed is told about each
// change.
func New(name string, isFailure func(error) bool, changed func(name string, open bool)) *Breaker {
	return &Breaker{name: name, cb: gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
		Name:         name,
		MaxRequests:  1,
		Timeout:      openFor,
		ReadyToTrip:  func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= failuresToOpen },
		IsSuccessful: func(err error) bool { return err == nil || !isFailure(err) },
		// The caller left: that says nothing about the dependency.
		IsExcluded: func(err error) bool { return errors.Is(err, context.Canceled) },
		OnStateChange: func(name string, _, to gobreaker.State) {
			changed(name, to != gobreaker.StateClosed)
		},
	})}
}

// Do runs call, or fails at once while the breaker is open.
func (b *Breaker) Do(call func() error) error {
	_, err := b.cb.Execute(func() (struct{}, error) { return struct{}{}, call() })
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		return fmt.Errorf("%s: %w", b.name, err)
	}
	return err
}
