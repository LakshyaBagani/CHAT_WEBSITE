// Package testkit helps tests: real databases in containers, a clock that
// stands still, and waiting for something to become true.
//
// Containers use free host ports and are removed when the test ends. Start one
// for each package or test, and use new ids or names inside it instead of
// starting many.
package testkit

import (
	"sync"
	"testing"
	"time"
)

// Clock is a clock that moves only when the test says so. Pass its Now method
// as the now function. For timers and sleeps use testing/synctest instead.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock returns a clock that shows start.
func NewClock(start time.Time) *Clock { return &Clock{now: start} }

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Eventually waits until ok returns true, and fails the test after within.
// what completes the sentence "timed out waiting for ...".
func Eventually(t testing.TB, within time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", within, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
