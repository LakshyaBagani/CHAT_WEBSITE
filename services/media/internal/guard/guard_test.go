package guard

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

var errDown = errors.New("is down")

func isDown(err error) bool {
	return errors.Is(err, errDown) || errors.Is(err, context.DeadlineExceeded)
}

func TestDo(t *testing.T) {
	answer := errors.New("not found")
	limits := Limits{Try: time.Second, Total: 10 * time.Second, Tries: 3}
	for name, tt := range map[string]struct {
		results []error // of each try; the last one repeats
		calls   int
		want    error
	}{
		"works at once":                {[]error{nil}, 1, nil},
		"works later":                  {[]error{errDown, errDown, nil}, 3, nil},
		"gives up":                     {[]error{errDown}, 3, errDown},
		"an answer is not tried again": {[]error{answer}, 1, answer},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := New("x", 1, isDown, func(string, bool) {})
				calls := 0
				err := g.Do(t.Context(), limits, func(context.Context) error {
					calls++
					return tt.results[min(calls, len(tt.results))-1]
				})
				if calls != tt.calls || !errors.Is(err, tt.want) {
					t.Errorf("%d calls, error %v; want %d, %v", calls, err, tt.calls, tt.want)
				}
			})
		})
	}
}

func TestEachTryHasALimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := New("x", 1, isDown, func(string, bool) {})
		start, calls := time.Now(), 0
		err := g.Do(t.Context(), Limits{Try: time.Second, Total: 2500 * time.Millisecond, Tries: 5}, func(ctx context.Context) error {
			calls++
			<-ctx.Done()
			return ctx.Err()
		})
		if !errors.Is(err, context.DeadlineExceeded) || calls != 3 || time.Since(start) != 2500*time.Millisecond {
			t.Errorf("%d calls in %v, error %v", calls, time.Since(start), err)
		}
	})
}

func TestBreakerOpensAndCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var changes []bool
		g := New("x", 1, isDown, func(_ string, open bool) { changes = append(changes, open) })
		once := Limits{Try: time.Second, Total: time.Second, Tries: 1}
		fail := func(context.Context) error { return errDown }
		for range failuresToOpen {
			_ = g.Do(t.Context(), once, fail)
		}
		if err := g.Do(t.Context(), once, func(context.Context) error { t.Error("called"); return nil }); !isOpen(err) {
			t.Errorf("error %v, want an open breaker", err)
		}
		time.Sleep(openFor + time.Millisecond)
		if err := g.Do(t.Context(), once, func(context.Context) error { return nil }); err != nil {
			t.Error(err)
		}
		if n := len(changes); n == 0 || !changes[0] || changes[n-1] {
			t.Errorf("changes %v, want open first and closed last", changes)
		}
	})
}
