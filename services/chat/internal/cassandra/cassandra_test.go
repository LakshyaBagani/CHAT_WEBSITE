package cassandra

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
)

func unmeasured(context.Context, string, string) func(error) { return func(error) {} }

// slots is what the metrics say.
type slots struct {
	used, limit float64
	waits       map[string]wait // by result
}

type wait struct {
	calls uint64
	total time.Duration
}

func readSlots(t *testing.T, reg *prometheus.Registry) slots {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	s := slots{waits: map[string]wait{}}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			switch f.GetName() {
			case "chat_cassandra_calls":
				s.used = m.GetGauge().GetValue()
			case "chat_cassandra_calls_limit":
				s.limit = m.GetGauge().GetValue()
			case "chat_cassandra_wait_seconds":
				h := m.GetHistogram()
				total := time.Duration(h.GetSampleSum() * float64(time.Second)).Round(time.Millisecond)
				s.waits[m.GetLabel()[0].GetValue()] = wait{h.GetSampleCount(), total}
			}
		}
	}
	return s
}

// The time that a call waits for its turn must not look like a slow Cassandra.
func TestCallsWaitForASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewRegistry()
		var mu sync.Mutex
		var measured []time.Duration
		s := newStore(nil, 2, func(context.Context, string, string) func(error) {
			start := time.Now()
			return func(error) {
				mu.Lock()
				defer mu.Unlock()
				measured = append(measured, time.Since(start))
			}
		}, metrics.New(reg))
		run := func(within, takes time.Duration) error {
			return s.once(t.Context(), "test", within, func(ctx context.Context) error {
				select {
				case <-time.After(takes):
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}

		var wg sync.WaitGroup
		errs := make([]error, 4)
		for i, call := range []struct{ within, takes time.Duration }{
			{time.Second, 300 * time.Millisecond},
			{time.Second, 300 * time.Millisecond},
			{time.Second, 300 * time.Millisecond},            // waits 300 ms
			{200 * time.Millisecond, 300 * time.Millisecond}, // gives up before a slot is free
		} {
			time.Sleep(time.Microsecond) // one after the other
			wg.Go(func() { errs[i] = run(call.within, call.takes) })
		}
		synctest.Wait()
		if now := readSlots(t, reg); now.used != 2 || now.limit != 2 {
			t.Errorf("%v of %v slots are in use, want 2 of 2", now.used, now.limit)
		}
		wg.Wait()

		if err := errors.Join(errs[:3]...); err != nil || !errors.Is(errs[3], context.DeadlineExceeded) {
			t.Errorf("errors %v; want only the last call to fail", errs)
		}
		end := readSlots(t, reg)
		if got := end.waits[metrics.SlotFree]; got != (wait{3, 300 * time.Millisecond}) {
			t.Errorf("calls that got a slot: %+v, want 3 after 300ms in total", got)
		}
		if got := end.waits[metrics.SlotNone]; got != (wait{1, 200 * time.Millisecond}) {
			t.Errorf("calls that gave up: %+v, want 1 after 200ms", got)
		}
		if end.used != 0 {
			t.Errorf("%v slots are still in use", end.used)
		}
		for _, took := range measured {
			if took != 300*time.Millisecond {
				t.Errorf("a call was measured with %v, want 300ms without its wait", took)
			}
		}
		if len(measured) != 3 {
			t.Errorf("%d calls were measured, want the 3 that ran", len(measured))
		}
	})
}
