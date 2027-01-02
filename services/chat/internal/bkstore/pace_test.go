package bkstore

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metricstest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// A checkpoint takes as long as its size asks for, when it is written and when it is
// read again, and messages are saved meanwhile.
func TestACheckpointLeavesTheDiskToMessages(t *testing.T) {
	t.Run("written", func(t *testing.T) { slowCheckpoint(t, Options{CopyRate: 2 << 20}) })
	t.Run("written as the log grows", func(t *testing.T) { slowCheckpoint(t, Options{CopyRate: 2 << 20, CopyFollow: 1.25}) })
	t.Run("read again", func(t *testing.T) { slowCheckpoint(t, Options{CheckRate: 2 << 20}) })
}

func slowCheckpoint(t *testing.T, options Options) {
	f := newFake(1)
	options.CheckpointBytes, options.MoveBelow = 1<<40, 1
	o := newOwner(t, f, 1, options)
	id := userlog.UserID(uuid.New())
	o.claim(id)
	for range 40 {
		o.save(id, uuid.NewString(), strings.Repeat(uuid.NewString(), 1500), time.Now()) // 54 KB
	}
	done, began := make(chan error, 1), time.Now()
	go func() { done <- o.Checkpoint(t.Context()) }()
	slowest := time.Duration(0)
	for {
		select {
		case err := <-done:
			took := time.Since(began)
			t.Logf("%s, slowest message meanwhile %s", took, slowest)
			if err != nil {
				t.Fatal(err)
			}
			if o.o.Index == nil && took < 900*time.Millisecond { // 2.1 MB of contents move, at 2 MB a second; with an index they stay
				t.Errorf("the checkpoint was ready after %s", took)
			}
			if slowest > 300*time.Millisecond {
				t.Errorf("a message waited %s", slowest)
			}
			return
		default:
			at := time.Now()
			o.save(id, uuid.NewString(), "short", time.Now())
			slowest = max(slowest, time.Since(at))
		}
	}
}

// With CopyFollow 1.25 a checkpoint is written 1.25 times as fast as the log grows.
func TestACheckpointFollowsTheLog(t *testing.T) {
	const limit = 4_000_000
	type step struct {
		log     int64 // bytes a second
		seconds int
		written int64 // in the checkpoint after this step
	}
	for name, steps := range map[string][]step{
		"up and down":   {{1_600_000, 30, 60_000_000}, {3_000_000, 30, 172_500_000}, {900_000, 30, 206_250_000}},
		"nobody writes": {{0, 30, 30_000_000}},
		// It falls behind at the limit, goes on so until it is there again, and then needs only the least.
		"too fast": {{10_000_000, 30, 120_000_000}, {1_000_000, 60, 360_000_000}, {0, 30, 457_500_000}},
		// What it has written while nobody did is not written twice.
		"ahead": {{0, 30, 30_000_000}, {2_000_000, 30, 75_000_000}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				before := int64(123_456_789) // the log was there before the checkpoint
				r := &Range{o: Options{CopyRate: limit, CopyFollow: 1.25}.withDefaults()}
				w := &newLedger{r: r, ctx: ctx, t: &term{logBytes: before}, logAt: before, went: time.Now()}
				var written atomic.Int64
				go func() {
					for {
						w.bytes += frameBytes
						at := time.Now()
						if w.follow(frameBytes) != nil {
							return
						}
						written.Add(frameBytes)
						if took := time.Since(at); took < timeFor(frameBytes, limit) || took > timeFor(frameBytes, slowestCopy) {
							t.Errorf("an entry took %s", took)
						}
					}
				}()
				for _, s := range steps {
					for range s.seconds * 100 {
						time.Sleep(10 * time.Millisecond)
						r.mu.Lock()
						w.t.logBytes += s.log / 100
						r.mu.Unlock()
					}
					synctest.Wait()
					if got := written.Load(); got < s.written-2*frameBytes || got > s.written+2*frameBytes {
						t.Errorf("after %d seconds with %d bytes a second %d bytes are written, not %d", s.seconds, s.log, got, s.written)
					}
				}
				cancel()
			})
		})
	}
}

// While a checkpoint waits for the log to grow, it is also the one that notices that the
// log gets no answers any more. Otherwise it would wait for the least speed only.
func TestACheckpointThatFollowsNoticesAStuckLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r := &Range{o: Options{CopyFollow: 1.25}.withDefaults()}
		stuck := &term{ctx: ctx, cancel: cancel, moved: make(chan struct{}), wake: make(chan struct{}, 1), flying: []*record{{sent: time.Now()}}}
		r.term = stuck
		w := &newLedger{r: r, ctx: ctx, t: stuck, went: time.Now()}
		began := time.Now()
		var err error
		for err == nil {
			w.bytes += frameBytes
			err = w.follow(frameBytes)
		}
		if took := time.Since(began); took < r.o.AppendTimeout || took > r.o.AppendTimeout+time.Second || stuck.err == nil {
			t.Errorf("it ended after %s with %v, the term with %v", took, err, stuck.err)
		}
	})
}

// A checkpoint is ready after some time also when nobody writes.
func TestACheckpointEndsWhenNobodyWrites(t *testing.T) {
	o := newOwner(t, newFake(1), 1, Options{CheckpointBytes: 1 << 40, MoveBelow: 1, CopyFollow: 1.25})
	id := userlog.UserID(uuid.New())
	o.claim(id)
	for range 10 {
		o.save(id, uuid.NewString(), strings.Repeat(uuid.NewString(), 1500), time.Now()) // 54 KB
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	began := time.Now()
	if err := o.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); o.o.Index == nil && took < 400*time.Millisecond { // 540 KB of contents move; with an index they stay
		t.Errorf("it took only %s, so it did not look at the log", took)
	}
}

// With the ratio a large state is not written again after each small piece of the log.
func TestCheckpointsBecomeRareAsTheHistoryGrows(t *testing.T) {
	saved := func(ratio float64) (checkpoints float64) {
		f, reg := newFake(1), prometheus.NewRegistry()
		o := newOwner(t, f, 1, Options{Metrics: NewMetrics(reg, "s0"), Tick: time.Millisecond, CheckpointBytes: 20_000, CheckpointRatio: ratio, MoveBelow: .01})
		id := userlog.UserID(uuid.New())
		for range 1500 {
			o.save(id, uuid.NewString(), "short", time.Now())
		}
		for name, n := range metricstest.Read(t, reg) {
			if strings.Contains(name, "checkpoint_seconds") && strings.HasSuffix(name, " number") {
				checkpoints = n
			}
		}
		return checkpoints
	}
	always, rarely := saved(0), saved(1)
	t.Logf("%v checkpoints without the ratio, %v with it", always, rarely)
	if rarely == 0 || rarely*2 > always {
		t.Errorf("%v checkpoints with the ratio, %v without", rarely, always)
	}
}
