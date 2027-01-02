package bkstore

import (
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
)

// indexed puts the rows on disk when BK_TEST_INDEX is set, so that every test here
// can run in both modes. The index is a new and empty one, as after a lost disk.
func indexed(t *testing.T, o Options) Options {
	t.Helper()
	if o.Index != nil || os.Getenv("BK_TEST_INDEX") == "" {
		return o
	}
	x, err := OpenIndex(t.TempDir(), IndexSizes{Cache: 1 << 20, Table: 1 << 20}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := x.Close(); err != nil {
			t.Error(err)
		}
	})
	o.Index = x
	return o
}

func newRange(t *testing.T, l Ledgers, o Options) *Range {
	t.Helper()
	o.Namespace, o.Name = "test", "s0"
	r := New(l, indexed(t, o))
	t.Cleanup(r.Close)
	return r
}

func TestRangeKeepsTheContractOfTheStore(t *testing.T) {
	for name, o := range map[string]Options{
		"grouped": {},
		"single":  {SingleChanges: true},
		// Checkpoints all the time, no cache, and small queues.
		"busy":  {Tick: time.Millisecond, RotateBytes: 2000, CheckpointBytes: 5000, CacheBytes: 1, QueueChanges: 4, InFlight: 2, MoveBelow: .9},
		"paced": {Tick: time.Millisecond, RotateBytes: 2000, CheckpointBytes: 5000, CheckpointRatio: 1, CopyRate: 2_000_000, MoveBelow: .9},
		// As deploy/aws has it.
		"following": {Tick: time.Millisecond, RotateBytes: 2000, CheckpointBytes: 5000, CheckpointRatio: 1, CopyRate: 2_000_000, CopyFollow: 1.25, MoveBelow: .9},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(1)
			f.delay = 200 * time.Microsecond
			storetest.Run(t, newRange(t, f, o))
		})
	}
}
