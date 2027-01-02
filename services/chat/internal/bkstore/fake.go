package bkstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"
)

var errLost = errors.New("fake: the answer got lost")

// fate is what a fake call does.
type fate int

const (
	works      fate = iota
	failsFirst      // nothing happens, and an error
	failsAfter      // it happens, and an error
)

// fake is BookKeeper and ZooKeeper in memory. Like them it fences ledgers, and
// entries without an answer are there afterwards or not.
type fake struct {
	mu      sync.Mutex
	rnd     *rand.Rand
	fates   func(rnd *rand.Rand, operation string) fate // nil: all works
	delay   time.Duration                               // at most, until an entry is saved
	ledgers map[LedgerID]*fakeLedger
	nodes   map[string]fakeNode
	next    LedgerID
	deleted []LedgerID
}

type fakeLedger struct {
	labels  map[string]string
	entries [][]byte
	flying  [][]byte // sent, not saved
	sealed  bool
	writer  *fakeAppender
}

type fakeNode struct {
	data    []byte
	version int32
}

// NewFake returns BookKeeper and ZooKeeper in memory for the tests of other
// packages. An entry takes up to delay. When fails says so, a call or a stream
// fails, before or after it did its work.
func NewFake(seed uint64, delay time.Duration, fails func() bool) Ledgers {
	f := newFake(seed)
	f.delay = delay
	f.fates = func(rnd *rand.Rand, _ string) fate {
		if !fails() {
			return works
		}
		return failsFirst + fate(rnd.IntN(2))
	}
	return f
}

func newFake(seed uint64) *fake {
	return &fake{rnd: rand.New(rand.NewPCG(seed, 7)), ledgers: map[LedgerID]*fakeLedger{}, nodes: map[string]fakeNode{}}
}

func (f *fake) do(ctx context.Context, operation string, step func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	what := works
	if f.fates != nil {
		what = f.fates(f.rnd, operation)
	}
	if what == failsFirst {
		return fmt.Errorf("%s: %w", operation, errLost)
	}
	if err := step(); err != nil {
		return err
	}
	if what == failsAfter {
		return fmt.Errorf("%s: %w", operation, errLost)
	}
	return nil
}

func (f *fake) Create(ctx context.Context, labels map[string]string) (id LedgerID, err error) {
	err = f.do(ctx, "create", func() error {
		id = f.next
		f.next++
		f.ledgers[id] = &fakeLedger{labels: maps.Clone(labels)}
		return nil
	})
	return id, err
}

type fakeAppender struct {
	f       *fake
	ctx     context.Context
	l       *fakeLedger
	answers chan struct{}
	saved   int64 // guarded by the mutex of the fake, as the next
	told    int64
	err     error
}

func (f *fake) Append(ctx context.Context, l LedgerID) (a Appender, err error) {
	err = f.do(ctx, "open_append", func() error {
		ledger := f.ledgers[l]
		if ledger == nil {
			return ErrNotThere
		}
		w := &fakeAppender{f: f, ctx: ctx, l: ledger, answers: make(chan struct{}, 1), saved: -1, told: -1}
		ledger.writer, a = w, w
		return nil
	})
	return a, err
}

func (a *fakeAppender) stop(err error) {
	if a.err == nil {
		a.err = err
	}
	a.tell()
}

func (a *fakeAppender) tell() {
	select {
	case a.answers <- struct{}{}:
	default:
	}
}

func (a *fakeAppender) Send(entries [][]byte) error {
	a.f.mu.Lock()
	defer a.f.mu.Unlock()
	if a.err != nil || a.ctx.Err() != nil {
		return nil // Recv has the reason
	}
	if a.l.sealed {
		a.stop(ErrFenced)
		return nil
	}
	if a.f.fates != nil {
		switch a.f.fates(a.f.rnd, "append") {
		case failsFirst:
			a.stop(errLost)
			return nil
		case failsAfter: // some are saved, and nobody hears of it
			a.l.flying = append(a.l.flying, entries...)
			a.stop(errLost)
			return nil
		}
	}
	a.l.flying = append(a.l.flying, entries...)
	if a.f.delay == 0 {
		a.save(len(a.l.flying))
		return nil
	}
	time.AfterFunc(time.Duration(a.f.rnd.Int64N(int64(a.f.delay))), func() {
		a.f.mu.Lock()
		defer a.f.mu.Unlock()
		a.save(1 + a.f.rnd.IntN(len(a.l.flying)+1))
	})
	return nil
}

// save saves the first entries that are on their way.
func (a *fakeAppender) save(n int) {
	n = min(n, len(a.l.flying))
	if a.err != nil || a.l.sealed || n == 0 {
		return
	}
	a.l.entries = append(a.l.entries, a.l.flying[:n]...)
	a.l.flying = a.l.flying[n:]
	a.saved = int64(len(a.l.entries)) - 1
	a.tell()
	if len(a.l.flying) > 0 {
		time.AfterFunc(a.f.delay, func() {
			a.f.mu.Lock()
			defer a.f.mu.Unlock()
			a.save(len(a.l.flying))
		})
	}
}

func (a *fakeAppender) Recv() (int64, error) {
	for {
		a.f.mu.Lock()
		if a.saved > a.told {
			a.told = a.saved
			a.f.mu.Unlock()
			return a.told, nil
		}
		err := a.err
		a.f.mu.Unlock()
		if err != nil {
			return 0, err
		}
		select {
		case <-a.answers:
		case <-a.ctx.Done():
			return 0, a.ctx.Err()
		}
	}
}

// seal ends a ledger. Of the entries without an answer some stay. As with BookKeeper,
// only an answer tells the writer: one that sends nothing never hears of it.
func (f *fake) seal(l *fakeLedger) {
	if l.sealed {
		return
	}
	waits := len(l.flying) > 0
	l.entries = append(l.entries, l.flying[:f.rnd.IntN(len(l.flying)+1)]...)
	l.flying, l.sealed = nil, true
	if l.writer != nil && waits {
		l.writer.stop(ErrFenced)
	}
}

func (f *fake) Seal(ctx context.Context, l LedgerID) error {
	return f.do(ctx, "seal", func() error {
		if f.ledgers[l] == nil {
			return ErrNotThere
		}
		f.seal(f.ledgers[l])
		return nil
	})
}

func (f *fake) Recover(ctx context.Context, l LedgerID) (last, size int64, err error) {
	err = f.do(ctx, "recover", func() error {
		ledger := f.ledgers[l]
		if ledger == nil {
			return ErrNotThere
		}
		f.seal(ledger)
		last = int64(len(ledger.entries)) - 1
		for _, e := range ledger.entries {
			size += int64(len(e))
		}
		return nil
	})
	return last, size, err
}

func (f *fake) Read(ctx context.Context, l LedgerID, last int64, each func(int64, []byte) error) error {
	var entries [][]byte
	err := f.do(ctx, "read", func() error {
		if f.ledgers[l] == nil {
			return ErrNotThere
		}
		entries = f.ledgers[l].entries[:last+1]
		return nil
	})
	if err != nil {
		return err
	}
	for i, e := range entries {
		if err := each(int64(i), slices.Clone(e)); err != nil {
			return err
		}
	}
	return nil
}

func (f *fake) Fetch(ctx context.Context, l LedgerID, entries []int64) (data [][]byte, err error) {
	err = f.do(ctx, "fetch", func() error {
		if f.ledgers[l] == nil {
			return ErrNotThere
		}
		for _, e := range entries {
			if e >= int64(len(f.ledgers[l].entries)) {
				return fmt.Errorf("entry %d of ledger %d is not saved", e, l)
			}
			data = append(data, slices.Clone(f.ledgers[l].entries[e]))
		}
		return nil
	})
	return data, err
}

func (f *fake) Delete(ctx context.Context, l LedgerID) error {
	return f.do(ctx, "delete", func() error {
		if ledger := f.ledgers[l]; ledger != nil {
			f.seal(ledger)
			delete(f.ledgers, l)
			f.deleted = append(f.deleted, l)
		}
		return nil
	})
}

func (f *fake) List(ctx context.Context, labels map[string]string) (list []LedgerInfo, err error) {
	err = f.do(ctx, "list", func() error {
		for id, l := range f.ledgers {
			match := true
			for k, v := range labels {
				match = match && l.labels[k] == v
			}
			if match {
				list = append(list, LedgerInfo{ID: id, Labels: maps.Clone(l.labels), Sealed: l.sealed})
			}
		}
		return nil
	})
	return list, err
}

func (f *fake) Node(ctx context.Context, path string) (data []byte, version int32, err error) {
	err = f.do(ctx, "node", func() error {
		n, ok := f.nodes[path]
		if !ok {
			return ErrNotThere
		}
		data, version = slices.Clone(n.data), n.version
		return nil
	})
	return data, version, err
}

func (f *fake) PutNode(ctx context.Context, path string, data []byte, version int32) (next int32, err error) {
	err = f.do(ctx, "put_node", func() error {
		n, ok := f.nodes[path]
		if !ok {
			n.version = -1
		}
		if n.version != version {
			return ErrFenced
		}
		next = version + 1
		f.nodes[path] = fakeNode{slices.Clone(data), next}
		return nil
	})
	return next, err
}

// bytes is what all ledgers have.
func (f *fake) bytes() (n int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, l := range f.ledgers {
		for _, e := range l.entries {
			n += int64(len(e))
		}
	}
	return n
}

var _ Ledgers = (*fake)(nil)

// NewFakeIndex opens an index for a test whose clock is not the real one: it has nothing
// that wakes up now and then.
func NewFakeIndex(dir string, sizes IndexSizes) (*Index, error) {
	o := &pebble.Options{Logger: indexLog{slog.New(slog.DiscardHandler)}}
	o.Experimental.CompactionScheduler = pebble.NewConcurrencyLimitSchedulerWithNoPeriodicGrantingForTest()
	return openIndex(dir, sizes, o)
}
