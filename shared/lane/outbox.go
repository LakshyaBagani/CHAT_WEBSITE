package lane

import (
	"context"
	"sync"
	"time"
)

const (
	maxWaiting = 1024     // items in an outbox
	fullBatch  = 64 << 10 // bytes that do not wait for more
	maxBatch   = 4 * fullBatch
)

// outbox collects what goes to the other server. Each item says how long it may
// wait, and the first one whose time is up takes all the others along.
type outbox[T any] struct {
	places chan struct{} // one for each item in the box
	wake   chan struct{} // the reader must look again

	mu    sync.Mutex
	items []item[T]
	bytes int
	due   time.Time // of the most urgent item
}

type item[T any] struct {
	what T
	size int
}

func newOutbox[T any]() *outbox[T] {
	return &outbox[T]{places: make(chan struct{}, maxWaiting), wake: make(chan struct{}, 1)}
}

// add puts something into the box. While the box is full it waits, until ctx ends
// or gone is closed; then it returns false.
func (o *outbox[T]) add(ctx context.Context, gone <-chan struct{}, what T, size int, wait time.Duration) bool {
	select {
	case o.places <- struct{}{}:
	case <-ctx.Done():
		return false
	case <-gone:
		return false
	}
	o.mu.Lock()
	due := time.Now().Add(wait)
	look := len(o.items) == 0 || due.Before(o.due)
	if look {
		o.due = due
	}
	full := o.bytes >= fullBatch
	o.items, o.bytes = append(o.items, item[T]{what, size}), o.bytes+size
	look = look || !full && o.bytes >= fullBatch
	o.mu.Unlock()
	if look {
		select {
		case o.wake <- struct{}{}:
		default: // it will look anyway
		}
	}
	return true
}

// remove takes out the items that match. It is for a caller who has given up.
func (o *outbox[T]) remove(match func(T) bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	kept := o.items[:0]
	for _, i := range o.items {
		if match(i.what) {
			o.bytes -= i.size
			<-o.places
			continue
		}
		kept = append(kept, i)
	}
	clear(o.items[len(kept):])
	o.items = kept
}

// next waits until something must go, and returns it together with everything else
// that fits. After last is closed nothing waits any more, and ok is false when the
// box is empty. Only one goroutine may call it.
func (o *outbox[T]) next(ctx context.Context, last <-chan struct{}) (batch []T, ok bool) {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	ending := false
	for {
		batch, wait := o.take(ending)
		switch {
		case len(batch) > 0:
			return batch, true
		case ending:
			return nil, false
		}
		timer.Reset(wait)
		select {
		case <-o.wake:
		case <-timer.C:
		case <-last:
			ending = true
		case <-ctx.Done():
			return nil, false
		}
	}
}

// take returns what goes now, or how long there is nothing to do.
func (o *outbox[T]) take(all bool) (batch []T, wait time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.items) == 0 {
		return nil, time.Hour
	}
	if wait = time.Until(o.due); wait > 0 && o.bytes < fullBatch && !all {
		return nil, wait
	}
	n, bytes := 0, 0
	for ; n < len(o.items) && (n == 0 || bytes+o.items[n].size <= maxBatch); n++ {
		bytes += o.items[n].size
		batch = append(batch, o.items[n].what)
		<-o.places
	}
	rest := copy(o.items, o.items[n:])
	clear(o.items[rest:])
	o.items, o.bytes = o.items[:rest], o.bytes-bytes
	return batch, 0 // the rest keeps the time of the box, which is not later than its own
}
