package worker

import (
	"context"
	"sync"
	"time"
)

// agenda is what people will do at a later moment. It has a limit: a run that is
// late must not fill the memory, or do everything at once later.
type agenda[T any] struct {
	limit int
	do    func(what T, at time.Time)

	mu     sync.Mutex
	items  []entry[T] // a heap: the earliest is the first
	closed bool
	wake   chan struct{}

	doing sync.Mutex // held while something is done
}

type entry[T any] struct {
	at   time.Time
	what T
}

func newAgenda[T any](limit int, do func(what T, at time.Time)) *agenda[T] {
	return &agenda[T]{limit: limit, do: do, wake: make(chan struct{}, 1)}
}

// add is false if there is no room. After close it does nothing: what was meant
// for later is not a loss when the run is over.
func (a *agenda[T]) add(at time.Time, what T) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return true
	}
	if len(a.items) >= a.limit {
		return false
	}
	a.items = append(a.items, entry[T]{at, what})
	i := len(a.items) - 1
	for i > 0 {
		up := (i - 1) / 2
		if !a.items[i].at.Before(a.items[up].at) {
			break
		}
		a.items[i], a.items[up] = a.items[up], a.items[i]
		i = up
	}
	if i == 0 {
		select {
		case a.wake <- struct{}{}:
		default:
		}
	}
	return true
}

// next takes what is due, or says how long to wait for it.
func (a *agenda[T]) next(now time.Time) (e entry[T], wait time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || len(a.items) == 0 {
		return e, time.Hour // add wakes it
	}
	if wait = a.items[0].at.Sub(now); wait > 0 {
		return e, wait
	}
	e = a.items[0]
	last := len(a.items) - 1
	a.items[0], a.items[last] = a.items[last], entry[T]{}
	a.items = a.items[:last]
	for i := 0; ; {
		least := i
		for down := 2*i + 1; down <= 2*i+2 && down < last; down++ {
			if a.items[down].at.Before(a.items[least].at) {
				least = down
			}
		}
		if least == i {
			return e, 0
		}
		a.items[i], a.items[least] = a.items[least], a.items[i]
		i = least
	}
}

// run does everything at its time, one after the other, until ctx ends.
func (a *agenda[T]) run(ctx context.Context) {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for ctx.Err() == nil {
		a.doing.Lock()
		e, wait := a.next(time.Now())
		if wait <= 0 {
			a.do(e.what, e.at)
		}
		a.doing.Unlock()
		if wait <= 0 {
			continue
		}
		timer.Reset(max(wait, time.Millisecond)) // several at once
		select {
		case <-ctx.Done():
		case <-a.wake:
		case <-timer.C:
		}
	}
}

// close forgets everything. After it, nothing is done any more.
func (a *agenda[T]) close() {
	a.mu.Lock()
	a.closed, a.items = true, nil
	a.mu.Unlock()
	a.doing.Lock() // what has just begun is over then
	defer a.doing.Unlock()
}
