package events

import "sync"

// lanes run work with the same key in order, and other work at the same time. A
// key has a goroutine only while it has work, so a user whose phone cannot be
// reached holds up nobody else. The caller limits how much work there is.
type lanes struct {
	wg sync.WaitGroup

	mu      sync.Mutex
	waiting map[string][]func() // has the key while its goroutine runs
}

func newLanes() *lanes { return &lanes{waiting: map[string][]func(){}} }

func (l *lanes) add(key string, work func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	queue, running := l.waiting[key]
	l.waiting[key] = append(queue, work)
	if !running {
		l.wg.Go(func() { l.run(key) })
	}
}

func (l *lanes) run(key string) {
	for {
		work := l.next(key)
		if work == nil {
			return
		}
		work()
	}
}

// next takes the oldest work, or ends the lane.
func (l *lanes) next(key string) func() {
	l.mu.Lock()
	defer l.mu.Unlock()
	queue := l.waiting[key]
	if len(queue) == 0 {
		delete(l.waiting, key)
		return nil
	}
	work := queue[0]
	queue[0] = nil
	l.waiting[key] = queue[1:]
	return work
}

// wait returns when all work is done. Call it after the last add.
func (l *lanes) wait() { l.wg.Wait() }
