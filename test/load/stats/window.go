package stats

import (
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Width is the length of a window.
const Width = 10 * time.Second

// Window is what happened in ten seconds. Counts and times belong to the window
// in which something began: a message that is written at 9.9 s and confirmed at
// 10.4 s counts for the first window.
type Window struct {
	Index  int              `json:"i"` // since the start of the run
	Counts map[string]int64 `json:"n,omitempty"`
	Times  map[string]Dist  `json:"t,omitempty"`
	Gauges map[string]int64 `json:"g,omitempty"` // at the end of the window
}

// Merge adds what another worker has seen in the same window.
func (w *Window) Merge(o Window) {
	if w.Counts == nil {
		w.Counts, w.Times, w.Gauges = map[string]int64{}, map[string]Dist{}, map[string]int64{}
	}
	w.Index = o.Index
	for k, v := range o.Counts {
		w.Counts[k] += v
	}
	for k, v := range o.Gauges {
		w.Gauges[k] += v
	}
	for k, v := range o.Times {
		d := w.Times[k]
		d.Merge(v)
		w.Times[k] = d
	}
}

// open is a window that still changes.
type open struct {
	index  int
	counts sync.Map // string to *atomic.Int64
	times  sync.Map // string to *Histogram
	gauges map[string]int64
}

func (o *open) close() Window {
	w := Window{Index: o.index, Counts: map[string]int64{}, Times: map[string]Dist{}, Gauges: o.gauges}
	o.counts.Range(func(k, v any) bool { w.Counts[k.(string)] = v.(*atomic.Int64).Load(); return true })
	o.times.Range(func(k, v any) bool { w.Times[k.(string)] = v.(*Histogram).Dist(); return true })
	return w
}

// Settle is how long after its end a window can still change. It is longer than
// the time that a first try of a message has.
const Settle = 4 * time.Second

// Recorder keeps the windows of one worker. It is safe for concurrent use. What
// comes for a window that is already closed goes into the oldest open one, and
// is counted as "late".
type Recorder struct {
	start time.Time

	mu     sync.RWMutex
	open   []*open // the oldest first
	closed []Window
}

// NewRecorder starts with the first window at start.
func NewRecorder(start time.Time) *Recorder {
	return &Recorder{start: start, open: []*open{{}}}
}

// hold finds the window of t and keeps the lock, so that the window cannot be
// closed while something is written into it. The caller must unlock r.mu for
// reading.
func (r *Recorder) hold(t time.Time) *open {
	i := max(int(t.Sub(r.start)/Width), 0)
	for {
		r.mu.RLock()
		switch first := r.open[0].index; {
		case i < first:
			count(&r.open[0].counts, "late", 1)
			return r.open[0]
		case i < first+len(r.open):
			return r.open[i-first]
		}
		r.mu.RUnlock()
		r.grow(i)
	}
}

// grow opens the windows up to an index.
func (r *Recorder) grow(index int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for last := r.open[len(r.open)-1].index; last < index; last++ {
		r.open = append(r.open, &open{index: last + 1})
	}
}

func count(m *sync.Map, name string, n int64) {
	v, ok := m.Load(name)
	if !ok {
		v, _ = m.LoadOrStore(name, &atomic.Int64{})
	}
	v.(*atomic.Int64).Add(n)
}

// Count adds n to a counter in the window of t.
func (r *Recorder) Count(t time.Time, name string, n int64) {
	o := r.hold(t)
	defer r.mu.RUnlock()
	count(&o.counts, name, n)
}

// Value adds a value to a distribution in the window of t.
func (r *Recorder) Value(t time.Time, name string, v int64) {
	m := &r.hold(t).times
	defer r.mu.RUnlock()
	h, ok := m.Load(name)
	if !ok {
		h, _ = m.LoadOrStore(name, &Histogram{})
	}
	h.(*Histogram).Add(v)
}

// Time measures from began to now, in the window of began.
func (r *Recorder) Time(name string, began, now time.Time) {
	r.Value(began, name, Micros(now.Sub(began)))
}

// Tick closes the windows that have settled. gauges is asked for the state at
// the end of each window, as soon as it is over. Call it about once a second,
// always from the same goroutine.
func (r *Recorder) Tick(now time.Time, gauges func() map[string]int64) {
	r.hold(now) // so that there is a window also when nothing happens
	r.mu.RUnlock()
	var state map[string]int64
	if r.over(now) {
		// Without the lock: gauges waits for locks of others, who may be waiting
		// here to count something.
		state = gauges()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range r.open {
		if state != nil && o.gauges == nil && !now.Before(r.end(o)) {
			o.gauges = maps.Clone(state)
		}
	}
	for len(r.open) > 1 && !now.Before(r.end(r.open[0]).Add(Settle)) {
		r.closed = append(r.closed, r.open[0].close())
		r.open = r.open[1:]
	}
}

func (r *Recorder) end(o *open) time.Time {
	return r.start.Add(time.Duration(o.index+1) * Width)
}

// over reports whether a window has ended whose state is not known yet.
func (r *Recorder) over(now time.Time) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.ContainsFunc(r.open, func(o *open) bool { return o.gauges == nil && !now.Before(r.end(o)) })
}

// End closes all windows, also the one that is not over yet.
func (r *Recorder) End(gauges func() map[string]int64) {
	state := gauges()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range r.open {
		if o.gauges == nil {
			o.gauges = state
		}
		r.closed = append(r.closed, o.close())
	}
	r.open = []*open{{index: r.open[len(r.open)-1].index + 1}}
}

// Since returns the closed windows from an index on.
func (r *Recorder) Since(index int) []Window {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.closed) == 0 || index > r.closed[len(r.closed)-1].Index {
		return nil
	}
	return append([]Window(nil), r.closed[max(index-r.closed[0].Index, 0):]...)
}
