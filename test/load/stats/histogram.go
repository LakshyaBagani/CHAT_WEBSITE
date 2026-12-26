// Package stats counts and measures. Workers fill windows of ten seconds, and
// the controller merges the windows of all workers. Percentiles are only worked
// out after merging: an average of percentiles means nothing.
package stats

import (
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"sync/atomic"
	"time"
)

const (
	subBits = 5 // 32 steps for each power of two: at most 3% off
	steps   = 1 << subBits
	slots   = (40 - subBits) * steps
)

// Histogram counts values from 0 to about 6 days in microseconds. It is safe
// for concurrent use.
type Histogram struct {
	counts [slots]atomic.Uint32
	max    atomic.Int64
	sum    atomic.Int64
}

func slot(v int64) int {
	if v < steps {
		return int(max(v, 0))
	}
	exp := bits.Len64(uint64(v)) - subBits - 1
	return min((exp+1)<<subBits+int(v>>exp)-steps, slots-1)
}

// upper is the highest value of a slot.
func upper(i int) int64 {
	if i < steps {
		return int64(i)
	}
	exp := i>>subBits - 1
	return (int64(i&(steps-1)+steps)+1)<<exp - 1
}

// Add counts a value.
func (h *Histogram) Add(v int64) {
	h.counts[slot(v)].Add(1)
	h.sum.Add(v)
	for {
		m := h.max.Load()
		if v <= m || h.max.CompareAndSwap(m, v) {
			return
		}
	}
}

// Dist is a histogram that no longer changes. It can be merged and sent.
type Dist struct {
	Counts map[int]uint32 `json:"c"`
	Max    int64          `json:"m"`
	Sum    int64          `json:"s"`
}

// Dist copies the histogram.
func (h *Histogram) Dist() Dist {
	d := Dist{Counts: map[int]uint32{}, Max: h.max.Load(), Sum: h.sum.Load()}
	for i := range h.counts {
		if n := h.counts[i].Load(); n > 0 {
			d.Counts[i] = n
		}
	}
	return d
}

// Merge adds the counts of another one.
func (d *Dist) Merge(o Dist) {
	if d.Counts == nil {
		d.Counts = make(map[int]uint32, len(o.Counts))
	}
	for i, n := range o.Counts {
		d.Counts[i] += n
	}
	d.Max = max(d.Max, o.Max)
	d.Sum += o.Sum
}

// N is how many values there are.
func (d Dist) N() (n int64) {
	for _, c := range d.Counts {
		n += int64(c)
	}
	return n
}

// Quantile is the value that the part q of all values do not exceed. It is NaN
// without values.
func (d Dist) Quantile(q float64) float64 {
	n := d.N()
	if n == 0 {
		return math.NaN()
	}
	rank := int64(math.Ceil(q * float64(n)))
	var seen int64
	for i := range slots {
		if seen += int64(d.Counts[i]); seen >= max(rank, 1) {
			return float64(min(upper(i), d.Max))
		}
	}
	return float64(d.Max)
}

// Over is how many values are above a limit. Values in the same step as the
// limit count as not above.
func (d Dist) Over(limit int64) (n int64) {
	for i, c := range d.Counts {
		if i > slot(limit) {
			n += int64(c)
		}
	}
	return n
}

// Millis is a quantile of microseconds in milliseconds.
func (d Dist) Millis(q float64) float64 { return d.Quantile(q) / 1000 }

// Mean is the average, or NaN.
func (d Dist) Mean() float64 { return float64(d.Sum) / float64(d.N()) }

// Number is a float that is null in JSON when there is no value.
type Number float64

// MarshalJSON writes null for NaN.
func (n Number) MarshalJSON() ([]byte, error) {
	if f := float64(n); !math.IsNaN(f) && !math.IsInf(f, 0) {
		return json.Marshal(math.Round(f*1000) / 1000)
	}
	return []byte("null"), nil
}

// UnmarshalJSON reads null as NaN.
func (n *Number) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		*n = Number(math.NaN())
		return nil
	}
	var f float64
	if err := json.Unmarshal(b, &f); err != nil {
		return fmt.Errorf("stats: %w", err)
	}
	*n = Number(f)
	return nil
}

// Micros is a duration as a histogram counts it.
func Micros(d time.Duration) int64 { return d.Microseconds() }
