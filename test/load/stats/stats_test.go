package stats

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQuantiles(t *testing.T) {
	var a, b Histogram
	values := make([]int64, 0, 200_000)
	for i := range 200_000 {
		v := int64(math.Exp(rand.Float64() * 18)) // up to about a minute
		values = append(values, v)
		if i%2 == 0 {
			a.Add(v)
		} else {
			b.Add(v)
		}
	}
	slices.Sort(values)
	d := a.Dist()
	d.Merge(b.Dist())
	if d.N() != 200_000 || d.Max != values[len(values)-1] {
		t.Fatalf("%d values up to %d", d.N(), d.Max)
	}
	for _, q := range []float64{0.001, 0.5, 0.95, 0.99, 0.999, 1} {
		want := float64(values[int(math.Ceil(q*200_000))-1])
		if got := d.Quantile(q); got < want || got > want*1.035+1 {
			t.Errorf("quantile %v is %.0f, want %.0f", q, got, want)
		}
	}
	if !math.IsNaN(Dist{}.Quantile(0.99)) {
		t.Error("a quantile of nothing")
	}
	if d.Over(math.MaxInt32) != 0 || d.Over(0) == 0 {
		t.Error("Over is wrong")
	}
}

func TestSlots(t *testing.T) {
	for _, v := range []int64{0, 1, 31, 32, 33, 63, 64, 1000, 1 << 20, 1<<38 + 5} {
		i := slot(v)
		if upper(i) < v || i > 0 && upper(i-1) >= v {
			t.Errorf("%d is in slot %d, up to %d", v, i, upper(i))
		}
	}
	if slot(math.MaxInt64) != slots-1 || slot(-5) != 0 {
		t.Error("extreme values have no slot")
	}
}

func TestWindows(t *testing.T) {
	start := time.Unix(1000, 0)
	at := func(s float64) time.Time { return start.Add(time.Duration(s * float64(time.Second))) }
	online := int64(0)
	r := NewRecorder(start)
	tick := func(s float64) {
		r.Tick(at(s), func() map[string]int64 { return map[string]int64{"online": online} })
	}
	r.Count(at(1), "sent", 1)
	online = 5
	tick(9.9)
	online = 7
	tick(10.1)
	online = 9
	r.Time("ack", at(9.8), at(12)) // still belongs to the first window
	r.Count(at(12), "sent", 2)
	tick(13.9)
	if r.Since(0) != nil {
		t.Fatal("a window is closed although it can change")
	}
	tick(14.1)
	got := r.Since(0)
	if len(got) != 1 || got[0].Counts["sent"] != 1 || got[0].Gauges["online"] != 7 || got[0].Times["ack"].N() != 1 {
		t.Fatalf("the first window is %+v", got)
	}
	r.Count(at(3), "sent", 1) // too late
	tick(44.1)
	got = r.Since(1)
	if len(got) != 3 || got[0].Counts["sent"] != 3 || got[0].Counts["late"] != 1 || got[1].Index != 2 || got[2].Gauges["online"] != 9 {
		t.Errorf("the next windows are %+v", got)
	}
	if r.Since(4) != nil {
		t.Error("a window of the future")
	}

	body, err := json.Marshal(got[0])
	if err != nil {
		t.Fatal(err)
	}
	var back, sum Window
	if err := json.Unmarshal(body, &back); err != nil {
		t.Fatal(err)
	}
	sum.Merge(back)
	sum.Merge(back)
	if sum.Counts["sent"] != 6 || sum.Gauges["online"] != 18 || sum.Index != 1 {
		t.Errorf("two workers together: %+v", sum)
	}
}

// Many write while windows are closed all the time. Nothing may get lost, also
// not what comes just when its window closes.
func TestConcurrentUse(t *testing.T) {
	const writers, each = 8, 20_000
	start := time.Now()
	r := NewRecorder(start)
	none := func() map[string]int64 { return nil }
	var now atomic.Int64 // seconds
	var g sync.WaitGroup
	for range writers {
		g.Go(func() {
			for i := range each {
				// The window that closes next.
				at := start.Add(time.Duration(now.Load())*time.Second - Settle - time.Millisecond)
				r.Count(at, "n", 1)
				r.Value(at, "v", int64(i))
			}
		})
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		g.Wait()
	}()
	for open := true; open; {
		select {
		case <-ended:
			open = false
		default:
			r.Tick(start.Add(time.Duration(now.Add(1))*time.Second), none)
		}
	}
	r.End(none)
	var n, v int64
	for _, w := range r.Since(0) {
		n += w.Counts["n"]
		v += w.Times["v"].N()
	}
	if n != writers*each || v != writers*each {
		t.Errorf("%d counted and %d measured, want %d", n, v, writers*each)
	}
}

func TestNumber(t *testing.T) {
	body, err := json.Marshal([]Number{Number(math.NaN()), 1.23456})
	if err != nil || string(body) != "[null,1.235]" {
		t.Errorf("%s %v", body, err)
	}
	var back []Number
	if err := json.Unmarshal(body, &back); err != nil || !math.IsNaN(float64(back[0])) {
		t.Errorf("%v %v", back, err)
	}
}

// The state is asked from somebody who also counts, and has a lock of its own.
func TestGaugesMayWaitForThoseWhoCount(t *testing.T) {
	start := time.Now()
	r := NewRecorder(start)
	var mu sync.Mutex
	gauges := func() map[string]int64 {
		done := make(chan struct{})
		mu.Lock()
		go func() {
			defer close(done)
			r.Count(start, "sent", 1)
			mu.Unlock()
		}()
		mu.Lock() // only free after the count
		mu.Unlock()
		<-done
		return map[string]int64{"online": 1}
	}
	r.Tick(start.Add(Width+Settle), gauges)
	r.End(gauges)
	if got := r.Since(0); len(got) != 2 || got[0].Counts["sent"] != 1 || got[0].Gauges["online"] != 1 {
		t.Errorf("got %+v", got)
	}
}
