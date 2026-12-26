package worker

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// track is the list of stages with their times.
type track struct {
	mu      sync.Mutex
	parts   []*part
	changed chan struct{} // closed at every change
	over    bool
}

type part struct {
	Command

	until time.Time // its end, or earlier if another stage has cut it off
}

func newTrack() *track { return &track{changed: make(chan struct{})} }

func (t *track) change() {
	close(t.changed)
	t.changed = make(chan struct{})
}

// add appends stages. One that starts before the last ones are over replaces
// them from then on.
func (t *track) add(commands []Command) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.over {
		return errors.New("the run has ended")
	}
	for _, c := range commands {
		if n := len(t.parts); n > 0 && t.parts[n-1].Index >= c.Index {
			known := false
			for _, p := range t.parts {
				known = known || p.Index == c.Index && p.Start.Equal(c.Start)
			}
			if known { // the same command again
				continue
			}
		}
		for n := len(t.parts); n > 0; n = len(t.parts) {
			last := t.parts[n-1]
			if last.Start.Before(c.Start) {
				if last.until.After(c.Start) {
					last.until = c.Start
				}
				break
			}
			t.parts = t.parts[:n-1]
		}
		t.parts = append(t.parts, &part{c, c.Start.Add(c.Stage.Length())})
	}
	t.change()
	return nil
}

// end stops all writing at once.
func (t *track) end() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.over {
		t.over = true
		t.change()
	}
}

func (t *track) ended() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.over
}

// Level is the load at a time. After the last stage it stays as it was at its
// end.
func (t *track) Level(at time.Time) plan.Level {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.parts) - 1; i >= 0; i-- {
		if p := t.parts[i]; !at.Before(p.Start) {
			if at.After(p.until) {
				at = p.until
			}
			return p.Stage.At(p.Before, at.Sub(p.Start))
		}
	}
	return plan.Level{}
}

// drill is the drill at a time, and since when.
func (t *track) drill(at time.Time) (plan.Drill, *part) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.parts) - 1; i >= 0; i-- {
		if p := t.parts[i]; !at.Before(p.Start) {
			if at.After(p.until) {
				return plan.NoDrill, p
			}
			return p.Stage.Drill, p
		}
	}
	return plan.NoDrill, nil
}

// get waits for a stage. It is nil when the run has ended.
func (t *track) get(ctx context.Context, i int) *part {
	for {
		t.mu.Lock()
		changed, over := t.changed, t.over
		var p *part
		if i < len(t.parts) {
			p = t.parts[i]
		}
		t.mu.Unlock()
		switch {
		case over:
			return nil
		case p != nil:
			return p
		}
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		}
	}
}

// outcome of waiting for a moment in a stage.
type outcome int

const (
	now      outcome = iota // the moment has come
	past                    // the stage is over before it
	replaced                // another stage has taken this place
)

// wait sleeps until a moment of stage i.
func (t *track) wait(ctx context.Context, i int, p *part, due time.Time) outcome {
	for {
		t.mu.Lock()
		changed := t.changed
		same, cut := !t.over && i < len(t.parts) && t.parts[i] == p, !due.Before(p.until)
		t.mu.Unlock()
		if !same {
			return replaced
		}
		if cut {
			return past
		}
		left := time.Until(due)
		if left <= 0 {
			return now
		}
		timer := time.NewTimer(max(left, time.Millisecond)) // several at once, and never early
		select {
		case <-ctx.Done():
			timer.Stop()
			return replaced
		case <-changed:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// Number is the first message number that belongs to a stage, if base messages
// were planned before it. Sums of many stages are not exact, so it rounds.
func Number(base float64) uint64 { return uint64(max(math.Ceil(math.Round(base*1e6)/1e6), 0)) }

// events calls f for each message of the plan, at its time. A message number
// has the same time and the same place in every worker.
func (t *track) events(ctx context.Context, f func(n uint64, due time.Time, p *part)) {
	for i := 0; ; i++ {
		p := t.get(ctx, i)
		if p == nil {
			return
		}
		end := Number(p.Base + p.Stage.Sent(p.Before, p.Stage.Length()))
	stage:
		for n := Number(p.Base); n < end; n++ {
			after, ok := p.Stage.When(p.Before, max(float64(n)-p.Base, 0))
			if !ok { // the last one, because of the rounding
				after = p.Stage.Length() - 1
			}
			due := p.Start.Add(after)
			switch t.wait(ctx, i, p, due) {
			case now:
				f(n, due, p)
			case past:
				break stage
			case replaced:
				if ctx.Err() != nil {
					return
				}
				i--
				break stage
			}
		}
	}
}
