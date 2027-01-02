package worker

import (
	"context"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// Planned is a message of a plan. Whether it was ever sent is not said.
type Planned struct {
	fleet.Message

	Number uint64
	Stage  int
	Due    time.Duration // since the start
}

// walk calls f for each message of the plan at its time, also for those of the other
// workers.
func (p *play) walk(ctx context.Context, f func(n uint64, m fleet.Message, due time.Time, at *part)) {
	if p.setup.Talk == nil {
		p.track.events(ctx, func(n uint64, due time.Time, at *part) { f(n, p.message(n, due, at), due, at) })
		return
	}
	p.moments(ctx, func(n uint64, due time.Time, at *part, pair int64) {
		m := probe(max(pair, 0))
		if pair < 0 {
			m = p.planned(n, due, at)
		}
		f(n, m, due, at)
	})
}

// Rehearse goes through a whole plan as a worker of this setup does, but without
// waiting, and calls f for each message. Nobody connects and nothing is sent.
func Rehearse(ctx context.Context, s Setup, t plan.Timeline, f func(Planned)) error {
	start := time.Now().Add(-t.Length() - time.Hour) // so the time of every message has come
	p := &play{setup: s, start: start, track: newTrack(), rota: s.Shape.Rota(), lastTick: -1}
	if err := p.track.add(commands(t, start)); err != nil {
		return err
	}
	// No stage comes after these, so nothing may wait for one.
	complete, end := context.WithCancel(context.WithoutCancel(ctx))
	end()
	p.walk(complete, func(n uint64, m fleet.Message, due time.Time, at *part) {
		if ctx.Err() != nil {
			p.track.end()
			return
		}
		f(Planned{Message: m, Number: n, Stage: at.Index, Due: due.Sub(start)})
	})
	return ctx.Err()
}

// commands are those for a plan that goes as it was written.
func commands(t plan.Timeline, start time.Time) []Command {
	var list []Command
	var base float64
	before := t[0].Level
	for i, s := range t {
		list = append(list, Command{Index: i, Stage: s, Before: before, Start: start, Base: base})
		base += s.Sent(before, s.Length())
		start, before = start.Add(s.Length()), s.Level
	}
	return list
}
