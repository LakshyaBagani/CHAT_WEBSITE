package worker

import (
	"context"
	"slices"
	"time"
)

// spreadAhead is how long before a second its moments are worked out, so that its
// first messages do not wait for the sorting.
const spreadAhead = 100 * time.Millisecond

// second is what the plan writes in one second of a stage, if the messages come at
// random moments. How many there are follows from the plan alone; only their
// moments in the second are drawn. All workers work out the same.
type second struct {
	at      time.Time // when it begins
	first   uint64    // number of its first message
	moments []time.Duration
	pair    int64 // the turn of the first two users that has the first message, or -1
}

func (s *second) end() uint64 { return s.first + uint64(len(s.moments)) }

// list copies the stages, with their ends as they are now.
func (t *track) list() []part {
	t.mu.Lock()
	defer t.mu.Unlock()
	all := make([]part, len(t.parts))
	for i, p := range t.parts {
		all[i] = *p
	}
	return all
}

// numbers are the messages of second k of a stage: from first to before end. The
// last one can be shorter, if the stage was cut off.
func (p *part) numbers(k int) (first, end uint64, length time.Duration) {
	from := time.Duration(k) * time.Second
	to := min(from+time.Second, p.until.Sub(p.Start))
	if to <= from {
		return 0, 0, 0
	}
	return Number(p.Base + p.Stage.Sent(p.Before, from)), Number(p.Base + p.Stage.Sent(p.Before, to)), to - from
}

// tick is the turn of the first two users at a time.
func (p *play) tick(at time.Time) int64 { return int64(at.Sub(p.start) / probeEvery) }

// second works out second k of stage i. It uses room for the moments.
func (p *play) second(parts []part, i, k int, room []time.Duration) second {
	q := &parts[i]
	first, end, length := q.numbers(k)
	s := second{at: q.Start.Add(time.Duration(k) * time.Second), first: first, moments: room[:0], pair: -1}
	for n := first; n < end; n++ {
		s.moments = append(s.moments, min(time.Duration(p.setup.Talk.Offset(n)*float64(length)), length-1))
	}
	slices.Sort(s.moments)
	if len(s.moments) > 0 && p.opens(parts, i, k) {
		s.pair, s.moments[0] = p.tick(s.at), 0
	}
	return s
}

// opens reports whether the turn of the first two users has come and nobody has
// written since. They get the first message of that second, at its beginning.
func (p *play) opens(parts []part, i, k int) bool {
	begins := func() time.Time { return parts[i].Start.Add(time.Duration(k) * time.Second) }
	turn := p.tick(begins())
	for {
		for k--; k < 0; {
			if i--; i < 0 {
				return true
			}
			k = int((parts[i].until.Sub(parts[i].Start) - 1) / time.Second)
		}
		if p.tick(begins()) != turn {
			return true
		}
		if first, end, _ := parts[i].numbers(k); first < end {
			return false
		}
	}
}

// seconds calls f for each second of the plan, some time before it begins, or at
// once if its stage was not known then. f returns false if another stage has taken
// the place of this one.
func (p *play) seconds(ctx context.Context, ahead time.Duration, f func(i, k int, q *part, s second) bool) {
	var room []time.Duration
	for i := 0; ; i++ {
		q := p.track.get(ctx, i)
		if q == nil {
			return
		}
	stage:
		for k := 0; ; k++ {
			switch p.track.wait(ctx, i, q, q.Start.Add(time.Duration(k)*time.Second-ahead)) {
			case past:
				break stage
			case replaced:
				if ctx.Err() != nil {
					return
				}
				i--
				break stage
			}
			parts := p.track.list()
			if i >= len(parts) || !parts[i].Start.Equal(q.Start) {
				i--
				break
			}
			if parts[i].until.Sub(q.Start) <= time.Duration(k)*time.Second {
				break
			}
			s := p.second(parts, i, k, room)
			room = s.moments
			if !f(i, k, q, s) {
				i--
				break
			}
		}
	}
}

// moments calls f for each message of the plan at its random moment. pair is the
// turn of the first two users, if the message belongs to them, or -1.
func (p *play) moments(ctx context.Context, f func(n uint64, due time.Time, at *part, pair int64)) {
	next := uint64(0) // so that no number is written twice, however late a stage is cut off
	p.seconds(ctx, spreadAhead, func(i, k int, q *part, s second) bool {
		for next = max(next, s.first); next < s.end(); {
			j := next - s.first
			due, pair := s.at.Add(s.moments[j]), int64(-1)
			if j == 0 {
				pair = s.pair
			}
			switch p.track.wait(ctx, i, q, due) {
			case now:
				f(next, due, q, pair)
				next++
			case past: // the end of the stage has moved into this second
				parts := p.track.list()
				if i >= len(parts) || !parts[i].Start.Equal(q.Start) {
					return false
				}
				s = p.second(parts, i, k, s.moments)
			case replaced:
				return false
			}
		}
		return true
	})
}
