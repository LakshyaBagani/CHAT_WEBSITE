package worker

import (
	"sort"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
)

// farthest is how long next looks for a message.
const farthest = 10 * time.Second

// lookup keeps the last second that next has worked out: the questions come in the
// order of time, and a second can have 60,000 messages.
type lookup struct {
	mu    sync.Mutex
	index int
	until time.Time
	s     second
}

// next is the first message of the plan at or after a time that is soon, whoever
// writes it. Those of the first two users are left out. It changes nothing, and is
// false if no stage is known for that time. Only a run that imitates a day has it.
func (p *play) next(at time.Time) (n uint64, m fleet.Message, due time.Time, ok bool) {
	if p.setup.Talk == nil {
		return 0, fleet.Message{}, time.Time{}, false
	}
	parts := p.track.list()
	i := max(sort.Search(len(parts), func(i int) bool { return parts[i].Start.After(at) })-1, 0)
	for ; i < len(parts); i++ {
		q := &parts[i]
		for k := int(max(at.Sub(q.Start), 0) / time.Second); ; k++ {
			begins := q.Start.Add(time.Duration(k) * time.Second)
			if !begins.Before(q.until) {
				break
			}
			if begins.Sub(at) > farthest {
				return 0, fleet.Message{}, time.Time{}, false
			}
			if n, due, ok = p.look.first(p, parts, i, k, at); ok {
				return n, p.planned(n, due, q), due, true
			}
		}
	}
	return 0, fleet.Message{}, time.Time{}, false
}

// first is the first message of a second at or after a time.
func (l *lookup) first(p *play, parts []part, i, k int, at time.Time) (uint64, time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	begins := parts[i].Start.Add(time.Duration(k) * time.Second)
	if !l.s.at.Equal(begins) || l.index != parts[i].Index || !l.until.Equal(parts[i].until) {
		l.s, l.index, l.until = p.second(parts, i, k, l.s.moments), parts[i].Index, parts[i].until
	}
	j := sort.Search(len(l.s.moments), func(j int) bool { return !begins.Add(l.s.moments[j]).Before(at) })
	if j == 0 && l.s.pair >= 0 {
		j++
	}
	if j >= len(l.s.moments) {
		return 0, time.Time{}, false
	}
	return l.s.first + uint64(j), begins.Add(l.s.moments[j]), true
}
