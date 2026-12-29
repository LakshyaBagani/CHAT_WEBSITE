package fleet

import (
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// In a run with phases, those who are away do not all wait for the end. They come
// online in turns: a twentieth of them at a time gets what has waited, and leaves
// again. One arrives after the other, so that there is never a crowd at the door.
const (
	turns        = 20 // so many turns until everybody was there once
	visits       = 4  // that each of them makes in a long run
	longestTurn  = 3 * time.Minute
	shortestTurn = 20 * time.Second // the backend can need five seconds to find a phone
	change       = 5 * time.Second  // between one who leaves and the one who takes the place
	fewest       = 50               // users; below this, nobody is away
	guestShare   = 5                // at most one in five users is such a guest
)

// turnFor is how long a turn is in a timeline, or 0 if there are none.
func turnFor(t plan.Timeline) time.Duration {
	for _, s := range t {
		if s.Phase != plan.NoPhase {
			return min(max(t.Length()/(turns*visits), shortestTurn), longestTurn)
		}
	}
	return 0
}

// Rota says who of those who are away is online for a while, and when. It depends
// only on the shape and the time since the start of the run.
type Rota struct {
	shape  Shape
	people int
	places int // so many can be online at the same time
	stride int // neighbours in a group must not come together
	cycle  time.Duration
	pause  time.Duration
}

// Rota makes the list of turns. Without turns, nobody ever comes.
func (s Shape) Rota() Rota {
	if s.Turn <= 0 || s.pooled() < 1 {
		return Rota{shape: s}
	}
	r := Rota{shape: s, people: s.pooled(), cycle: turns * s.Turn, pause: min(change, s.Turn/4)}
	r.places = (r.people + turns - 1) / turns
	for r.stride = max(int(float64(r.people)*golden), 1); common(r.stride, r.people) != 1; r.stride++ {
	}
	return r
}

// common is the greatest common divisor.
func common(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// visit finds the last visit of a user that began before a time: its number, and
// how long ago it began. Visits that overlap have numbers that follow each other.
func (r Rota) visit(u User, since time.Duration) (number int, ago time.Duration, ok bool) {
	i := int(u) - r.shape.Users
	if r.people == 0 || i < 0 || i >= r.people {
		return 0, 0, false
	}
	seat := i * r.stride % r.people
	since -= time.Duration(seat) * r.cycle / time.Duration(r.people)
	if since < 0 {
		return 0, 0, false
	}
	return int(since/r.cycle)*r.people + seat, since % r.cycle, true
}

// Guests is how many of those who are away can be online, if a crowd of this size
// takes part. They belong to the crowd: so many others stay at home for them.
func (r Rota) Guests(crowd int) int {
	return min(r.places, max(crowd-fewest, 0)/guestShare)
}

// Present is how many of the users who are not away take part in a crowd: the
// first ones.
func (r Rota) Present(crowd int) int { return crowd - r.Guests(crowd) }

// Here reports whether somebody who is mostly away is online at a time.
func (r Rota) Here(u User, since time.Duration, crowd int) bool {
	n, ago, ok := r.visit(u, since)
	return ok && ago < r.shape.Turn-r.pause && n%r.places < r.Guests(crowd)
}

// Vacant is how many places of guests are empty at a time, because one has left and
// the next one has not come yet.
func (r Rota) Vacant(since time.Duration, crowd int) int {
	empty := r.Guests(crowd)
	for i := 0; i < r.people && empty > 0; i++ {
		if r.Here(r.shape.poolUser(i), since, crowd) {
			empty--
		}
	}
	return empty
}

// Away returns the person if he is away at a time, and otherwise another one who
// is. Who comes or goes at this moment does not count as away.
func (r Rota) Away(u User, since time.Duration) User {
	for range r.people {
		if _, ago, ok := r.visit(u, since+r.pause); !ok || ago >= r.shape.Turn+r.pause {
			break
		}
		u = r.shape.poolUser(int(u) - r.shape.Users + 1) // comes at quite another time
	}
	return u
}

// Copies is how many people must get a message, and how many of them are away when
// it is written.
func (r Rota) Copies(m Message, since time.Duration, crowd int) (all, away int) {
	absent := func(u User) {
		if r.shape.Offline(u) && !r.Here(u, since, crowd) {
			away++
		}
	}
	if m.Group < 0 {
		absent(m.To)
		return 1, away
	}
	kind, i := r.shape.Find(m.Group)
	_, live := r.shape.live(kind, i)
	from, offline := r.shape.absent(kind, i, live)
	for j := range offline {
		absent(r.shape.poolUser(from + j))
	}
	return live + offline - 1, away
}
