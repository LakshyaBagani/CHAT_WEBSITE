package fleet

import (
	"math/bits"
)

// On a day, some people write much and most only little. Everybody belongs to one
// of these classes, and stays in it for the whole run, however large the crowd is.
const (
	hardly = iota // ever writes
	sometimes
	often
	much
	classes
)

const (
	block = 20 // neighbours who have the exact shares of the classes among them

	// A quarter is a part of the crowd with its own writers.
	quarter     = 16 * block
	fewQuarters = 16 // a crowd with fewer is not divided

	usualMinute = 12.0 // messages of one writer, if nobody says how many there are
	mostMinute  = 17.0 // of one person, as long as the others can write the rest
	turnLasts   = 300  // seconds, and up to twice as long: then others of a class write
)

var (
	classSize  = [classes]int{9, 7, 3, 1} // people of a block: 45, 35, 15 and 5%
	classFirst = [classes]int{0, 9, 16, 19}
	// How much a writer of each class writes, compared with the others.
	classWeight = [classes]float64{1, 3, 8, 20}
)

// writing says which share of each class writes, if a fifth, a half or all people
// do. In between it follows a straight line, so the sum over the classes is always
// the share of all who write.
var writing = [...]struct {
	of    float64
	share [classes]float64
}{
	{0, [classes]float64{}},
	{0.2, [classes]float64{0.04, 0.16, 0.54, 0.90}},
	{0.5, [classes]float64{0.15, 0.70, 0.925, 0.975}},
	{1, [classes]float64{1, 1, 1, 1}},
}

// steps of a block that visit all its people.
var strides = [...]int{1, 3, 7, 9, 11, 13, 17, 19}

const (
	rollBlock uint64 = iota + 100 // after the draws of all runs
	rollTurn
	rollQuarter
	rollPlace
	rollAnybody
)

// goldenStep is the golden ratio as a step through all numbers of 64 bits.
const goldenStep = 0x9e3779b97f4a7c15

// unit is a number from 0 to below 1.
func unit(x uint64) float64 { return float64(x>>11) / (1 << 53) }

// seat is who sits at a place of a block. The hash decides, so the classes are
// spread over groups and workers.
func (s Shape) seat(b, place int) int {
	h := mix(s.Seed, uint64(b), rollBlock)
	return (int(h>>32%block) + place*strides[h%uint64(len(strides))]) % block
}

// classOf is the class of a user who is not away.
func (s Shape) classOf(u User) int {
	i := int(u) - probes
	for c := range classes {
		for k := range classSize[c] {
			if s.seat(i/block, classFirst[c]+k) == i%block {
				return c
			}
		}
	}
	return hardly
}

// day is a quarter at a moment: how many people each class has there, how many of
// them write, and which part of the messages of the quarter each of those writes.
type day struct {
	first, online   int // person of the quarter, and how many it has
	people, writers [classes]int
	part            [classes]float64
}

func (s Shape) day(first, online, senders int) day {
	d := day{first: first, online: online}
	full, rest := online/block, online%block
	for c := range classes {
		d.people[c] = full * classSize[c]
		for k := 0; rest > 0 && k < classSize[c]; k++ {
			if s.seat(first/block+full, classFirst[c]+k) < rest {
				d.people[c]++
			}
		}
	}
	d.choose(float64(senders)/float64(online), senders)
	return d
}

// choose says how many of each class write: together exactly as many as wanted.
func (d *day) choose(of float64, senders int) {
	i := 1
	for i < len(writing)-1 && of > writing[i].of {
		i++
	}
	low, high := &writing[i-1], &writing[i]
	between := (of - low.of) / (high.of - low.of)
	missing := senders
	for c := range classes {
		share := low.share[c] + between*(high.share[c]-low.share[c])
		d.writers[c] = min(int(share*float64(d.people[c])+0.5), d.people[c])
		missing -= d.writers[c]
	}
	for c := range classes { // what rounding has left
		n := min(max(d.writers[c]+missing, 0), d.people[c])
		missing -= n - d.writers[c]
		d.writers[c] = n
	}
}

// divide gives each writer his part. Whoever would write too much gets less, and
// the others share the rest. If there is very much to write, the classes come
// closer together.
func (d *day) divide(rate float64) {
	most := max(mostMinute/60/rate, 1/float64(d.writers[0]+d.writers[1]+d.writers[2]+d.writers[3]))
	weight, rest := 0.0, 1.0
	for c := range classes {
		weight += classWeight[c] * float64(d.writers[c])
	}
	for c := classes - 1; c >= 0; c-- {
		if n := float64(d.writers[c]); n > 0 {
			d.part[c] = min(classWeight[c]*rest/weight, most)
			rest -= d.part[c] * n
			weight -= classWeight[c] * n
		}
	}
}

// writer says who writes message number n on such a day.
func (s Shape) writer(n uint64, online, senders int, rate float64) User {
	if rate <= 0 {
		rate = usualMinute / 60 * float64(senders)
	}
	if rate*60 >= mostMinute*float64(senders) && 2*senders >= online {
		// Half of the people write, as much as they may. A plan never lets more people
		// write, so this number stays as it is.
		d := s.day(0, online, senders)
		j, c := inTurn(n, senders), 0
		for ; c < classes-1 && j >= d.writers[c]; c++ {
			j -= d.writers[c]
		}
		return s.person(&d, c, j, 0)
	}
	first, people, at := s.quarterOf(n, online)
	part := float64(people) / float64(online)
	some := int(float64(senders)*part + unit(mix(s.Seed, uint64(first), rollQuarter)))
	d := s.day(first, people, min(max(some, 1), people))
	d.divide(rate * part)
	// All writers of a quarter have a place between 0 and 1, as wide as their part
	// of its messages.
	c, j := 0, 0
	for i := range classes {
		if d.writers[i] == 0 {
			continue
		}
		c, j = i, min(int(at/d.part[i]), d.writers[i]-1)
		if at -= d.part[i] * float64(d.writers[i]); at < 0 {
			break
		}
	}
	return s.person(&d, c, j, s.roll(turnOf(n, rate), rollTurn))
}

// quarterOf picks the quarter for message number n: its first person, how many
// people it has, and a place between 0 and 1 in it. The quarters take turns, and in
// each of them steps of the golden ratio visit all places evenly, so nobody writes
// many messages in a row. That only works if the order stays the same while the
// crowd grows. So there are more turns than quarters, and their number seldom
// changes. The last quarter has fewer people and takes only a part of its turns.
// The few messages that are left go to anybody.
func (s Shape) quarterOf(n uint64, online int) (first, people int, at float64) {
	if online < fewQuarters*quarter {
		return 0, online, unit(n*goldenStep + mix(s.Seed, rollPlace))
	}
	all := (online + quarter - 1) / quarter
	low := max(bits.Len(uint(all))-6, 0) // so many bits are rounded
	turns := uint64((all+1<<low-1)>>low) << low
	i := int(n % turns)
	at = unit(n/turns*goldenStep + mix(s.Seed, uint64(i), rollPlace))
	if last := float64(online%quarter) / quarter; i == online/quarter && at < last {
		return i * quarter, online % quarter, at / last
	}
	if i >= online/quarter {
		i = int(s.roll(n, rollAnybody) * float64(online) / quarter)
		at = s.roll(n, rollPlace)
	}
	return i * quarter, min(quarter, online-i*quarter), at
}

// inTurn lets everybody write once before anybody writes again. If all write as
// much as they may, there is no room for one message more in a minute.
func inTurn(n uint64, senders int) int {
	step := max(int(float64(senders)*golden), 1)
	for common(step, senders) != 1 {
		step++
	}
	return int(n % uint64(senders) * uint64(step) % uint64(senders))
}

// turnOf is a number that changes every five to ten minutes: then others of each
// class write. It is counted in messages, so nobody has to know the time.
func turnOf(n uint64, rate float64) uint64 {
	long := uint64(1)
	for float64(long) < rate*turnLasts {
		long *= 2
	}
	return n / long
}

// person is writer number j of a class. The writers are spread over the class, and
// shift, from 0 to below 1, says who of each few it is.
func (s Shape) person(d *day, c, j int, shift float64) User {
	k := min(int((float64(j)+shift)*float64(d.people[c])/float64(d.writers[c])), d.people[c]-1)
	return User(probes + s.member(d.first, d.online, c, k))
}

// member is person number k of a class in a quarter.
func (s Shape) member(first, online, c, k int) int {
	b, last := k/classSize[c], online/block
	if b < last {
		return first + b*block + s.seat(first/block+b, classFirst[c]+k%classSize[c])
	}
	// The last block is not complete.
	k -= last * classSize[c]
	for i := range classSize[c] {
		if seat := s.seat(first/block+last, classFirst[c]+i); seat < online%block {
			if k == 0 {
				return first + last*block + seat
			}
			k--
		}
	}
	return first
}

// favourite picks one of the contacts of a person: half of the messages go to one
// of them. Everybody has others, so nobody gets very many.
func favourite(roll float64) int {
	switch {
	case roll < 0.50:
		return 0
	case roll < 0.75:
		return 1
	case roll < 0.90:
		return 2
	default:
		return 3
	}
}

// groupKind says into which kind of group a message goes, or "" for a direct chat.
// Not everybody is in a group that is complete: those who are write a bit more
// there, so that the shares are right for each size of the crowd.
func (s Shape) groupKind(from User, roll float64, users int) string {
	const small, big = 0.18, 0.02
	inSmall, partSmall := s.complete(from, smallLive, users)
	inBig, partBig := s.complete(from, bigLive, users)
	toSmall, toBig := small, big
	if partBig == 0 { // no crowd for a big one yet
		toSmall, toBig = small+big, 0
	}
	if inBig {
		if roll < toBig/partBig {
			return BigGroup
		}
		roll -= toBig / partBig
	}
	if inSmall && roll < toSmall/partSmall {
		return SmallGroup
	}
	return ""
}

// complete says whether everybody of the group of a person takes part, and for
// which part of the people that is so.
func (s Shape) complete(from User, live, users int) (in bool, part float64) {
	n := min(users, s.Users) / live * live
	return int(from) < n, float64(max(n-probes, 0)) / float64(users-probes)
}
