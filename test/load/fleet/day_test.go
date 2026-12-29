package fleet

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

func daily(t *testing.T, users int, seed uint64) Shape {
	t.Helper()
	s := phased(t, users, traffic)
	s.Seed, s.Daily = seed, true
	return s
}

func TestClassesOfPeople(t *testing.T) {
	const users = 200_002
	s := daily(t, 360_000, 4101)
	var all [classes]int
	perWorker := make([][classes]int, s.Workers())
	for u := User(probes); u < users; u++ {
		c := s.classOf(u)
		all[c]++
		perWorker[s.Owner(u)][c]++
	}
	if all != [classes]int{90_000, 70_000, 30_000, 10_000} {
		t.Errorf("the classes have %v people", all)
	}
	for w := range s.Chats {
		have, sum := perWorker[w], 0
		for _, n := range have {
			sum += n
		}
		if share := float64(have[much]) / float64(sum); share < 0.04 || share > 0.06 {
			t.Errorf("worker %d has %.3f of those who write very much", w, share)
		}
	}
	// A crowd that ends inside a block has everybody exactly once, too.
	for online := 2; online < 130; online++ {
		d := s.day(0, online, max(online/5, 1))
		seen := map[int]bool{}
		for c := range classes {
			for k := range d.people[c] {
				m := s.member(0, online, c, k)
				if m < 0 || m >= online || seen[m] || s.classOf(User(probes+m)) != c {
					t.Fatalf("crowd of %d: person %d of class %d is %d", online, k, c, m)
				}
				seen[m] = true
			}
		}
		if len(seen) != online {
			t.Fatalf("%d of a crowd of %d", len(seen), online)
		}
	}
}

func TestWritersOfADay(t *testing.T) {
	for _, crowd := range []int{50, 60, 91, 97, 300, 499, 500, 5000, 35_000, 250_000} {
		for _, perPerson := range []float64{0.02, 0.04, 0.1, 0.2, 0.24} { // messages a second
			rate := perPerson * float64(crowd)
			t.Run(fmt.Sprintf("%d_%.4g", crowd, rate), func(t *testing.T) {
				t.Parallel()
				s := daily(t, max(crowd, 300), 4101)
				senders := plan.Writers(rate, crowd)
				users := s.Rota().Present(crowd)
				d := s.day(0, users-probes, senders)
				d.divide(rate)
				if sum := d.writers[0] + d.writers[1] + d.writers[2] + d.writers[3]; sum != senders {
					t.Fatalf("%v write, want %d", d.writers, senders)
				}
				for c := 1; c < classes; c++ {
					less, more := float64(d.writers[c-1])*d.part[c-1]/float64(d.people[c-1]), float64(d.writers[c])*d.part[c]/float64(d.people[c])
					if crowd >= 300 && less >= more {
						t.Errorf("class %d writes %.3g for each person, the one above %.3g", c-1, less, more)
					}
				}
				if crowd == 35_000 || crowd == 250_000 {
					t.Logf("%d of %d write: %v of %v people, %.1f messages a minute", senders, crowd, d.writers, d.people, scaled(d.part, rate*60))
				}
				from := count(t, s, 1<<30, 1<<30+uint64(rate*120), users, senders, rate) // two minutes, in one turn
				if low := float64(senders) * 0.9; crowd >= 300 && perPerson >= 0.1 && (float64(len(from)) < low || len(from) > senders) || len(from) > senders {
					t.Errorf("%d people write, want %d", len(from), senders)
				}
			})
		}
	}
}

func scaled(list [classes]float64, by float64) [classes]float64 {
	for i := range list {
		list[i] *= by
	}
	return list
}

// count says how many messages each user writes.
func count(t *testing.T, s Shape, first, end uint64, users, senders int, rate float64) map[User]int {
	t.Helper()
	from := map[User]int{}
	for n := first; n < end; n++ {
		m, ok := s.Next(n, users, senders, rate, NoSkew)
		if !ok || int(m.From) < probes || int(m.From) >= users {
			t.Fatalf("message %d: %+v, %v", n, m, ok)
		}
		from[m.From]++
	}
	return from
}

// Nobody may write more than 30 messages in a minute: also not where a turn ends,
// and not while the load grows.
func TestNobodyWritesTooMuchOnADay(t *testing.T) {
	const most = 30
	for name, c := range map[string]struct {
		crowd    int
		from, to float64 // messages a second
	}{
		"as planned":        {250_000, 10_000, 10_000},
		"much":              {250_000, 40_000, 40_000},
		"nearly everything": {250_000, 56_000, 56_000},
		"the most":          {250_000, 60_000, 60_000},
		"growing":           {250_000, 10_000, 15_000},
		"growing at last":   {250_000, 55_000, 60_000},
		"few people":        {300, 72, 72},
		"few people more":   {300, 12, 72},
		"fewest":            {50, 12, 12},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := daily(t, max(c.crowd, 300), 4101)
			users := s.Rota().Present(c.crowd)
			mean := (c.from + c.to) / 2
			end := turnEnd(1<<20, mean) // half a minute before and after the end of a turn
			seconds := 60
			if c.crowd < 1000 {
				seconds = 600
			}
			n := end - uint64(mean*float64(seconds)/2)
			var last [60]map[User]int
			sum, worst := map[User]int{}, 0
			for second := range seconds {
				rate := c.from + (c.to-c.from)*(float64(second)+0.5)/float64(seconds)
				old := last[second%60]
				for u, k := range old {
					sum[u] -= k
				}
				now := count(t, s, n, n+uint64(rate), users, plan.Writers(rate, c.crowd), rate)
				for u, k := range now {
					sum[u] += k
					worst = max(worst, sum[u])
				}
				last[second%60] = now
				n += uint64(rate)
			}
			if t.Logf("at most %d messages in a minute", worst); worst > most {
				t.Errorf("somebody writes %d messages in a minute", worst)
			}
		})
	}
}

// The same for the plan itself, with all its ramps. Only on the way back from the
// most messages somebody can come above 30, because fewer and fewer people write
// then. The backend takes 60.
func TestNobodyWritesTooMuchInThePlan(t *testing.T) {
	const most, onTheWayBack, longest = 30, 40, 350_000
	type written struct {
		at time.Duration
		by User
	}
	for _, profile := range []string{plan.Axes250, plan.AxesSmall} {
		t.Run(profile, func(t *testing.T) {
			t.Parallel()
			s, line := shape(t, profile)
			s.Daily = true
			r := s.Rota()
			before, planned, start := line[0].Level, 0.0, time.Duration(0)
			var minute []written
			sum := map[User]int{}
			for _, stage := range line {
				total, worst := stage.Sent(before, stage.Length()), 0
				if total > longest { // takes too long for a test
					minute, sum = nil, map[User]int{}
				}
				for n := 0.0; n < total && total <= longest; n++ {
					after, _ := stage.When(before, n)
					l := stage.At(before, after)
					users := r.Present(l.Crowd())
					if users < fewest {
						continue
					}
					m, _ := s.Next(uint64(planned+n), users, min(l.Senders, users), l.Sends, NoSkew)
					minute = append(minute, written{start + after, m.From})
					sum[m.From]++
					worst = max(worst, sum[m.From])
					for minute[0].at <= start+after-time.Minute {
						sum[minute[0].by]--
						minute = minute[1:]
					}
				}
				allowed := most
				if strings.HasSuffix(stage.Name, "_back") {
					allowed = onTheWayBack
				}
				if worst > allowed {
					t.Errorf("%s: somebody writes %d messages in a minute", stage.Name, worst)
				}
				planned, start, before = planned+total, start+stage.Length(), stage.Level
			}
		})
	}
}

// turnEnd is the first message of the next turn.
func turnEnd(n uint64, rate float64) uint64 {
	long := uint64(1)
	for turnOf(long, rate) == 0 {
		long *= 2
	}
	return (n/long + 1) * long
}

func TestOthersTakeTheirTurn(t *testing.T) {
	const crowd, rate = 5000, 200.0
	s := daily(t, crowd, 4101)
	users, senders := s.Rota().Present(crowd), plan.Writers(rate, crowd)
	long := turnEnd(0, rate)
	if seconds := float64(long) / rate; seconds < turnLasts || seconds > 2*turnLasts {
		t.Fatalf("a turn is %.0f seconds", seconds)
	}
	all := map[User]int{}
	for turn := range uint64(12) {
		maps.Copy(all, count(t, s, turn*long, (turn+1)*long, users, senders, rate))
	}
	if len(all) < 2*senders {
		t.Errorf("only %d people have written in two hours, %d at a time", len(all), senders)
	}
}

// The mix of the chats and the share of those who are away are the same for each
// size of the crowd.
func TestMixOfADay(t *testing.T) {
	for _, crowd := range []int{50, 75, 95, 150, 300, 499, 500, 1000, 5000, 35_000, 250_000} {
		t.Run(fmt.Sprint(crowd), func(t *testing.T) {
			t.Parallel()
			s := daily(t, max(crowd, 300), 4101)
			r := s.Rota()
			users, rate := r.Present(crowd), 0.04*float64(crowd)
			const messages = 300_000
			kinds := map[string]int{}
			directAway, copies, away := 0, 0, 0
			for n := range uint64(messages) {
				since := time.Duration(n) * 40 * time.Millisecond
				m, _ := s.Next(n, users, plan.Writers(rate, crowd), rate, NoSkew)
				kind := "direct"
				if m.Group >= 0 {
					kind, _ = s.Find(m.Group)
					for _, u := range s.Members(m.Group) {
						if !s.Offline(u) && int(u) >= users {
							t.Fatalf("%d is in group %d, but does not take part", u, m.Group)
						}
					}
				} else if m.To = r.Away(m.To, since); m.To == m.From || !s.Offline(m.To) && int(m.To) >= users {
					t.Fatalf("message %d: %+v", n, m)
				}
				a, b := r.Copies(m, since, crowd)
				if copies, away = copies+a, away+b; m.Group < 0 {
					directAway += b
				}
				kinds[kind]++
			}
			small, big := 0.18, 0.02
			if users < bigLive {
				small, big = 0.20, 0
			}
			within := 0.006
			if crowd < 100 { // one who writes much and is in no whole group counts
				within = 0.015
			}
			for what, c := range map[string]struct{ got, want, within float64 }{
				"small groups":          {float64(kinds[SmallGroup]) / messages, small, within},
				"big groups":            {float64(kinds[BigGroup]) / messages, big, 0.0025},
				"away of direct copies": {float64(directAway) / float64(kinds["direct"]), 0.10, 0.004},
				"away of all copies":    {float64(away) / float64(copies), 0.10, 0.012},
			} {
				if math.Abs(c.got-c.want) > c.within {
					t.Errorf("%s: %.4f, want %.4f", what, c.got, c.want)
				}
			}
		})
	}
}

// Those who write very much must not make one worker, group or person hot.
func TestNothingIsHotOnADay(t *testing.T) {
	const crowd, messages = 250_000, 1_000_000
	s := daily(t, 360_000, 4101)
	for _, rate := range []float64{10_000, 25_000, 60_000} {
		perWorker, to, best := make([]int, s.Workers()), map[User]int{}, map[[2]User]int{}
		users := s.Rota().Present(crowd)
		for n := range uint64(messages) {
			m, _ := s.Next(n, users, plan.Writers(rate, crowd), rate, NoSkew)
			perWorker[s.Owner(m.From)]++
			if m.Group < 0 {
				to[m.To]++
				best[[2]User{m.From, m.To}]++
			}
		}
		for w := range s.Chats {
			if float64(perWorker[w]) > 1.1*messages/float64(s.Chats) {
				t.Errorf("%.0f messages/s: worker %d has %d of %d", rate, w, perWorker[w], messages)
			}
		}
		seconds := messages / rate
		if most := slices.Max(slices.Collect(maps.Values(to))); float64(most) > 3*max(seconds, 60) {
			t.Errorf("%.0f messages/s: one person gets %d in %.0f seconds", rate, most, seconds)
		}
	}
}

func TestFavouriteContacts(t *testing.T) {
	s := daily(t, 5000, 4101)
	n := [contacts]int{}
	for i := range uint64(100_000) {
		n[favourite(s.roll(i, rollTo))]++
	}
	for i, want := range []int{50_000, 25_000, 15_000, 10_000} {
		if math.Abs(float64(n[i]-want)) > 1000 {
			t.Errorf("contact %d gets %d of 100,000, want %d", i, n[i], want)
		}
	}
}

func TestSeedsOfADay(t *testing.T) {
	a, b, c := daily(t, 5000, 1), daily(t, 5000, 1), daily(t, 5000, 2)
	same := 0
	for n := range uint64(10_000) {
		x, _ := a.Next(n, 5000, 1000, 200, NoSkew)
		y, _ := b.Next(n, 5000, 1000, 200, NoSkew)
		z, _ := c.Next(n, 5000, 1000, 200, NoSkew)
		if x != y {
			t.Fatalf("message %d: %+v and %+v", n, x, y)
		}
		if x.From == z.From {
			same++
		}
	}
	if same > 100 {
		t.Errorf("%d of 10,000 writers are the same with another seed", same)
	}
}

// Each worker asks this for all messages, up to 60,000 times a second.
func BenchmarkNext(b *testing.B) {
	for _, day := range []bool{false, true} {
		b.Run(fmt.Sprint("daily_", day), func(b *testing.B) {
			s := Shape{Seed: 1, Users: 360_000, Pool: 20_000, Toggle: 20, Chats: 15, Turn: time.Minute, Daily: day}
			for n := uint64(0); b.Loop(); n++ {
				s.Next(n, 249_013, 50_000, 10_000, NoSkew)
			}
		})
	}
}
