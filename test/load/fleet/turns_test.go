package fleet

import (
	"math"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// phased makes the shape of a run with phases.
func phased(t *testing.T, users int, length time.Duration) Shape {
	t.Helper()
	line := plan.Timeline{{Name: "all", Phase: plan.Rising, Hold: length, Level: plan.Level{Users: users, Senders: users / 5, Sends: 1, PairCalls: users / 240}}}
	s := ShapeFor(line, 4101, 15, 3)
	if err := s.Check(); err != nil || s.Turn == 0 {
		t.Fatalf("%+v, %v", s, err)
	}
	return s
}

const traffic = 255 * time.Minute

func TestTurns(t *testing.T) {
	for name, c := range map[string]struct {
		users  int
		length time.Duration
		turn   time.Duration
	}{
		"the full run": {360_000, traffic, 3 * time.Minute},
		"on a laptop":  {300, 15 * time.Minute, 20 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			s := phased(t, c.users, c.length)
			if s.Turn != c.turn {
				t.Fatalf("a turn is %v", s.Turn)
			}
			r := s.Rota()
			step := s.Turn / 12
			for _, crowd := range []int{2, 49, 50, 60, c.users / 7, c.users} {
				most := 0
				came, long := map[User]int{}, map[User]time.Duration{}
				before := map[User]bool{}
				for since := time.Duration(0); since < c.length; since += step {
					n := 0
					for i := range s.Pool {
						u := User(s.Users + i)
						here := r.Here(u, since, crowd)
						if here {
							n++
							long[u] += step
							if !before[u] {
								came[u]++
							}
							if away := r.Away(u, since); away == u || !s.Offline(away) || r.Here(away, since, c.users) {
								t.Fatalf("%d is online, and %d is said to be away", u, away)
							}
						}
						before[u] = here
					}
					if most = max(most, n); n > r.Guests(crowd) {
						t.Fatalf("%d are online of a crowd of %d, at most %d may be", n, crowd, r.Guests(crowd))
					}
					if empty := r.Vacant(since, crowd); n+empty != r.Guests(crowd) {
						t.Fatalf("%d are online and %d places are empty, of %d", n, empty, r.Guests(crowd))
					}
				}
				if crowd < fewest && most > 0 || crowd == c.users && most < r.Guests(crowd)*9/10 {
					t.Errorf("crowd of %d: at most %d were online", crowd, most)
				}
				if crowd < c.users {
					continue
				}
				if len(came) != s.pooled() {
					t.Errorf("%d of %d have come", len(came), s.pooled())
				}
				for u, n := range came {
					if n < 2 || long[u] > time.Duration(n)*s.Turn {
						t.Fatalf("%d came %d times, for %v in all", u, n, long[u])
					}
				}
			}
		})
	}
	if (Shape{Users: 100, Pool: 60, Toggle: 2}).Rota().Guests(100) != 0 {
		t.Error("there are guests in a run without turns")
	}
}

// The number of people who take part only grows with the crowd.
func TestGuestsTakeThePlaceOfOthers(t *testing.T) {
	r := phased(t, 360_000, traffic).Rota()
	for crowd := 1; crowd < 20_000; crowd++ {
		if r.Present(crowd) < r.Present(crowd-1) || r.Present(crowd) < crowd*4/5 {
			t.Fatalf("%d of a crowd of %d", r.Present(crowd), crowd)
		}
	}
}

// One copy in ten is for somebody who is away at that moment.
func TestShareOfCopiesForThoseWhoAreAway(t *testing.T) {
	for _, crowd := range []int{35_000, 250_000, 360_000} {
		s := phased(t, 360_000, traffic)
		r := s.Rota()
		all, away, direct, directAway := 0, 0, 0, 0
		for n := range uint64(300_000) {
			since := time.Duration(n) * 40 * time.Millisecond
			m, _ := s.Next(n, r.Present(crowd), crowd/5, 0, NoSkew)
			if m.Group < 0 {
				if m.To = r.Away(m.To, since); s.Offline(m.To) && r.Here(m.To, since, s.Users) {
					t.Fatalf("message %d goes to %d, who is online", n, m.To)
				}
			}
			a, b := r.Copies(m, since, crowd)
			if a != len(s.Recipients(m)) {
				t.Fatalf("%d copies of %+v, want %d", a, m, len(s.Recipients(m)))
			}
			if all, away = all+a, away+b; m.Group < 0 {
				direct, directAway = direct+a, directAway+b
			}
		}
		share, ofDirect := float64(away)/float64(all), float64(directAway)/float64(direct)
		t.Logf("crowd of %d: %.4f of all copies, %.4f of the direct ones", crowd, share, ofDirect)
		if math.Abs(share-0.10) > 0.01 || math.Abs(ofDirect-0.10) > 0.003 {
			t.Errorf("crowd of %d: %.4f of all copies, %.4f of the direct ones", crowd, share, ofDirect)
		}
	}
}

// Every second or fifth user writes. That must not be the same as every second or
// fifth worker.
func TestWritersAreSpreadOverTheWorkers(t *testing.T) {
	s := phased(t, 360_000, traffic)
	r := s.Rota()
	for _, crowd := range []int{35_000, 250_000, 360_000} {
		for _, part := range []float64{0.2, 0.25, 0.3, 1. / 3, 0.4, 0.5} {
			const messages = 150_000
			perWorker := make([]int, s.Workers())
			for n := range uint64(messages) {
				m, _ := s.Next(n, r.Present(crowd), int(part*float64(crowd)), 0, NoSkew)
				perWorker[s.Owner(m.From)]++
			}
			sum := 0
			for w, n := range perWorker {
				if sum += n; w < s.Chats && float64(n) > 1.1*messages/float64(s.Chats) {
					t.Errorf("crowd of %d, %.2f of them write: worker %d has %d of %d messages", crowd, part, w, n, messages)
				}
			}
			if sum != messages {
				t.Errorf("all workers together have %d messages, want %d", sum, messages)
			}
		}
	}
	// Each worker also has the same number of users, however many are online.
	for _, users := range []int{10_000, 250_000, 360_000} {
		n := make([]int, s.Workers())
		for u := s.Callers(); u < users; u++ {
			n[s.Owner(User(u))]++
		}
		for w := range s.Chats {
			if want := (users - s.Callers()) / s.Chats; n[w] < want-2 || n[w] > want+2 {
				t.Errorf("worker %d has %d of %d users", w, n[w], users)
			}
		}
	}
}
