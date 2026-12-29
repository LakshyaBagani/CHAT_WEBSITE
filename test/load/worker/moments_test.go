package worker

import (
	"math"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// event is one message of the plan, as a worker sees it.
type event struct {
	n    uint64
	at   time.Duration // since the start
	m    fleet.Message
	text string
}

// days makes the plays of all workers for a run that imitates a day.
func days(t *testing.T, line plan.Timeline, chats int, seed uint64) []*play {
	t.Helper()
	plays := offline(t, line, chats, 0)
	for _, p := range plays {
		p.setup.Shape.Seed, p.setup.Shape.Daily, p.setup.Talk = seed, true, talk.Daily(seed)
	}
	return plays
}

// listen lets the workers go through their plan and collects what each writes.
func listen(t *testing.T, plays []*play) (own [][]event, wait func()) {
	own = make([][]event, len(plays))
	var g sync.WaitGroup
	for w, p := range plays {
		g.Go(func() {
			p.moments(t.Context(), func(n uint64, due time.Time, at *part, pair int64) {
				if now := time.Now(); now.Before(due) || now.Sub(due) > 2*time.Millisecond {
					t.Errorf("message %d is written %v after its time", n, now.Sub(due))
				}
				m := probe(max(pair, 0))
				if pair < 0 {
					m = p.planned(n, due, at)
				}
				if p.mine(m.From) == nil {
					return
				}
				e := event{n: n, at: due.Sub(p.start), m: m}
				if m.From > 1 {
					e.text = p.setup.Talk.Text(n, p.setup.Talk.Item(n))
				}
				own[w] = append(own[w], e)
			})
		})
	}
	return own, func() {
		for _, p := range plays {
			p.track.end()
		}
		g.Wait()
	}
}

// together puts the messages of all workers in order, and fails if one is missing
// or is written twice.
func together(t *testing.T, own [][]event) []event {
	t.Helper()
	all := slices.Concat(own...)
	slices.SortFunc(all, func(a, b event) int { return int(a.n) - int(b.n) })
	for i, e := range all {
		if e.n != uint64(i) {
			t.Fatalf("message %d is written by nobody, or by two workers", i)
		}
		if i > 0 && e.at < all[i-1].at {
			t.Fatalf("message %d comes before the one before it", i)
		}
	}
	return all
}

func aDay() plan.Timeline {
	level := func(users, senders int, sends float64) plan.Level {
		return plan.Level{Users: users, Senders: senders, Sends: sends}
	}
	return plan.Timeline{
		{Name: "up", Phase: plan.Rising, Ramp: 10 * time.Second, Hold: 10 * time.Second, Level: level(2000, 700, 250), Curve: plan.Exponential},
		{Name: "burst", Phase: plan.Rising, Hold: 5 * time.Second, Level: level(2000, 1000, 500)},
		{Name: "calm", Phase: plan.Throughput, Ramp: 5 * time.Second, Hold: 10 * time.Second, Level: level(2000, 500, 33.3)},
	}
}

func dayOf(t *testing.T, seed uint64) (all []event) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		line := aDay()
		own, wait := listen(t, days(t, line, 4, seed))
		time.Sleep(line.Length() + time.Second)
		wait()
		all = together(t, own)
	})
	return all
}

func TestW01TheSameSeedGivesTheSameDay(t *testing.T) {
	a, b := dayOf(t, 5), dayOf(t, 5)
	if !slices.Equal(a, b) || len(a) != int(Number(aDay().Messages())) {
		t.Errorf("%d and %d messages, and they are not the same", len(a), len(b))
	}
	p, again := talk.Daily(5), talk.Daily(5)
	for _, e := range a {
		r, ok := p.Reaction(uint32(e.m.From), uint32(e.n), 9)
		s, too := again.Reaction(uint32(e.m.From), uint32(e.n), 9)
		if r != s || ok != too || p.Pause(e.n) != again.Pause(e.n) {
			t.Fatalf("message %d: people behave differently", e.n)
		}
	}
}

func TestW02AnotherSeedGivesAnotherDayOfTheSameSize(t *testing.T) {
	a, b := dayOf(t, 5), dayOf(t, 6)
	if len(a) != len(b) {
		t.Fatalf("%d and %d messages", len(a), len(b))
	}
	perSecond := [2][40]int{}
	groups, bytes, same := [2]float64{}, [2]float64{}, 0
	for i := range a {
		for k, e := range []event{a[i], b[i]} {
			perSecond[k][e.at/time.Second]++
			if e.m.Group >= 0 {
				groups[k]++
			}
			bytes[k] += float64(len(e.text))
		}
		if a[i].m.From > 1 && (a[i].at == b[i].at || a[i].m == b[i].m || a[i].text == b[i].text && len(a[i].text) > 64) {
			same++
		}
	}
	if perSecond[0] != perSecond[1] {
		t.Errorf("the seconds have different sizes: %v", perSecond)
	}
	if n := float64(len(a)); math.Abs(groups[0]-groups[1])/n > 0.02 || math.Abs(bytes[0]-bytes[1])/n > 80 {
		t.Errorf("messages in groups %v, bytes %v of %v messages", groups, bytes, n)
	}
	if same > len(a)/50 {
		t.Errorf("%d of %d messages are the same", same, len(a))
	}
}

// The sum stays exact when the controller cuts a stage off, also in the middle of
// a second, and nobody writes what belongs to another worker.
func TestW03FifteenWorkersWriteEachMessageOnce(t *testing.T) {
	for name, cut := range map[string]time.Duration{"whole": 0, "on a second": 23 * time.Second, "in a second": 22*time.Second + 340*time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				line := aDay()
				plays := days(t, line, 15, 5)
				own, wait := listen(t, plays)
				want := line.Messages()
				if cut > 0 {
					time.Sleep(cut - 50*time.Millisecond) // it is known only in the last moment
					before := commands(line, plays[0].start)[1]
					stop := Command{
						Index: 9, Stage: plan.Stage{Name: "down", Ramp: 4 * time.Second, Hold: 3 * time.Second, Level: plan.Level{Users: 2000, Senders: 100, Sends: 10}},
						Before: before.Stage.Level, Start: plays[0].start.Add(cut),
					}
					stop.Base = before.Base + before.Stage.Sent(before.Before, stop.Start.Sub(before.Start))
					want = stop.Base + stop.Stage.Sent(stop.Before, stop.Stage.Length())
					for range 2 {
						for _, p := range plays {
							if err := p.track.add([]Command{stop}); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
				time.Sleep(line.Length() + time.Second)
				wait()
				if all := together(t, own); len(all) != int(Number(want)) {
					t.Errorf("%d messages, want %.1f", len(all), want)
				}
			})
		})
	}
}

// Whether many or few write, they do it at random moments and never together. The
// first two users keep their own clock.
func TestW04MessagesComeAtRandomMoments(t *testing.T) {
	for name, sends := range map[string]float64{"many": 2000, "few": 3} {
		t.Run(name, func(t *testing.T) {
			line := plan.Timeline{{Name: "x", Phase: plan.Throughput, Hold: 2 * time.Minute, Level: plan.Level{Users: 5000, Senders: 4500, Sends: sends}}}
			p := days(t, line, 1, 5)[0]
			parts := p.track.list()
			tenths, pair := [10]float64{}, 0
			for k := range 120 {
				s := p.second(parts, 0, k, nil)
				if len(s.moments) != int(sends) || !slices.IsSorted(s.moments) || slices.Max(s.moments) >= time.Second {
					t.Fatalf("second %d has %d messages, want %v", k, len(s.moments), sends)
				}
				if (s.pair >= 0) != (k%5 == 0) || s.pair >= 0 && (s.moments[0] != 0 || s.pair != int64(k/5)) {
					t.Errorf("second %d: turn %d of the first two users, at %v", k, s.pair, s.moments[0])
				}
				if s.pair >= 0 {
					pair++
					s.moments = s.moments[1:]
				}
				for _, at := range s.moments {
					tenths[at/(100*time.Millisecond)]++
				}
			}
			all := sends*120 - float64(pair)
			for i, n := range tenths {
				if spare := 5 * math.Sqrt(all/10); math.Abs(n-all/10) > spare {
					t.Errorf("tenth %d of the seconds has %v of %v messages", i, n, all)
				}
			}
		})
	}
}

// next must name the same message that is written later.
func TestTheNextMessageOfThePlan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		line := aDay()
		plays := days(t, line, 2, 5)
		asked := map[uint64]event{}
		for at := time.Duration(0); at < line.Length(); at += 700 * time.Millisecond {
			n, m, due, ok := plays[1].next(plays[1].start.Add(at))
			if !ok || due.Before(plays[1].start.Add(at)) {
				t.Fatalf("after %v: message %d at %v, %v", at, n, due.Sub(plays[1].start), ok)
			}
			asked[n] = event{n: n, m: m, at: due.Sub(plays[1].start)}
		}
		if _, _, _, ok := plays[0].next(plays[0].start.Add(line.Length())); ok {
			t.Error("there is a message after the end")
		}
		own, wait := listen(t, plays)
		time.Sleep(line.Length() + time.Second)
		wait()
		for _, e := range together(t, own) {
			if want, ok := asked[e.n]; ok && (e.m != want.m || e.at != want.at) {
				t.Errorf("message %d is %+v, but %+v was foretold", e.n, e, want)
			}
		}
	})
}

// BenchmarkASecond is what the moments of 60,000 messages cost.
func BenchmarkASecond(b *testing.B) {
	line := plan.Timeline{{Name: "all", Phase: plan.Throughput, Hold: time.Hour, Level: plan.Level{Users: 250_000, Senders: 125_000, Sends: 60_000}}}
	p := &play{setup: Setup{Shape: fleet.ShapeFor(line, 7, 15, 3), Talk: talk.Daily(7)}, start: time.Now(), track: newTrack()}
	if err := p.track.add(commands(line, p.start)); err != nil {
		b.Fatal(err)
	}
	parts := p.track.list()
	var room []time.Duration
	for i := 0; b.Loop(); i++ {
		room = p.second(parts, 0, i%3600, room).moments
	}
}
