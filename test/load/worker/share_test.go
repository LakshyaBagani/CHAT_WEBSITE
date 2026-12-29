package worker

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// offline makes the plays of all workers, without a backend.
func offline(t *testing.T, line plan.Timeline, chats, medias int) []*play {
	t.Helper()
	shape := fleet.ShapeFor(line, 7, chats, medias)
	if err := shape.Check(); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var plays []*play
	for w := range shape.Workers() {
		p := &play{setup: Setup{Shape: shape, Worker: w}, start: start, track: newTrack(), users: owned(shape, w), index: map[fleet.User]int{}, lastTick: -1, rota: shape.Rota()}
		p.world = &phone.World{Shape: shape}
		for i, u := range p.users {
			p.index[u] = i
			p.phones = append(p.phones, phone.New(p.world, &phone.Session{User: int(u)}))
		}
		p.extras = newExtras(p)
		if err := p.track.add(commands(line, start)); err != nil {
			t.Fatal(err)
		}
		plays = append(plays, p)
	}
	return plays
}

// axes is a short run in which the users go on growing alone.
func axes() plan.Timeline {
	level := func(users, active int) plan.Level {
		return plan.Level{Users: users, Active: active, Senders: 600, Sends: 300, PairCalls: 20, GroupRooms: 2}
	}
	return plan.Timeline{
		{Name: "up", Phase: plan.Rising, Ramp: 30 * time.Second, Hold: 30 * time.Second, Level: level(3000, 0)},
		{Name: "more users", Phase: plan.Connections, Ramp: 30 * time.Second, Hold: 30 * time.Second, Level: level(4500, 3000)},
	}
}

// All workers together do what the plan says, once.
func TestTheWorkersShareTheWork(t *testing.T) {
	core, err := plan.New(plan.Pilot, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for name, line := range map[string]plan.Timeline{"with phases": axes(), "without": core[4:8]} {
		t.Run(name, func(t *testing.T) {
			plays := offline(t, line, 15, 3)
			perWorker := make([]int, len(plays))
			messages := 0
			for i, c := range commands(line, plays[0].start) {
				for n := Number(c.Base); n < Number(c.Base+c.Stage.Sent(c.Before, c.Stage.Length())); n++ {
					after, _ := c.Stage.When(c.Before, max(float64(n)-c.Base, 0))
					at := &part{Command: c}
					var first fleet.Message
					writers := 0
					for w, p := range plays {
						m := p.message(n, c.Start.Add(after), at)
						if w == 0 {
							first = m
						}
						if m != first {
							t.Fatalf("message %d of stage %d is %+v for worker %d and %+v for the first", n, i, m, w, first)
						}
						if _, own := p.index[m.From]; own {
							writers++
							perWorker[w]++
						}
					}
					if writers != 1 {
						t.Fatalf("message %d is written by %d workers", n, writers)
					}
					messages++
				}
			}
			if want := int(Number(line.Messages())); messages != want {
				t.Errorf("%d messages, want %d", messages, want)
			}

			const seconds, users = 10_000, 50_000
			phases := plays[0].setup.Shape.Turn > 0
			for _, h := range habits {
				all, most := 0, 0
				for w, p := range plays {
					n := p.extras.due(h, users, seconds*time.Second)
					all += n
					if !h.toggle { // the few groups are not spread evenly
						most = max(most, n)
					}
					if phases && w >= 15 && n > 0 && !h.toggle {
						t.Errorf("%s: worker %d has only callers, and should do it %d times", h.name, w, n)
					}
				}
				want := h.often * users / 100_000 * seconds
				if math.Abs(float64(all)-want) > float64(len(plays)) || float64(most) > want/15+1 {
					t.Errorf("%s: %d times in all and %d times by one worker, want %.0f in all", h.name, all, most, want)
				}
			}
		})
	}
}

// More users who are only connected change nothing for the others.
func TestTheWritersStayWhenOnlyTheUsersGrow(t *testing.T) {
	level := plan.Level{Users: 3000, Senders: 600, Sends: 300}
	more := level
	more.Users, more.Active = 4500, 3000
	stage := func(l plan.Level) plan.Timeline {
		return plan.Timeline{{Name: "x", Phase: plan.Connections, Hold: time.Minute, Level: l}, {Name: "peak", Hold: time.Second, Level: more}}
	}
	few, many := offline(t, stage(level), 3, 0)[0], offline(t, stage(more), 3, 0)[0]
	at := &part{Command: Command{Stage: plan.Stage{Hold: time.Minute}}}
	directs, waiting := 0, 0
	for n := uint64(3000); n < 18_000; n++ { // nobody writes in the first ten seconds
		after := time.Duration(n) * time.Second / 300
		a, b := few.message(n, few.start.Add(after), at), many.message(n, many.start.Add(after), at)
		if a != b {
			t.Fatalf("message %d changes from %+v to %+v", n, a, b)
		}
		for _, u := range few.setup.Shape.Recipients(a) {
			if u >= 3000 && u < 4500 {
				t.Fatalf("message %d goes to %d, who is only connected", n, u)
			}
		}
		if a.Group < 0 {
			if directs++; a.To >= 4500 {
				waiting++
			}
		}
	}
	if share := float64(waiting) / float64(directs); share < 0.09 || share > 0.11 {
		t.Errorf("%.3f of the direct messages wait for somebody", share)
	}
	if l := many.track.Level(time.Now()); many.residents(l)+many.rota.Guests(l.Crowd()) != 4500 || few.rota.Guests(3000) == 0 {
		t.Errorf("%d users and %d guests, want 4500 in all", many.residents(l), many.rota.Guests(l.Crowd()))
	}
}

// Each worker goes through the messages of all workers, to find its own. This is
// what the others cost, at any rate.
func BenchmarkMessagesOfOthers(b *testing.B) {
	level := plan.Level{Users: 250_000, Senders: 125_000, Sends: 60_000}
	line := plan.Timeline{{Name: "all", Phase: plan.Throughput, Hold: time.Hour, Level: level}}
	shape := fleet.ShapeFor(line, 7, 15, 3)
	start := time.Now().Add(-time.Hour) // so that nothing has to wait
	p := &play{setup: Setup{Shape: shape}, start: start, track: newTrack(), lastTick: -1, rota: shape.Rota()}
	if err := p.track.add(commands(line, start)); err != nil {
		b.Fatal(err)
	}
	ctx, stop := context.WithCancel(b.Context())
	defer stop()
	n := 0
	b.ResetTimer()
	p.track.events(ctx, func(k uint64, due time.Time, at *part) {
		if shape.Owner(p.message(k, due, at).From) == 0 {
			n++
		}
		if k == uint64(b.N) {
			p.track.end()
		}
	})
}
