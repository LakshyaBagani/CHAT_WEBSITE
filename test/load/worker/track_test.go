package worker

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// commands puts a timeline on the clock.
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

func TestEveryMessageHasItsMoment(t *testing.T) {
	timeline, err := plan.New(plan.Small, plan.Options{Break: true, Seed: 4})
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now().Add(time.Second)
		all := commands(timeline, start)
		track := newTrack()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		next, late := uint64(0), time.Duration(0)
		inStage := make([]float64, len(all))
		go track.events(ctx, func(n uint64, due time.Time, p *part) {
			if n != next {
				t.Errorf("message %d comes after %d", n, next)
			}
			next = n + 1
			late = max(late, time.Since(due))
			if time.Now().Before(due) {
				t.Errorf("message %d is early", n)
			}
			inStage[p.Index]++
		})
		// The controller sends each stage some seconds before it starts, and
		// chained ones together.
		for i := 0; i < len(all); {
			j := i + 1
			for j < len(all) && all[j].Stage.Chained {
				j++
			}
			time.Sleep(time.Until(all[i].Start.Add(-5 * time.Second)))
			if err := track.add(all[i:j]); err != nil {
				t.Fatal(err)
			}
			i = j
		}
		time.Sleep(time.Until(start.Add(timeline.Length() + time.Second)))
		synctest.Wait()
		if want := Number(timeline.Messages()); next != want {
			t.Errorf("%d messages, want %d: %v", next, want, inStage)
		}
		if late > 2*time.Millisecond {
			t.Errorf("a message was %v late", late)
		}
		if inStage[0] != 48 {
			t.Errorf("the pair has written %v messages in four minutes, want 48", inStage[0])
		}
		if l := track.Level(start.Add(time.Hour)); l != timeline[len(timeline)-1].Level {
			t.Errorf("after the end: %+v", l)
		}
	})
}

func TestTrackIsChangedWhileItRuns(t *testing.T) {
	hold := func(name string, length time.Duration, sends float64) plan.Stage {
		return plan.Stage{Name: name, Hold: length, Level: plan.Level{Users: 100, Senders: 100, Sends: sends}}
	}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		track := newTrack()
		var seen []uint64
		var stages []int
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go track.events(ctx, func(n uint64, _ time.Time, p *part) {
			seen = append(seen, n)
			if len(stages) == 0 || stages[len(stages)-1] != p.Index {
				stages = append(stages, p.Index)
			}
		})
		first := commands(plan.Timeline{hold("a", 10*time.Second, 10), hold("b", 10*time.Second, 50), hold("c", 10*time.Second, 50)}, start)
		if err := track.add(first); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		// The end comes in the middle of the first stage: the others never start.
		stop := Command{Index: 7, Stage: hold("end", 10*time.Second, 1), Start: start.Add(7 * time.Second), Base: 70}
		for range 2 {
			if err := track.add([]Command{stop}); err != nil {
				t.Fatal(err)
			}
		}
		if n := track.Level(start.Add(8 * time.Second)).Sends; n != 1 {
			t.Errorf("%v messages a second after the end", n)
		}
		time.Sleep(20 * time.Second)
		synctest.Wait()
		if !slices.Equal(stages, []int{0, 7}) || len(seen) != 80 || seen[79] != 79 {
			t.Errorf("stages %v, %d messages", stages, len(seen))
		}
		track.end()
		synctest.Wait()
		if track.add(first) == nil {
			t.Error("a stage was added after the end")
		}
	})
}
