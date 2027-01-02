package worker

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// However slow the backend is, it gets the messages of the plan at their times. If people
// waited for their answers before they wrote more, a slow backend would get less load, only
// few messages would be slow, and it would look healthy.
func TestASlowBackendGetsTheSameLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a minute and a half")
	}
	t.Parallel()
	const (
		rate  = 30 // messages a second
		first = 2  // window of the minute that is looked at
		six   = int(time.Minute / stats.Width)
	)
	for name, c := range map[string]struct {
		faults fake.Faults
		from   time.Duration // after the start of the minute
		long   time.Duration
		good   bool // the minute meets the goals
		free   bool // nothing is said about that
		again  bool // phones must ask a second time
		late   int64
	}{
		"as it should be": {good: true},
		// More than the two seconds that a message may take.
		"every answer takes 3 seconds": {faults: fake.Faults{Slow: 3 * time.Second}, long: time.Minute, late: 50 * rate},
		// All that is planned in these seconds is late, and not only one message of each person.
		"it stands still for 5 seconds": {faults: fake.Faults{Slow: 5 * time.Second}, from: 20 * time.Second, long: 5 * time.Second, late: 4 * rate},
		// The phone asks again after 10 seconds. Then there are two answers to one message.
		"answers come after the second try": {faults: fake.Faults{Slow: 12 * time.Second}, long: time.Minute, again: true, late: 40 * rate},
		"answers are lost":                  {faults: fake.Faults{Mute: 20}, long: time.Minute, free: true, again: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			crowd := plan.Level{Users: 60, Senders: 50, Sends: rate}
			before := plan.Level{Users: 60, Senders: 50, Sends: 2}
			line := plan.Timeline{
				{Name: "arrive", Phase: plan.Rising, Hold: time.Duration(first) * stats.Width, Level: before},
				{Name: "all", Phase: plan.Confirmed, Hold: time.Minute + stats.Width, Level: crowd},
			}
			shape := fleet.ShapeFor(line, 4, 2, 0)
			shape.Daily = true
			b := fake.New()
			newer := crewWith(t, shape, talk.Daily(4), b)
			newer.follow(line[0])
			end := newer.follow(line[1])
			begin := newer.start.Add(line[0].Length())
			if c.long > 0 {
				timers := []*time.Timer{
					time.AfterFunc(time.Until(begin.Add(c.from)), func() { b.Break(c.faults) }),
					time.AfterFunc(time.Until(begin.Add(c.from+c.long)), func() { b.Break(fake.Faults{}) }),
				}
				defer func() {
					for _, x := range timers {
						x.Stop()
					}
				}()
			}
			newer.sleep(end)
			r, windows := newer.finish()
			want := int64(Number(newer.base))

			// The plan: every message is written in its window, and soon after its time.
			for i := first; i < first+six; i++ {
				if n := windows[i].Counts[phone.Due]; n != rate*int64(stats.Width/time.Second) {
					t.Errorf("window %d has %d messages of the plan", i, n)
				}
			}
			if behind := gate.Times(windows, phone.Behind).Millis(0.99); behind > 1000 {
				t.Errorf("the tool itself was %.0f ms late", behind)
			}
			// Each message counts once: when it is planned, sent and confirmed.
			for _, kind := range []string{phone.Due, phone.Sent, phone.Confirmed} {
				if n := sum(windows, kind); n != want {
					t.Errorf("%s: %d, and the plan has %d", kind, n, want)
				}
			}
			if r.Verdict != audit.Pass || r.Planned != want || r.Confirmed != want {
				t.Errorf("the audit: %+v", r)
			}
			if n := sum(windows, "skipped"); n != 0 {
				t.Errorf("the tool has left out %d messages", n)
			}
			// Who leaves while an answer is on its way asks again at the next visit, so a slow
			// backend gets a few of them too.
			if n := sum(windows, phone.Retried); c.again && n == 0 || c.good && n > 0 {
				t.Errorf("%d messages were sent again", n)
			}

			// What is late counts as missed, and the minute is not good.
			minute := gate.Hold{
				First: first, Last: first + six, Connected: []gate.Waiting{{At: time.Duration(first) * stats.Width, N: 60}},
				Planned: func(from, to time.Duration) float64 { return rate * (to - from).Seconds() },
			}.Minutes(windows)
			if len(minute) != 1 {
				t.Fatalf("%d minutes", len(minute))
			}
			if late := minute[0].Due - minute[0].InTime; late < c.late {
				t.Errorf("only %d of %d messages are late", late, minute[0].Due)
			}
			limits := gate.Goals
			limits.Tick, limits.FirstTry = time.Second, 0.98 // a busy machine must not decide this test
			failed := gate.Failed(gate.JudgeMinutes(minute, gate.Each{Users: 50, Confirmed: 0.95 * rate}, limits))
			var names []string
			for _, x := range failed {
				names = append(names, x.Name)
			}
			all := strings.Join(names, ", ")
			switch {
			case c.free:
			case c.good && all != "":
				t.Errorf("a healthy backend fails: %v", failed)
			case !c.good && (!strings.Contains(all, "within two seconds after the plan") || !strings.Contains(all, "since the plan p99")):
				t.Errorf("a slow backend looks healthy: only %q fail in %+v", all, minute[0])
			}
			if p := float64(minute[0].P99); !c.good && !c.free && !math.IsInf(p, 1) {
				t.Errorf("p99 is %.0f ms, although more than one of a hundred took longer than two seconds", p)
			}
		})
	}
}
