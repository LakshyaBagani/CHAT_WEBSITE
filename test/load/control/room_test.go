package control

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

func TestCaps(t *testing.T) {
	place := func(c site.Caps) *site.Site {
		s := &site.Site{Caps: c, Admin: site.Admin{Connection: make([]string, 12)}}
		for range 10 {
			s.Workers = append(s.Workers, site.Worker{Role: site.Chat})
		}
		s.Workers = append(s.Workers, site.Worker{Role: site.Media}, site.Worker{Role: site.Media})
		return s
	}
	for name, c := range map[string]struct {
		caps   site.Caps
		spread float64
		want   search.Room
	}{
		"nothing is known":    {site.Caps{}, 1, search.Room{}},
		"the servers":         {site.Caps{ServerUsers: 1000, WorkerUsers: 5000}, 1, search.Room{Users: 11760}},
		"not spread evenly":   {site.Caps{ServerUsers: 1000, WorkerUsers: 5000}, 1.2, search.Room{Users: 9800}},
		"the workers":         {site.Caps{ServerUsers: 1000, WorkerUsers: 1000}, 1.1, search.Room{Users: 9800}},
		"only the workers":    {site.Caps{WorkerUsers: 1000}, 3, search.Room{Users: 9800}},
		"messages":            {site.Caps{WorkerSends: 100}, 1, search.Room{Sends: 980}},
		"calls, with a room":  {site.Caps{WorkerCalls: 100}, 1, search.Room{Calls: 95}},
		"no place for a call": {site.Caps{WorkerCalls: 1}, 1, search.Room{Calls: 1}},
	} {
		if got := caps(place(c.caps), fleet.Shape{Rooms: 1}, c.spread); got != c.want {
			t.Errorf("%s: %+v, want %+v", name, got, c.want)
		}
	}
}

func TestReasonsForNoMoreLoad(t *testing.T) {
	now := time.Now()
	old := func(before, last float64) []gate.Waiting {
		return []gate.Waiting{{At: 0, N: 99}, {At: time.Minute, N: before}, {At: 90 * time.Second, N: 99}, {At: 2 * time.Minute, N: last}}
	}
	for name, c := range map[string]struct{ why, want string }{
		"no end":                    {late(now, time.Time{}, time.Hour), ""},
		"time is left":              {late(now, now.Add(2*time.Hour), time.Hour), ""},
		"only the recovery fits":    {late(now, now.Add(time.Hour), time.Hour), "the time is over"},
		"new numbers":               {stale(time.Minute), ""},
		"old numbers":               {stale(61 * time.Second), "61 s old"},
		"no numbers":                {stale(now.Sub(time.Time{})), "no numbers yet"},
		"the disks last":            {fills(3*time.Hour, 2*time.Hour), ""},
		"the disks do not last":     {fills(time.Hour, 2*time.Hour), "full in 60 minutes"},
		"nothing waits":             {piles(nil), ""},
		"nothing waits for long":    {piles(old(1, 9)), ""},
		"waiting work gets less":    {piles(old(40, 30)), ""},
		"waiting work stays":        {piles(old(30, 30)), "waited for 30 s"},
		"nobody knows its past":     {piles(old(30, 30)[2:]), ""},
		"all can catch up":          {behind(100_000, 100, 0, 0), ""},
		"too many people":           {behind(120_000, 100, 0, 0), "need 20 minutes"},
		"copies without a rate":     {behind(100, 100, 1e9, 0), ""},
		"copies that can be had":    {behind(100, 100, 1e6, 1000), ""},
		"copies that cannot be had": {behind(100, 100, 1.2e6, 1000), "1200000 waiting copies"},
	} {
		if (c.why == "") != (c.want == "") || !strings.Contains(c.why, c.want) {
			t.Errorf("%s: %q, want %q", name, c.why, c.want)
		}
	}
}

func TestRoom(t *testing.T) {
	value := func(v float64) *monitor.Value { x := monitor.Value(v); return &x }
	for name, c := range map[string]struct {
		change func(r *run)
		want   search.Ceiling
	}{
		"all is well":                  {func(*run) {}, ""},
		"no money":                     {func(r *run) { r.Money = purse{} }, search.Money},
		"no time":                      {func(r *run) { r.End = time.Now().Add(time.Second) }, search.Clock},
		"old numbers":                  {func(r *run) { r.quest.seen = time.Now().Add(-2 * time.Minute) }, search.Safety},
		"never any numbers":            {func(r *run) { r.quest.seen = time.Time{} }, search.Safety},
		"they were old when they came": {func(r *run) { r.quest.state.Age = 61 }, search.Safety},
		"a disk":                       {func(r *run) { r.quest.state.DiskLeft = value(600) }, search.Safety},
		"a disk that lasts":            {func(r *run) { r.quest.state.DiskLeft = value(6000) }, ""},
		"work that waits":              {func(r *run) { r.quest.oldest = []gate.Waiting{{At: 0, N: 20}, {At: time.Minute, N: 25}} }, search.Safety},
		"people who are away":          {func(r *run) { r.manifest.Shape.Pool = 200_000 }, search.Safety},
		"copies that wait": {func(r *run) {
			r.Site.Caps.CatchUpCopies, r.quest.waits, r.quest.used.Messages = 10, 0.5, 50_000
		}, search.Safety},
		"copies that were fetched": {func(r *run) {
			r.Site.Caps.CatchUpCopies, r.quest.waits, r.quest.used.Messages, r.quest.fetched = 10, 0.5, 50_000, 20_000
		}, ""},
	} {
		r := questing(t, &script{}, time.Minute, hold("first", plan.Rising, 5, 5*time.Minute))
		r.timeline = plan.Timeline{{Hold: time.Hour}, home}
		r.Watch, r.quest.seen = &seer{}, time.Now()
		c.change(r)
		if got := r.room(); got.Ceiling != c.want || (got.Full == "") != (c.want == "") {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

// A tenth of the people who get messages is never online.
func TestCopiesThatWait(t *testing.T) {
	timeline := plan.Timeline{{Level: level(10_000, 2000, 200), Hold: time.Minute}}
	if got := waits(fleet.ShapeFor(timeline, 3, 2, 0), timeline.Peak()); got < 0.3 || got > 0.7 {
		t.Errorf("%.2f copies of each message wait", got)
	}
	if got := waits(fleet.Shape{Users: 2}, level(2, 2, 1)); got != 0 {
		t.Errorf("%.2f copies wait although nobody is away", got)
	}
}

// ledger has a forecast that only the notes look at.
type ledger struct {
	purse

	over  string
	asked budget.Used
	end   time.Time
}

func (l *ledger) Over(_, end time.Time, u budget.Used) string {
	l.asked, l.end = u, end
	return l.over
}

// More than was hoped is written down once, and nothing slows down.
func TestTheNoteAboutTheMoney(t *testing.T) {
	r := questing(t, &script{}, 25*time.Second, hold("first", plan.Rising, 5, 5*time.Minute))
	l := &ledger{purse: purse{time.Now().Add(time.Hour)}}
	r.Money = l
	r.seen(20, 1)
	r.window(stats.Window{Index: 1, Counts: map[string]int64{"bytes_up": 300, "bytes_down": 500}})
	r.afford()
	l.over = "101 USD, and 100 were planned"
	for range 3 {
		if room := r.room(); room.Full != "" {
			t.Errorf("%+v", room)
		}
	}
	_ = r.out.close()
	raw, err := os.ReadFile(filepath.Join(r.out.dir, DecisionsFile))
	if n := strings.Count(string(raw), l.over); n != 1 || err != nil {
		t.Errorf("it is written %d times, %v", n, err)
	}
	if l.asked.FileBytes != 800 || !l.asked.At.Equal(r.start.Add(20*time.Second)) {
		t.Errorf("%+v", l.asked)
	}
}

func TestExtraTime(t *testing.T) {
	long, now := plan.Timeline{{Hold: 40 * time.Minute}, home}, time.Now()
	for name, c := range map[string]struct {
		extra, ago, end time.Duration // end: after the start, or 0
		want, over      time.Duration // over: since the start
	}{
		"all of it":                {time.Hour, 0, 0, time.Hour, long.Length()},
		"the end does not move":    {time.Hour, 0, 50 * time.Minute, 50*time.Minute - long.Length(), long.Length()},
		"there is none":            {time.Hour, 0, 30 * time.Minute, 0, 30 * time.Minute},
		"after the plan":           {time.Hour, 45 * time.Minute, 0, time.Hour, 45*time.Minute + long.Length()},
		"after the plan, at last":  {time.Hour, 70 * time.Minute, 0, time.Hour, time.Hour + long.Length()},
		"after the plan, with end": {time.Hour, 45 * time.Minute, 70 * time.Minute, 70*time.Minute - long.Length(), 70 * time.Minute},
	} {
		r := questing(t, &script{}, c.ago)
		r.timeline, r.Extra, r.start = long, c.extra, now.Add(-c.ago)
		if c.end > 0 {
			r.End = r.start.Add(c.end)
		}
		r.manifest.Extra = r.extra()
		if over := r.over().Sub(r.start); r.manifest.Extra != c.want || (over-c.over).Abs() > time.Second {
			t.Errorf("%s: %v more, over after %v", name, r.manifest.Extra, over)
		}
	}
}
