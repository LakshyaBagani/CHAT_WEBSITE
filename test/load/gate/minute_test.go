package gate

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

const perWindow = 1010 // 101 messages a second: a hundredth of the goal

// aHold has full minutes in which everything is as the goal asks, and what Connection
// says about its connections.
func aHold(minutes int) ([]stats.Window, []Waiting) {
	var windows []stats.Window
	var connected []Waiting
	for i := range minutes * minute {
		w := stats.Window{
			Index:  i,
			Counts: map[string]int64{phone.Due: perWindow, phone.Sent: perWindow, phone.Confirmed: perWindow, phone.OfStage: perWindow},
			Gauges: map[string]int64{"online": 2010},
			Times: map[string]stats.Dist{
				phone.SincePlan: values(perWindow, 40*time.Millisecond, 0, 0), phone.Tick: values(perWindow, 30*time.Millisecond, 0, 0),
			},
		}
		for _, second := range phone.Seconds {
			w.Counts[second] = perWindow / 10
		}
		windows = append(windows, w)
		connected = append(connected, Waiting{At: time.Duration(i)*stats.Width + 5*time.Second, N: 2010})
	}
	return windows, connected
}

func evenly(from, to time.Duration) float64 { return (to - from).Seconds() * perWindow / 10 }

func TestEveryMinuteMustMeetTheGoal(t *testing.T) {
	type hold struct {
		w []stats.Window
		c []Waiting
	}
	for name, c := range map[string]struct {
		change func(h *hold)
		fails  []string
		tool   bool // it is the tool that did not do its part
	}{
		"all is well": {func(*hold) {}, nil, false},
		"one minute has fewer, the average has enough": {func(h *hold) {
			h.w[7].Counts[phone.OfStage] -= 200
			h.w[2].Counts[phone.OfStage] += 200
		}, []string{"messages confirmed"}, false},
		"what was written before the hold is no part of it": {func(h *hold) {
			h.w[6].Counts[phone.Confirmed] += 5000 // the backlog comes back
			h.w[6].Counts[phone.OfStage] -= 100
		}, []string{"messages confirmed"}, false},
		"the tool did not send": {func(h *hold) { h.w[8].Counts[phone.Sent] -= 150 }, []string{"messages sent"}, false},
		"some never came": {func(h *hold) {
			h.w[9].Times[phone.SincePlan] = values(perWindow-10, 40*time.Millisecond, 0, 0)
		}, []string{"within two seconds"}, false},
		"more than one of a hundred never came": {func(h *hold) {
			h.w[9].Times[phone.SincePlan] = values(perWindow-70, 40*time.Millisecond, 0, 0)
		}, []string{"within two seconds", "since the plan p99"}, false},
		"some phones were cut off by the tool": {func(h *hold) {
			h.w[9].Times[phone.SincePlan] = values(perWindow-10, 40*time.Millisecond, 0, 0)
			h.w[9].Counts[phone.CutOff] = 10
		}, nil, false},
		"fewer than those that are missing": {func(h *hold) {
			h.w[9].Times[phone.SincePlan] = values(perWindow-20, 40*time.Millisecond, 0, 0)
			h.w[9].Counts[phone.CutOff] = 10
		}, []string{"within two seconds"}, false},
		"some were slow": {func(h *hold) {
			h.w[9].Times[phone.SincePlan] = values(perWindow, 40*time.Millisecond, 100, 400*time.Millisecond)
		}, []string{"since the plan p99"}, false},
		"users are away for a moment": {func(h *hold) { h.w[10].Gauges["online"] = 1999 }, []string{"users connected"}, false},
		"Connection counts fewer":     {func(h *hold) { h.c[10].N = 1999 }, []string{"Connection counts"}, false},
		"nobody has asked Connection": {func(h *hold) { h.c = h.c[:6] }, []string{"Connection counts"}, true},
	} {
		h := hold{}
		h.w, h.c = aHold(2)
		c.change(&h)
		list := Hold{Last: 2 * minute, Connected: h.c, Planned: evenly}.Minutes(h.w)
		if len(list) != 2 {
			t.Fatalf("%s: %d minutes", name, len(list))
		}
		failed := Failed(JudgeMinutes(list, Each{Users: 2000, Confirmed: 100}, Goals))
		if len(c.fails) == 0 {
			if len(failed) != 0 || list[0].Missed != "" || list[1].Missed != "" {
				t.Errorf("%s: %+v", name, failed)
			}
			continue
		}
		// The first says how many minutes were not good.
		if len(failed) != 1+len(c.fails) || !strings.HasPrefix(failed[0].Name, "full minutes that missed a goal") || failed[0].Value != 1 {
			t.Errorf("%s: %+v", name, failed)
			continue
		}
		for i, x := range failed[1:] {
			if !strings.Contains(x.Name, c.fails[i]) || !strings.Contains(x.Name, "from 60 s on") || x.Tool != c.tool {
				t.Errorf("%s: %+v, want %q", name, x, c.fails[i])
			}
			if list[0].Missed != "" || !strings.Contains(list[1].Missed, c.fails[i]) {
				t.Errorf("%s: the minutes say %q and %q", name, list[0].Missed, list[1].Missed)
			}
		}
	}
}

// A minute is missed although all others are good and the whole hold would pass: this is
// the hole that two minutes of a real run went through.
func TestOneBadMinuteAmongGoodOnes(t *testing.T) {
	w, _ := aHold(13)
	slow := values(perWindow, 30*time.Millisecond, 100, 400*time.Millisecond) // a tenth of ten seconds
	w[40].Times[phone.SincePlan], w[40].Times[phone.Tick] = slow, slow
	if p := Times(w, phone.Tick).Millis(0.99); p > 250 {
		t.Fatalf("the whole hold has %.0f ms", p)
	}
	list := Hold{Last: len(w), Planned: evenly}.Minutes(w)
	failed := Failed(JudgeMinutes(list, Each{Present: 1990, Confirmed: 100}, Goals))
	if len(failed) != 2 || failed[0].Value != 1 || failed[0].Tool || !strings.Contains(failed[1].Name, "p99 (from 360 s on)") {
		t.Errorf("%+v", failed)
	}
	for i, m := range list {
		if (m.Missed != "") != (i == 6) {
			t.Errorf("minute %d: %q", i+1, m.Missed)
		}
	}
}

// Nobody knows what happened in a minute without numbers, so it is never good.
func TestAMinuteWithoutNumbersIsNotKnown(t *testing.T) {
	for name, c := range map[string]struct {
		change func(w []stats.Window) []stats.Window
		gone   int // windows
		minute int
	}{
		"the last ones never came": {func(w []stats.Window) []stats.Window { return w[:2*minute] }, 6, 2},
		"one of them never came":   {func(w []stats.Window) []stats.Window { return w[:3*minute-1] }, 1, 2},
		"one in the middle":        {func(w []stats.Window) []stats.Window { return append(w[:8:8], w[9:]...) }, 1, 1},
		"nobody was there":         {func(w []stats.Window) []stats.Window { w[3] = stats.Window{Index: 3}; return w }, 1, 0},
	} {
		w, seen := aHold(3)
		list := Hold{Last: len(w), Connected: seen, Planned: evenly}.Minutes(c.change(w))
		failed := Failed(JudgeMinutes(list, Each{Users: 2000, Confirmed: 100}, Goals))
		if len(list) != 3 || len(failed) != 1 || !strings.HasPrefix(failed[0].Name, "full minutes without numbers") || failed[0].Value != 1 {
			t.Errorf("%s: %+v", name, failed)
			continue
		}
		for i, m := range list {
			if bad := i == c.minute; bad != strings.HasPrefix(m.Missed, "not known") || bad != (m.Unknown == c.gone) || !bad && m.Missed != "" {
				t.Errorf("%s: minute %d: %+v", name, i+1, m)
			}
		}
	}
}

// The last users of a ramp get ten seconds to connect. Later, and in a hold without a
// ramp before it, they must be there at every moment.
func TestTheLastUsersOfARampMayStillConnect(t *testing.T) {
	for name, c := range map[string]struct {
		connecting bool
		window     int
		good       bool
	}{
		"at the beginning":              {true, 0, true},
		"ten seconds later":             {true, 1, false},
		"in the second minute":          {true, 6, false},
		"nobody connects in this stage": {false, 0, false},
	} {
		w, seen := aHold(2)
		w[c.window].Gauges["online"], seen[c.window].N = 1500, 1500
		list := Hold{Last: len(w), Connecting: c.connecting, Connected: seen, Planned: evenly}.Minutes(w)
		for _, each := range []Each{{Users: 2000, Confirmed: 100}, {Present: 1990, Confirmed: 100}} {
			if failed := Failed(JudgeMinutes(list, each, Goals)); (len(failed) == 0) != c.good {
				t.Errorf("%s, %+v: %+v", name, each, failed)
			}
		}
	}
	// Who is away for a few seconds on purpose is not missing, but is not connected either.
	w, seen := aHold(1)
	w[3].Gauges["online"], w[3].Gauges[phone.Resting] = 1900, 110
	list := Hold{Last: len(w), Connected: seen, Planned: evenly}.Minutes(w)
	if failed := Failed(JudgeMinutes(list, Each{Present: 1990, Confirmed: 100}, Goals)); len(failed) != 0 {
		t.Errorf("%+v", failed)
	}
	if failed := Failed(JudgeMinutes(list, Each{Users: 1990, Confirmed: 100}, Goals)); len(failed) == 0 {
		t.Error("people who are not connected were counted")
	}
}

// The slowest are those that never came. Without them, a backend that loses what is slow
// would look faster than one that answers late.
func TestWhatNeverCameIsSlow(t *testing.T) {
	d := values(980, 40*time.Millisecond, 0, 0)
	if p := censored(d, 0, 0.99); p > 45 {
		t.Errorf("all came: %v ms", p)
	}
	if p := censored(d, 20, 0.99); !math.IsInf(float64(p), 1) {
		t.Errorf("2%% never came: %v ms", p)
	}
	if p := censored(d, 20, 0.95); p > 45 {
		t.Errorf("2%% never came, and the 95th of a hundred is %v ms", p)
	}
	if p := censored(stats.Dist{}, 5, 0.5); !math.IsInf(float64(p), 1) {
		t.Errorf("nothing came: %v ms", p)
	}
	var h stats.Histogram
	for i := range 1000 {
		h.Add(int64(i+1) * 1000) // 1 to 1000 ms
	}
	// 1,000 times and 250 missing ones: the middle is the 625th.
	if p := float64(censored(h.Dist(), 250, 0.5)); math.Abs(p-625) > 25 {
		t.Errorf("the middle is %v ms", p)
	}
}

func TestMinutesOfAHold(t *testing.T) {
	w, c := aHold(3)
	// It begins 20 seconds late and ends 10 seconds early: two full minutes.
	hold := Hold{First: 2, Last: 17, Connected: c, Planned: evenly}
	w[3].Counts[phone.Seconds[4]] = 7
	w[8].Counts[phone.TooLate], w[8].Counts[phone.Retried], w[8].Counts[phone.Refused] = 3, 5, 2
	list := hold.Minutes(w)
	if len(list) != 2 || list[0].From != 20 || list[1].From != 80 || list[0].Planned != 6060 || list[0].Confirmed != 6060 {
		t.Fatalf("%+v", list)
	}
	if list[0].Slowest != 7 || list[1].Slowest != 101 || list[1].Late != 3 || list[1].Retried != 5 || list[1].Refused != 2 {
		t.Errorf("%+v", list)
	}
	if checks := JudgeMinutes(nil, Each{}, Goals); len(checks) != 0 {
		t.Errorf("no minute, but %+v", checks)
	}
}
