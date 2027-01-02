package gate

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/calls"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// values makes a distribution of n values, of which some are bad.
func values(n int, good time.Duration, bad int, worst time.Duration) stats.Dist {
	var h stats.Histogram
	for i := range n {
		if i < bad {
			h.Add(worst.Microseconds())
		} else {
			h.Add(good.Microseconds())
		}
	}
	return h.Dist()
}

func share(n int, part float64) stats.Dist {
	var h stats.Histogram
	for range n {
		h.Add(int64(part * calls.LossUnit))
	}
	return h.Dist()
}

// healthy is a minute with 1,000 users, 20 messages a second and three kinds of
// calls.
func healthy() ([]stats.Window, Want) {
	var windows []stats.Window
	for i := range 6 {
		w := stats.Window{
			Index:  i,
			Counts: map[string]int64{"due": 200, "sent": 200, "first_try": 200},
			Gauges: map[string]int64{"online": 1000},
			Times: map[string]stats.Dist{
				"behind": values(200, time.Millisecond, 0, 0), "lag": values(200, time.Millisecond, 0, 0), "tick": values(200, 40*time.Millisecond, 0, 0),
				"direct": values(160, 80*time.Millisecond, 0, 0), "group": values(300, 200*time.Millisecond, 0, 0),
			},
		}
		for k, n := range map[string]int64{"direct_audio": 300, "turn_audio": 100, "group_audio": 5} {
			w.Counts["call_active_ms_"+k] = n * 9990
			w.Counts["media_bytes_"+k] = int64(float64(n*9990) / 8 * calls.Rate(fleet.Cohort(k)))
			w.Counts["call_tried_"+k], w.Counts["call_ok_"+k], w.Counts["call_ended_"+k] = n/10+1, n/10+1, n/10+1
			w.Times["call_setup_"+k] = values(int(n/10+1), 400*time.Millisecond, 0, 0)
			w.Times["loss_"+k] = share(int(4*n), 0.001)
			w.Times["jitter_"+k] = values(int(4*n), 3*time.Millisecond, 0, 0)
		}
		windows = append(windows, w)
	}
	return windows, Want{
		Level: plan.Level{Users: 1000, Senders: 200, Sends: 20}, Messages: 1200,
		Cohorts: map[fleet.Cohort]int{fleet.DirectAudio: 300, fleet.RelayAudio: 100, fleet.GroupAudio: 5, fleet.DirectVideo: 0},
	}
}

func TestJudge(t *testing.T) {
	for name, c := range map[string]struct {
		change func(w []stats.Window)
		fails  []string // parts of the names of the checks, in order
	}{
		"healthy":           {func([]stats.Window) {}, nil},
		"users are missing": {func(w []stats.Window) { each(w, func(w stats.Window) { w.Gauges["online"] = 980 }) }, []string{"users online"}},
		"the tool sends users away": {func(w []stats.Window) {
			each(w, func(w stats.Window) { w.Gauges["online"], w.Gauges["resting"] = 980, 15 })
		}, nil},
		"more are away than it has sent": {func(w []stats.Window) {
			each(w, func(w stats.Window) { w.Gauges["online"], w.Gauges["resting"] = 960, 15 })
		}, []string{"users online"}},
		"one of 1,200 is late":     {func(w []stats.Window) { w[0].Counts["first_try"]-- }, nil},
		"three of 1,200 are late":  {func(w []stats.Window) { w[0].Counts["first_try"] -= 3 }, []string{"confirmed on the first try"}},
		"ticks are slow":           {func(w []stats.Window) { w[1].Times["tick"] = values(200, 40*time.Millisecond, 20, time.Second) }, []string{"single tick p99"}},
		"few slow ticks":           {func(w []stats.Window) { w[1].Times["tick"] = values(200, 40*time.Millisecond, 10, time.Second) }, nil},
		"direct messages are slow": {func(w []stats.Window) { w[2].Times["direct"] = values(200, 600*time.Millisecond, 0, 0) }, []string{"direct message p99"}},
		"group messages are slow":  {func(w []stats.Window) { w[2].Times["group"] = values(200, 1100*time.Millisecond, 0, 0) }, []string{"group message p99"}},
		"a message is missing":     {func(w []stats.Window) { w[5].Counts["gaps"] = 1 }, []string{"gaps"}},
		"the tool was too slow": {func(w []stats.Window) {
			each(w, func(w stats.Window) { w.Counts["due"], w.Counts["sent"], w.Counts["first_try"] = 150, 150, 150 })
		}, []string{"messages written", "messages sent"}},
		"the tool was late":            {func(w []stats.Window) { w[0].Times["behind"] = values(200, 3*time.Second, 0, 0) }, []string{"delay of the tool itself"}},
		"huge groups are slow":         {func(w []stats.Window) { w[2].Times["huge"] = values(200, 1100*time.Millisecond, 0, 0) }, []string{"message in a huge group p99"}},
		"nobody hears the other side":  {func(w []stats.Window) { each(w, func(w stats.Window) { w.Counts["media_bytes_direct_audio"] /= 2 }) }, []string{"direct_audio media that arrives"}},
		"messages wait before sending": {func(w []stats.Window) { w[0].Times["lag"] = values(200, 3*time.Second, 0, 0) }, []string{"wait before sending"}},
		// 400 of 405 calls are good, which is 99%, but every group call has failed.
		"only the group calls fail": {func(w []stats.Window) {
			each(w, func(w stats.Window) {
				w.Counts["call_active_ms_group_audio"], w.Counts["call_ok_group_audio"], w.Counts["call_failed_group_audio"] = 0, 0, 5
				delete(w.Times, "loss_group_audio")
				delete(w.Times, "jitter_group_audio")
				delete(w.Times, "call_setup_group_audio")
			})
		}, []string{"group_audio calls active", "group_audio calls set up", "group_audio measured streams"}},
		"a relay loses packets": {func(w []stats.Window) {
			each(w, func(w stats.Window) { w.Times["loss_turn_audio"] = share(400, 0.02) })
		}, []string{"turn_audio lost packets"}},
		"calls change": {func(w []stats.Window) {
			w[2].Counts["call_active_ms_direct_audio"] -= 9000
			w[2].Counts["call_change_ms_direct_audio"] = 9000
		}, nil},
		"calls are dropped":            {func(w []stats.Window) { w[3].Counts["call_dropped_direct_audio"] = 3 }, []string{"direct_audio calls dropped"}},
		"one of few calls fails":       {func(w []stats.Window) { w[3].Counts["call_failed_group_audio"] = 1 }, nil},
		"one of few calls is dropped":  {func(w []stats.Window) { w[3].Counts["call_dropped_group_audio"] = 1 }, nil},
		"two of few calls fail":        {func(w []stats.Window) { w[3].Counts["call_failed_group_audio"] = 2 }, []string{"group_audio calls set up"}},
		"two of few calls are dropped": {func(w []stats.Window) { w[3].Counts["call_dropped_group_audio"] = 2 }, []string{"group_audio calls dropped"}},
		"calls start slowly": {func(w []stats.Window) {
			each(w, func(w stats.Window) { w.Times["call_setup_direct_audio"] = values(31, 2500*time.Millisecond, 0, 0) })
		}, []string{"direct_audio setup"}},
	} {
		t.Run(name, func(t *testing.T) {
			w, want := healthy()
			c.change(w)
			failed := Failed(Judge(w, want, Goals))
			if len(failed) != len(c.fails) {
				t.Fatalf("got %v, want %v", failed, c.fails)
			}
			for i, f := range failed {
				if !strings.Contains(f.Name, c.fails[i]) {
					t.Errorf("got %v, want %q", f, c.fails[i])
				}
				if f.Tool != (strings.Contains(f.Name, "written") || strings.Contains(f.Name, "tool")) {
					t.Errorf("%v: tool %v", f, f.Tool)
				}
			}
		})
	}
	if failed := Failed(Judge(nil, Want{}, Goals)); len(failed) != 1 || !failed[0].Tool {
		t.Error("without windows, the tool is to blame")
	}
}

// The way to the next call is only known when that has sound, so one of few calls
// can look shorter than it was.
func TestTheLastChangeOfCallsIsNotKnownYet(t *testing.T) {
	for name, c := range map[string]struct {
		windows, calls int
		missing        time.Duration
		ok             bool
	}{
		"one call for ten seconds":           {1, 1, 600 * time.Millisecond, true},
		"it is away for longer than allowed": {1, 1, 3 * time.Second, false},
		"three calls for a minute":           {6, 3, 2 * time.Second, true},
		"two of them change slowly":          {6, 3, 5 * time.Second, false},
		"many calls":                         {6, 100, 50 * time.Second, true},
		"many calls, and one is missing":     {6, 100, 61 * time.Second, false},
	} {
		var windows []stats.Window
		for i := range c.windows {
			held := time.Duration(c.calls) * stats.Width
			if i == c.windows-1 {
				held -= c.missing
			}
			windows = append(windows, stats.Window{Index: i, Counts: map[string]int64{"call_active_ms_direct_audio": held.Milliseconds()}})
		}
		checks := judgeCalls(windows, fleet.DirectAudio, c.calls, Goals)
		if got := checks[0]; !strings.HasSuffix(got.Name, "calls active") || got.OK != c.ok {
			t.Errorf("%s: %v (%v)", name, got, got.OK)
		}
	}
}

func each(windows []stats.Window, f func(w stats.Window)) {
	for _, w := range windows {
		f(w)
	}
}

func TestTroubleAndBreach(t *testing.T) {
	w, _ := healthy()
	if why := Trouble(w) + Breach(w); why != "" {
		t.Error(why)
	}
	w[0].Counts["first_try"] = 180
	if Trouble(w) == "" {
		t.Error("20 of 1,200 messages were late")
	}
	w, _ = healthy()
	each(w, func(w stats.Window) { w.Counts["sent"], w.Counts["first_try"] = 0, 0 })
	if Trouble(w) == "" {
		t.Error("nobody has a connection, so nothing is sent")
	}
	w, _ = healthy()
	w[0].Times["tick"] = values(200, 1500*time.Millisecond, 0, 0)
	if Trouble(w) == "" {
		t.Error("ticks took 1.5 seconds")
	}
	w, _ = healthy()
	w[3].Counts["unknown"] = 1
	if Breach(w) == "" {
		t.Error("nobody has written this message")
	}
}

func TestWave(t *testing.T) {
	good, _ := healthy()
	bad, _ := healthy()
	each(bad, func(w stats.Window) { w.Counts["first_try"] = 150 })
	awful, _ := healthy()
	each(awful, func(w stats.Window) { w.Counts["first_try"] = 50 })
	slow, _ := healthy()
	each(slow, func(w stats.Window) { w.Times["tick"] = values(200, 700*time.Millisecond, 0, 0) })
	empty, _ := healthy()
	each(empty, func(w stats.Window) { w.Gauges["online"] = 400 })
	wrong, _ := healthy()
	wrong[0].Counts["gaps"] = 2
	refused, _ := healthy() // a quarter of the users cannot connect
	each(refused, func(w stats.Window) { w.Counts["sent"], w.Counts["first_try"], w.Gauges["online"] = 150, 150, 750 })
	quiet, _ := healthy() // and these had nothing to write
	each(quiet, func(w stats.Window) { w.Gauges["online"] = 750 })
	for name, c := range map[string]struct {
		wave, calm []stats.Window
		want       Verdict
	}{
		"nothing happened":     {good, good, Fine},
		"some were late":       {bad, good, Slowed},
		"all were slow":        {slow, good, Slowed},
		"most were late":       {awful, good, Broken},
		"late also afterwards": {bad, bad, Broken},
		"users are gone":       {good, empty, Broken},
		"a message is missing": {wrong, good, Broken},
		"no place for all":     {refused, good, Slowed},
		"no place for some":    {quiet, good, Slowed},
	} {
		if got, why := Wave(c.wave, c.calm, 1000, 1000, Goals); got != c.want || (why == "") != (got == Fine) {
			t.Errorf("%s: %s %q, want %s", name, got, why, c.want)
		}
	}
}

func TestWhole(t *testing.T) {
	pair := []fleet.Cohort{fleet.PairAudio, fleet.PairVideo}
	run := func(change func(all []stats.Window)) Run {
		w, _ := healthy()
		each(w, func(w stats.Window) { w.Counts["copies"] = 1000 })
		w[1].Counts["call_ok_pair_audio"], w[2].Counts["call_ok_pair_video"] = 1, 1
		change(w)
		return Run{All: w, Usual: w[:5], Pair: pair}
	}
	for name, c := range map[string]struct {
		run  Run
		want []string
	}{
		"good":                   {run(func([]stats.Window) {}), nil},
		"refused in a burst":     {run(func(w []stats.Window) { w[5].Counts["refused"] = 1 }), []string{"messages refused"}},
		"no video call":          {run(func(w []stats.Window) { delete(w[2].Counts, "call_ok_pair_video") }), []string{"pair_video calls that were good"}},
		"a call has failed":      {run(func(w []stats.Window) { w[3].Counts["call_failed_pair_audio"] = 1 }), []string{"pair_audio calls that went wrong"}},
		"a call has ended early": {run(func(w []stats.Window) { w[3].Counts["call_dropped_pair_audio"] = 1 }), []string{"pair_audio calls that went wrong"}},
		"few of many calls fail": {run(func(w []stats.Window) {
			each(w, func(w stats.Window) { w.Counts["call_ok_pair_audio"] = 100 })
			w[3].Counts["call_failed_pair_audio"], w[4].Counts["call_dropped_pair_audio"] = 2, 1
		}), nil},
		"more of many calls fail": {run(func(w []stats.Window) {
			each(w, func(w stats.Window) { w.Counts["call_ok_pair_audio"] = 100 })
			w[3].Counts["call_failed_pair_audio"] = 20
		}), []string{"pair_audio calls that went wrong"}},
		"a call fails in a burst":  {run(func(w []stats.Window) { w[5].Counts["call_failed_pair_audio"] = 1 }), nil},
		"some copies come later":   {run(func(w []stats.Window) { w[5].Counts["overdue"] = 5 }), nil},
		"no answer until the end":  {func() Run { r := run(func([]stats.Window) {}); r.Unsent = 1; return r }(), []string{"messages without an answer"}},
		"many copies come later":   {run(func(w []stats.Window) { w[5].Counts["overdue"] = 50 }), []string{"copies that a connected phone"}},
		"an overload excuses that": {func() Run { r := run(func(w []stats.Window) { w[5].Counts["overdue"] = 50 }); r.Waves = true; return r }(), nil},
	} {
		failed := Failed(Whole(c.run))
		if len(failed) != len(c.want) || len(failed) == 1 && !strings.HasPrefix(failed[0].Name, c.want[0]) {
			t.Errorf("%s: %v, want %v", name, failed, c.want)
		}
	}
}

func TestCheckIsReadable(t *testing.T) {
	c := most("single tick p99", 300.5, 250, " ms")
	if got := c.String(); got != "single tick p99 is 300.5 ms, want at most 250" {
		t.Error(got)
	}
	if c := slow("x", stats.Dist{}, 0.99, time.Second); c.OK || !math.IsNaN(float64(c.Value)) {
		t.Error("no values are not good values")
	}
	for want, c := range map[string]Check{
		"users is 199990, want at least 200000":     least("users", 199_990, 200_000, ""),
		"seconds is +Inf ms, want at least 1200.5":  least("seconds", math.Inf(1), 1200.5, " ms"),
		"nobody counted is NaN, want at least 1000": least("nobody counted", math.NaN(), 1000, ""),
	} {
		if got := c.String(); got != want {
			t.Errorf("%q and not %q", got, want)
		}
	}
}
