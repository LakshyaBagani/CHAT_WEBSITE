package gate

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// Each is what every full minute of a hold must show, and not only the hold on
// average. Zero: nobody asks for it.
type Each struct {
	Users     int     // connected at every moment, for the phones and for Connection
	Present   float64 // where the plan wants them at every moment: connected, or away for a few seconds on purpose
	Confirmed float64 // messages a second that are confirmed for the first time
}

// Dispatched is the share of the planned messages that must leave in each minute.
const Dispatched = 0.99

// Hold is the part of a stage with a steady load, and what other programs know about it.
type Hold struct {
	// First is the number of its first ten seconds, and Last the one after its last ones.
	First, Last int
	// Connecting says that its last users may still be on their way in the first ten
	// seconds. All else counts from the first second on.
	Connecting bool
	Connected  []Waiting                            // what Connection has said
	Planned    func(from, to time.Duration) float64 // how many messages the plan has between two times
}

// Minute is one full minute of a hold. The times are those from the plan to the single
// tick, in milliseconds. What took more than two seconds, or never came, counts as
// slower than all others: it is never left out.
type Minute struct {
	From    float64 `json:"from_s"`
	Planned float64 `json:"planned"`
	Sent    int64   `json:"sent"`
	Due     int64   `json:"due"` // messages that the phones have taken over from the plan
	// Confirmed are those of this hold that were confirmed in this minute, each once.
	Confirmed int64 `json:"confirmed"`
	// Slowest is the second with the fewest of them.
	Slowest int64 `json:"slowest_second"`
	InTime  int64 `json:"in_time"` // of Due: confirmed within two seconds after the plan
	Late    int64 `json:"late"`    // confirmed in this minute, more than two seconds after the plan
	// CutOff are those of Due that were later only because the tool itself had taken the
	// network away from their phone, as it happens to people. The backend cannot be in time
	// for them, and they are about one in a thousand: as many as may be late.
	CutOff  int64        `json:"cut_off"`
	Retried int64        `json:"retried"`
	Refused int64        `json:"refused"`
	Users   int64        `json:"users"`             // the fewest, as the phones count them
	Present int64        `json:"present"`           // the same with those who are away on purpose
	Server  stats.Number `json:"users_server_side"` // the fewest connections, as Connection counts them
	P50     stats.Number `json:"p50_ms"`
	P95     stats.Number `json:"p95_ms"`
	P99     stats.Number `json:"p99_ms"`
	P99Sent stats.Number `json:"p99_from_sending_ms"`

	// Unknown is how many of its six windows of ten seconds have no numbers. Then the
	// minute says nothing, and that is never good.
	Unknown int `json:"unknown_windows,omitempty"`
	// Missed says why the minute is not good. JudgeMinutes fills it in.
	Missed string `json:"missed,omitempty"`
}

// censored is a quantile of times of which some are missing because they were too long.
// It is infinite if it is among those.
func censored(d stats.Dist, missing int64, q float64) stats.Number {
	n := d.N()
	if rank := int64(math.Ceil(q * float64(n+missing))); n == 0 || rank > n {
		return stats.Number(math.Inf(1))
	}
	return stats.Number(d.Millis(q * float64(n+missing) / float64(n)))
}

// empty reports whether nobody has measured anything in a window.
func empty(w stats.Window) bool { return len(w.Counts) == 0 && len(w.Times) == 0 && len(w.Gauges) == 0 }

// Minutes cuts the hold into its full minutes. A minute is there also if its windows
// are not: it is not known then.
func (h Hold) Minutes(windows []stats.Window) []Minute {
	windows = slices.DeleteFunc(slices.Clone(windows), empty)
	var list []Minute
	for first := h.First; first+minute <= h.Last; first += minute {
		var part []stats.Window
		for _, w := range windows {
			if w.Index >= first && w.Index < first+minute {
				part = append(part, w)
			}
		}
		list = append(list, h.minute(first, part))
	}
	return list
}

func (h Hold) minute(first int, part []stats.Window) Minute {
	from := time.Duration(first) * stats.Width
	to, all := from+time.Minute, from // when all users are there
	if h.Connecting && first == h.First {
		all += stats.Width
	}
	plan := Times(part, phone.SincePlan)
	m := Minute{
		From: from.Seconds(), Planned: h.Planned(from, to), Sent: Sum(part, phone.Sent), Due: Sum(part, phone.Due),
		Confirmed: Sum(part, phone.OfStage), InTime: plan.N(), Late: Sum(part, phone.TooLate), CutOff: Sum(part, phone.CutOff),
		Retried: Sum(part, phone.Retried), Refused: Sum(part, phone.Refused),
		Server: stats.Number(math.NaN()), P99Sent: stats.Number(Times(part, phone.Tick).Millis(0.99)), Unknown: minute - len(part),
	}
	slow := max(m.Due-m.InTime, 0)
	m.P50, m.P95, m.P99 = censored(plan, slow, 0.50), censored(plan, slow, 0.95), censored(plan, slow, 0.99)
	users, there, slowest := int64(math.MaxInt64), int64(math.MaxInt64), int64(math.MaxInt64)
	for _, w := range part {
		if time.Duration(w.Index)*stats.Width >= all {
			users, there = min(users, w.Gauges["online"]), min(there, present(w))
		}
		for _, second := range phone.Seconds {
			slowest = min(slowest, w.Counts[second])
		}
	}
	if m.Unknown == 0 { // or the fewest may be among what is not known
		m.Users, m.Present, m.Slowest = users, there, slowest
	}
	for _, c := range h.Connected {
		if c.At >= all && c.At < to && !(float64(m.Server) <= c.N) {
			m.Server = stats.Number(c.N)
		}
	}
	return m
}

// checks compares a minute with what it must show.
func (m Minute) checks(want Each, l Limits) []Check {
	missed := float64(max(m.Due-m.InTime-m.CutOff, 0))
	if missed <= 1 && m.Due < 1000 { // one of few says nothing
		missed = 0
	}
	p99 := Check{Name: "single tick since the plan p99", Value: m.P99, Limit: stats.Number(float64(l.Tick) / 1e6), Unit: " ms", Most: true}
	p99.OK = float64(m.P99) <= float64(p99.Limit)
	list := []Check{
		least("messages sent", ratio(float64(m.Sent)+1, m.Planned), Dispatched*percent, "%"),
		least("messages confirmed", float64(m.Confirmed), math.Floor(want.Confirmed*60), ""),
		least("confirmed within two seconds after the plan", percent*(1-missed/math.Max(float64(m.Due), 1)), l.FirstTry*percent, "%"),
		p99,
	}
	if want.Present > 0 {
		list = append(list, least("users of the plan that were there at every moment", float64(m.Present), math.Floor(want.Present), ""))
	}
	if want.Users > 0 {
		server := least("connections that Connection counts", float64(m.Server), float64(want.Users), "")
		server.Tool = math.IsNaN(float64(m.Server)) // nobody has asked, so nothing is known
		list = append(list, least("users connected at every moment", float64(m.Users), float64(want.Users), ""), server)
	}
	return list
}

// JudgeGoal is Judge for a hold of a plan for the goal, in which every full minute
// must show what it asks for. Nothing may be left out here: what nobody has measured is
// not good.
func JudgeGoal(windows []stats.Window, want Want, minutes []Minute, each Each, l Limits) []Check {
	checks := Judge(windows, want, l)
	for _, t := range []struct{ name, key string }{
		{"delay of the tool itself", phone.Behind}, {"wait before sending", phone.Lag}, {"single tick", phone.Tick},
		{"direct message", phone.Direct}, {"group message", phone.InGroup}, {"double tick", phone.TwoTicks},
	} {
		if d := Times(windows, t.key); d.N() == 0 {
			checks = append(checks, Check{Name: t.name + ": measured times", Value: 0, Limit: 1, Tool: true})
		}
	}
	if len(minutes) == 0 {
		checks = append(checks, Check{Name: "full minutes", Value: 0, Limit: 1, Tool: true})
	}
	return append(checks, JudgeMinutes(minutes, each, l)...)
}

// JudgeMinutes has the worst minute for each goal, and how many minutes were not good.
// All minutes must meet all goals, and one without numbers meets none. It writes into
// each minute what was wrong with it.
func JudgeMinutes(list []Minute, want Each, l Limits) []Check {
	if len(list) == 0 {
		return nil
	}
	var worst []Check
	missed, unknown := 0, 0
	for k := range list {
		m := &list[k]
		if m.Unknown > 0 {
			unknown++
			m.Missed = fmt.Sprintf("not known: there are no numbers of %d seconds", m.Unknown*int(stats.Width/time.Second))
			continue
		}
		var why []string
		for i, c := range m.checks(want, l) {
			if !c.OK {
				why = append(why, c.String())
			}
			c.Name = fmt.Sprintf("worst minute: %s (from %.0f s on)", c.Name, m.From)
			switch {
			case len(worst) <= i:
				worst = append(worst, c)
			case worse(c, worst[i]):
				worst[i] = c
			}
		}
		if m.Missed = strings.Join(why, ", "); m.Missed != "" {
			missed++
		}
	}
	return append([]Check{
		most(fmt.Sprintf("full minutes that missed a goal (of %d)", len(list)), float64(missed), 0, ""),
		most(fmt.Sprintf("full minutes without numbers (of %d)", len(list)), float64(unknown), 0, ""),
	}, worst...)
}

func worse(a, b Check) bool {
	x, y := float64(a.Value), float64(b.Value)
	if a.OK != b.OK {
		return b.OK
	}
	if math.IsNaN(x) || math.IsNaN(y) {
		return math.IsNaN(x) && !math.IsNaN(y)
	}
	if a.Most {
		return x > y
	}
	return x < y
}
