package report

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// Headroom is how much of its processors the backend may use at the rate of the goal.
const Headroom = 0.65

// Goal is what a run says about the goal of 200,000 users and 10,000 messages a second.
type Goal struct {
	control.Goal

	Checks  []gate.Check  `json:"checks,omitempty"` // of the hold
	Each    []gate.Minute `json:"each_minute,omitempty"`
	Backend stats.Number  `json:"backend_cpu"` // on average, a server with more processors counts more
	Pools   []Pool        `json:"pools,omitempty"`
	Trends  []Trend       `json:"trends,omitempty"`
}

// Pool are the servers of one kind during the hold. If not all of them were measured, how
// busy they were is not a number.
type Pool struct {
	Kind    string       `json:"kind"`
	Servers int          `json:"servers"`   // that were measured
	CPU     stats.Number `json:"cpu"`       // the average of all
	Worst   stats.Number `json:"worst_cpu"` // the average of the busiest one
	cores   float64
}

// Trend compares the last ten minutes of the hold with its first ten. What nobody has
// measured is not a number.
type Trend struct {
	What  string       `json:"what"`
	First stats.Number `json:"first"`
	Last  stats.Number `json:"last"`
	Grew  bool         `json:"grew"`
}

// Known reports whether it was measured.
func (t Trend) Known() bool { return !math.IsNaN(float64(t.Last)) }

// trends are the signals of the monitor that must not grow. What grows by less than
// floor is noise. Those of several services are looked at one by one.
var trends = []struct {
	signal, what string
	floor        float64
}{
	{"chat_oldest_task", "oldest delivery that waits in Chat (s)", 1},
	{"kafka_oldest", "oldest record that waits in Kafka (s)", 1},
	{"outbox_oldest", "oldest event that waits in an outbox (s)", 1},
	{"chat_tasks_waiting", "deliveries that wait in Chat", 5_000},
	{"store_waiting", "changes that wait for BookKeeper", 1_000},
	{"service_memory", "memory (bytes)", 200e6},
	{"host_memory", "memory of the machines (share)", 0.05},
}

const (
	edge   = 10   // minutes at the beginning and at the end that are compared
	growth = 1.25 // what is higher than this part of the beginning has grown
	enough = 0.9  // of the readings of a hold, or a server was not measured
)

func trend(what string, first, last, floor float64) Trend {
	return Trend{What: what, First: stats.Number(first), Last: stats.Number(last), Grew: !(last <= first*growth || last-first <= floor)}
}

// notBackend are machines that only the test needs.
func notBackend(kind string) bool { return kind == "workers" || kind == "control" }

// goal works out everything about the goal. It is nil for a run with another plan.
func (r *Report) goal(readings string) {
	found := control.GoalOf(r.Manifest.Profile, &r.Result)
	if found == nil {
		return
	}
	g := &Goal{Goal: *found, Backend: nothing}
	r.Goal = g
	i := slices.IndexFunc(r.Result.Stages, func(s control.StageResult) bool { return s.Name == g.Stage && len(s.Minutes) == g.Minutes })
	if g.Stage == "" || i < 0 {
		return
	}
	s := r.Result.Stages[i]
	g.Checks, g.Each = s.Checks, s.Minutes
	for _, x := range r.Servers {
		if x.row == i {
			g.Pools = complete(x.pools, r.Manifest.Profile)
			g.Backend = backend(g.Pools)
		}
	}
	if n := len(g.Each); n >= 2*edge {
		begin := r.Manifest.Start.Add(time.Duration(g.Each[0].From * float64(time.Second)))
		more, err := grown(readings, begin, begin.Add(time.Duration(n)*time.Minute))
		if err != nil {
			r.miss("Whether something grew during the hour is not known for everything", err)
		}
		g.Trends = append(fromPhones(g.Each), more...)
	}
}

// fromPhones are the trends that the load tool itself has measured.
func fromPhones(each []gate.Minute) []Trend {
	of := func(what string, floor float64, value func(m gate.Minute) float64) Trend {
		first, last := 0.0, 0.0
		for k := range edge {
			first += value(each[k]) / edge
			last += value(each[len(each)-1-k]) / edge
		}
		return trend(what, first, last, floor)
	}
	return []Trend{
		of("single tick p99 since the plan (ms)", 25, func(m gate.Minute) float64 { return float64(m.P99) }),
		of("messages that were sent again in a minute", 60, func(m gate.Minute) float64 { return float64(m.Retried) }),
	}
}

// complete compares the servers that were measured with those that the fleet of a profile
// has. A kind of which one is missing is not known: it can be the busiest.
func complete(seen []Pool, profile string) []Pool {
	f := plan.FleetOf(profile)
	list := slices.Clone(seen)
	for _, x := range []struct {
		kind string
		want int
	}{{"app", f.App}, {"bookie", f.Bookies}, {"kafka", f.Kafka}, {"media", f.Calls}} {
		i := slices.IndexFunc(list, func(p Pool) bool { return p.Kind == x.kind })
		switch {
		case i < 0 && x.want > 0:
			list = append(list, Pool{Kind: x.kind, CPU: nothing, Worst: nothing})
		case i >= 0 && list[i].Servers < x.want:
			list[i].CPU, list[i].Worst = nothing, nothing
		}
	}
	return list
}

// backend is the average of all processors of the backend, or nothing if it is not known
// of all kinds of servers.
func backend(pools []Pool) stats.Number {
	busy, all := 0.0, 0.0
	for _, p := range pools {
		busy, all = busy+float64(p.CPU)*p.cores, all+p.cores
		if p.cores == 0 {
			return nothing
		}
	}
	return stats.Number(busy / all) // not a number without any
}

// pools sorts the processors of a stage by the kind of server. readings is how many a
// server must have.
func pools(seen map[string]map[string]values, readings int) []Pool {
	kinds := map[string]*Pool{}
	for labels, v := range seen["host_cpu"] {
		kind := clusterOf(labels)
		if notBackend(kind) || v.n == 0 || v.n < readings {
			continue
		}
		p := kinds[kind]
		if p == nil {
			p = &Pool{Kind: kind, Worst: nothing}
			kinds[kind] = p
		}
		mean := v.sum / float64(v.n)
		p.Servers++
		p.CPU += stats.Number(mean)
		raise(&p.Worst, mean)
		if cores := seen["host_cpus"][labels]; cores.n > 0 {
			p.cores += cores.highest
		} else {
			p.cores = math.NaN() // and so is the average of the backend
		}
	}
	var list []Pool
	for _, kind := range slices.Sorted(maps.Keys(kinds)) {
		p := kinds[kind]
		p.CPU /= stats.Number(p.Servers)
		list = append(list, *p)
	}
	return list
}

// grown reads the numbers of the monitor between two times. Each signal has a trend, also
// one that is not there.
func grown(path string, from, to time.Time) (list []Trend, err error) {
	type ends struct{ first, last values }
	seen := make([]map[string]ends, len(trends))
	for i := range seen {
		seen[i] = map[string]ends{}
	}
	if path != "" {
		err = scan(path, func(r monitor.Reading) {
			early := !r.Time.Before(from) && r.Time.Before(from.Add(edge*time.Minute))
			late := r.Time.Before(to) && !r.Time.Before(to.Add(-edge*time.Minute))
			if !early && !late {
				return
			}
			for i, t := range trends {
				for labels, value := range r.Values[t.signal] {
					v := float64(value)
					if math.IsNaN(v) || notBackend(clusterOf(labels)) {
						continue
					}
					e := seen[i][labels]
					if early {
						e.first = values{sum: e.first.sum + v, n: e.first.n + 1}
					} else {
						e.last = values{sum: e.last.sum + v, n: e.last.n + 1}
					}
					seen[i][labels] = e
				}
			}
		})
	}
	for i, t := range trends {
		known := false
		for _, labels := range slices.Sorted(maps.Keys(seen[i])) {
			e := seen[i][labels]
			if e.last.n == 0 {
				continue // it is not there any more
			}
			first := 0.0 // it was not there yet
			if e.first.n > 0 {
				first, known = e.first.sum/float64(e.first.n), true
			}
			list = append(list, trend(strings.TrimSpace(t.what+" "+strings.Trim(labels, "{}")), first, e.last.sum/float64(e.last.n), t.floor))
		}
		if !known { // no series was there at both ends
			list = append(list, Trend{What: t.what, First: nothing, Last: nothing})
		}
	}
	return list, err
}

// answer is the first sentence about the goal.
func (g *Goal) answer() string {
	busy := ""
	for _, p := range g.Pools {
		if float64(p.CPU) > Headroom {
			busy += " " + p.Kind
		}
	}
	known := len(g.Pools) > 0 && !math.IsNaN(float64(g.Backend)) && len(g.Trends) > 0
	grew := ""
	for _, t := range g.Trends {
		known = known && t.Known()
		if t.Grew {
			grew += "; " + t.What
		}
	}
	switch {
	case g.Verdict != control.GoalMet:
		return fmt.Sprintf("**The goal was %s**: %s.", map[string]string{control.GoalMissed: "MISSED", control.GoalNotRun: "NOT RUN"}[g.Verdict], g.Why)
	case grew != "":
		return fmt.Sprintf("**Throughput met, but something grew during the hour**: %s.", strings.TrimPrefix(grew, "; "))
	case busy != "" || float64(g.Backend) > Headroom:
		return fmt.Sprintf("**Throughput met, 65%% headroom missed**: too busy are%s.", orElse(busy, " all servers together"))
	case !known:
		return "**The messages and the users of the goal were reached. Not everything about the servers was measured, so the goal is not proven.**"
	}
	return "**The goal was MET**, and the processors had enough left."
}

func orElse(a, b string) string {
	if a == "" {
		return b
	}
	return a
}

func (r *Report) aboutTheGoal(line func(string, ...any)) {
	g := r.Goal
	if g == nil {
		return
	}
	line("\n## The goal: 200,000 connected users and 10,000 confirmed messages a second for an hour\n")
	line("%s\n", g.answer())
	if g.Stage == "" {
		return
	}
	line("The hold `%s` had %d full minutes. In them %d messages were confirmed for the first time, which is %.1f a second. Of the full load it had %.4g.\n", g.Stage, g.Minutes, g.Confirmed, g.PerSecond, g.Part)
	if len(g.Pools) > 0 {
		line("| Servers | Number | Processors used, average | The busiest one |\n|---|---:|---:|---:|")
		share := func(n stats.Number) string {
			if math.IsNaN(float64(n)) {
				return "not known"
			}
			return fmt.Sprintf("%.0f%%", 100*float64(n))
		}
		for _, p := range g.Pools {
			line("| %s | %d | %s | %s |", p.Kind, p.Servers, share(p.CPU), share(p.Worst))
		}
		line("| **backend** | | %s | |\n", share(g.Backend))
	}
	if len(g.Trends) > 0 {
		line("The last ten minutes against the first ten. More than a quarter above the beginning counts as growth:\n")
		line("| | First | Last | |\n|---|---:|---:|---|")
		for _, t := range g.Trends {
			switch {
			case !t.Known():
				line("| %s | – | – | **not known** |", cell(t.What))
			case t.Grew:
				line("| %s | %.4g | %.4g | **grew** |", cell(t.What), float64(t.First), float64(t.Last))
			default:
				line("| %s | %.4g | %.4g | steady |", cell(t.What), float64(t.First), float64(t.Last))
			}
		}
		line("")
	}
	var sum gate.Minute
	for _, m := range g.Each {
		sum.Planned += m.Planned
		sum.Due, sum.Sent, sum.InTime, sum.Late = sum.Due+m.Due, sum.Sent+m.Sent, sum.InTime+m.InTime, sum.Late+m.Late
		sum.CutOff += m.CutOff
		sum.Retried, sum.Refused = sum.Retried+m.Retried, sum.Refused+m.Refused
	}
	line("What became of the messages of these minutes: %.0f planned, %d sent, %d confirmed within two seconds after the plan, %d confirmed later, %d sent again, %d refused. A message that was sent again has one id and counts once. %d were later only because the load tool itself had cut their phone off for some seconds, as it happens to people: they do not count against the 99.9%%, but they do count in the p99.\n", sum.Planned, sum.Sent, sum.InTime, sum.Late, sum.Retried, sum.Refused, sum.CutOff)
	if a := r.Result.Audit; a != nil {
		line("Without an answer until the end of the run: %d.\n", a.Unsent)
	}
	line("| Minute | Planned | Sent | Confirmed | Worst second | In time | Late | Again | Refused | Users (phones) | Users (servers) | p50 | p95 | p99 | p99 since sending | Result |")
	line("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
	for i, m := range g.Each {
		line("| %d | %.0f | %d | %d | %d | %d | %d | %d | %d | %d | %s | %s | %s | %s | %s | %s |", i+1, m.Planned, m.Sent, m.Confirmed, m.Slowest, m.InTime, m.Late, m.Retried, m.Refused, m.Users, people9(m.Server), sincePlan(m, m.P50), sincePlan(m, m.P95), sincePlan(m, m.P99), ms(m.P99Sent), result(m))
	}
}
