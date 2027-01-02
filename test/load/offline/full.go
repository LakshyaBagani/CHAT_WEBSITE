package offline

import (
	"fmt"
	"math"
	"strings"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/report"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// full lists what the goal asks for, and what a run has shown of it.
func (c Checker) full(b *book) {
	r := c.Run
	why := ""
	switch {
	case r == nil:
		why = "there is no run with the full load"
	case r.Manifest.Profile != c.Profile:
		why = fmt.Sprintf("the run has the profile %s", r.Manifest.Profile)
	case r.Goal == nil:
		why = "the run says nothing about the goal"
	case r.Goal.Part < 1:
		why = fmt.Sprintf("the run had %.4g of the load", r.Goal.Part)
	}
	// row adds a line. known is false if the run does not say it.
	row := func(name string, ask func(g *report.Goal) (known, ok bool, found string)) {
		if why != "" {
			b.notRun(name, why)
			return
		}
		switch known, ok, found := ask(r.Goal); {
		case !known:
			b.notRun(name, found)
		default:
			b.add(name, ok, "%s", found)
		}
	}
	row("an hour with everything that the goal asks for", func(g *report.Goal) (bool, bool, string) {
		return g.Verdict != control.GoalNotRun, g.Verdict == control.GoalMet, strings.TrimSuffix(g.Verdict+": "+g.Why, ": ")
	})
	for _, n := range needs {
		row(n.what, func(g *report.Goal) (bool, bool, string) {
			if g.Minutes < plan.GoalMinutes {
				return false, false, fmt.Sprintf("only %d full minutes", g.Minutes)
			}
			x := find(g.Checks, n.name)
			if x == nil {
				return false, false, "the run has no such gate"
			}
			return true, x.OK, x.String()
		})
	}
	row("no message is lost, doubled or out of order", func(*report.Goal) (bool, bool, string) {
		a := r.Result.Audit
		if a == nil {
			return false, false, "nobody has compared what the phones have seen"
		}
		return a.Verdict != audit.Invalid, a.Verdict == audit.Pass, fmt.Sprintf("%s: %d missing, %d doubled, %d out of order, %d ticks missing, %d false ones", a.Verdict, a.Missing, a.Duplicates, a.OutOfOrder, a.MissingTicks, a.FalseTicks)
	})
	busy := func(n stats.Number) (bool, bool, string) {
		if math.IsNaN(float64(n)) {
			return false, false, "not known"
		}
		return true, float64(n) <= report.Headroom, fmt.Sprintf("%.1f%% on average", 100*float64(n))
	}
	row("the backend uses at most 65% of its processors", func(g *report.Goal) (bool, bool, string) { return busy(g.Backend) })
	row("each kind of server uses at most 65%", func(g *report.Goal) (bool, bool, string) {
		if len(g.Pools) == 0 {
			return false, false, "not known"
		}
		worst, unknown := report.Pool{CPU: -1}, ""
		for _, p := range g.Pools {
			if math.IsNaN(float64(p.CPU)) {
				unknown += " " + p.Kind
			} else if p.CPU > worst.CPU {
				worst = p
			}
		}
		known, ok, found := busy(worst.CPU)
		if ok && unknown != "" { // one that is too busy is enough to know
			return false, false, "not known of all servers:" + unknown
		}
		return known, ok, worst.Kind + ": " + found
	})
	row("nothing grows during the hour", func(g *report.Goal) (bool, bool, string) {
		if len(g.Trends) == 0 {
			return false, false, "not known"
		}
		var grown []string
		unknown := ""
		for _, x := range g.Trends {
			switch {
			case !x.Known():
				unknown = x.What
			case x.Grew:
				grown = append(grown, x.What)
			}
		}
		if len(grown) == 0 && unknown != "" {
			return false, false, "nobody has measured: " + unknown
		}
		return true, len(grown) == 0, either(strings.Join(grown, ", "), fmt.Sprintf("%d values", len(g.Trends)))
	})
}
