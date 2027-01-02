package report

import (
	"fmt"
	"math"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// eachMinute lists every full minute of every stage with a steady load. The hold of the
// goal has a longer table of its own.
func (r *Report) eachMinute(line func(string, ...any)) {
	all, bad, unknown := 0, 0, 0
	for _, s := range r.Result.Stages {
		for _, m := range s.Minutes {
			all++
			switch {
			case m.Unknown > 0:
				unknown++
			case m.Missed != "":
				bad++
			}
		}
	}
	if all == 0 {
		return
	}
	line("\n## Every full minute\n")
	line("%d full minutes of steady load: %d were good, %d missed a goal, and %d are not known. Each one must be good, or its stage is missed. Times are in milliseconds, from the plan to the single tick.\n", all, all-bad-unknown, bad, unknown)
	line("| Stage | Minute | Planned | Confirmed | Connected (phones) | With those away on purpose | Connected (servers) | p99 | Result |")
	line("|---|---:|---:|---:|---:|---:|---:|---:|---|")
	for _, s := range r.Result.Stages {
		if r.Goal != nil && s.Name == r.Goal.Stage && len(s.Minutes) > 0 {
			line("| %s | 1 to %d | | | | | | | in the table about the goal |", cell(s.Name), len(s.Minutes))
			continue
		}
		for i, m := range s.Minutes {
			if m.Unknown > 0 {
				line("| %s | %d | %.0f | – | – | – | – | – | %s |", cell(s.Name), i+1, m.Planned, result(m))
				continue
			}
			line("| %s | %d | %.0f | %d | %d | %d | %s | %s | %s |", cell(s.Name), i+1, m.Planned, m.Confirmed, m.Users, m.Present, people9(m.Server), sincePlan(m, m.P99), result(m))
		}
	}
}

// result is what a minute has shown.
func result(m gate.Minute) string {
	switch {
	case m.Unknown > 0:
		return fmt.Sprintf("**not known** (%d of 60 s without numbers)", m.Unknown*int(stats.Width.Seconds()))
	case m.Missed != "":
		return "**missed**: " + cell(m.Missed)
	}
	return "good"
}

// people9 is a number of users, or a dash if nobody has counted them.
func people9(n stats.Number) string {
	if math.IsNaN(float64(n)) {
		return "–"
	}
	return digits(float64(n), 9)
}

// sincePlan is a time of a minute. One that is missing although there were messages was
// longer than all times that are measured.
func sincePlan(m gate.Minute, n stats.Number) string {
	if f := float64(n); m.Due > 0 && (math.IsNaN(f) || math.IsInf(f, 0)) {
		return "over 2000"
	}
	return ms(n)
}
