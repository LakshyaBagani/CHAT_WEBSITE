// Package offline checks a plan for the goal without any backend: that the plan asks for
// the right load, that every worker would write its part of it at the right time, and
// that no gate is missing. It sends nothing and measures nothing. What only a run with
// the full load can show is listed as not run until there is such a run.
package offline

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/report"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// State is how a check went.
type State string

// The states. Only OK is good.
const (
	OK     State = "ok"
	Failed State = "FAILED"
	NotRun State = "NOT RUN"
)

// Check is one line of the answer.
type Check struct {
	Part  string
	Name  string
	State State
	Found string
}

// The parts of the answer.
const (
	ThePlan     = "plan"
	TheSchedule = "schedule"
	TheGates    = "gates"
	TheReport   = "report"
	FullScale   = "full scale"
)

// Checker knows what to check.
type Checker struct {
	Profile string
	Workers int // that write and call
	Seed    uint64
	// Full asks for the checks that need a run with the full load. Run is that run; with
	// none they are not run, and that is not good.
	Full bool
	Run  *report.Report

	judge judge
}

type judge func(windows []stats.Window, want gate.Want, minutes []gate.Minute, each gate.Each, l gate.Limits) []gate.Check

// book collects checks.
type book struct {
	part string
	list []Check
}

func (b *book) add(name string, ok bool, format string, args ...any) {
	c := Check{Part: b.part, Name: name, State: Failed, Found: fmt.Sprintf(format, args...)}
	if ok {
		c.State = OK
	}
	b.list = append(b.list, c)
}

func (b *book) notRun(name, why string) {
	b.list = append(b.list, Check{Part: b.part, Name: name, State: NotRun, Found: why})
}

// Check does everything. The error is for a plan that cannot be checked at all.
func (c Checker) Check(ctx context.Context) ([]Check, error) {
	part, ok := plan.ForGoal(c.Profile)
	if !ok {
		return nil, fmt.Errorf("offline: the profile %q does not ask for the goal", c.Profile)
	}
	t, err := plan.New(c.Profile, plan.Options{})
	if err != nil {
		return nil, err
	}
	shape := fleet.ShapeFor(t, c.Seed, 0, c.Workers)
	shape.Daily = t.Daily()
	if err := shape.Check(); err != nil {
		return nil, err
	}
	if c.judge == nil {
		c.judge = gate.JudgeGoal
	}
	b := &book{part: ThePlan}
	c.plan(b, t, part)
	b.part = TheSchedule
	if err := c.schedule(ctx, b, t, shape); err != nil {
		return nil, err
	}
	b.part = TheGates
	c.gates(b, t)
	b.part = TheReport
	c.report(b, t, part)
	b.part = FullScale
	c.full(b)
	return b.list, nil
}

// Verdict is nil if everything that was asked for is good. The checks of the full scale
// count only if somebody has asked for them, but even then one that has not run is never
// good.
func (c Checker) Verdict(list []Check) error {
	var bad []string
	seen := map[string]bool{}
	for _, x := range list {
		seen[x.Part] = true
		if x.State != OK && (x.Part != FullScale || c.Full || x.State == Failed) {
			bad = append(bad, fmt.Sprintf("%s: %s: %s", x.State, x.Name, x.Found))
		}
	}
	for _, part := range []string{ThePlan, TheSchedule, TheGates, TheReport, FullScale} {
		if !seen[part] {
			bad = append(bad, fmt.Sprintf("%s: nothing was checked of the part %q", NotRun, part))
		}
	}
	if len(bad) > 0 {
		return errors.New(strings.Join(bad, "\n"))
	}
	return nil
}
