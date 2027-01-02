package offline

import (
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// without is the real judge, but one gate is gone or always content.
func without(name string, content bool) judge {
	return func(w []stats.Window, want gate.Want, m []gate.Minute, each gate.Each, l gate.Limits) (list []gate.Check) {
		for _, c := range gate.JudgeGoal(w, want, m, each, l) {
			if strings.HasPrefix(c.Name, name) {
				if !content {
					continue
				}
				c.OK = true
			}
			list = append(list, c)
		}
		return list
	}
}

// A gate that is missing, or that lets everything pass, is never good. What needs the
// full load is not run, and that is an error as soon as somebody asks for it.
func TestNothingMissingIsGood(t *testing.T) {
	check := func(c Checker) error {
		t.Helper()
		c.Profile, c.Workers = plan.BKSmall, 1
		list, err := c.Check(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, x := range list {
			if x.Part == FullScale && x.State != NotRun {
				t.Errorf("nothing has run, but %+v", x)
			}
		}
		return c.Verdict(list)
	}
	if err := check(Checker{}); err != nil {
		t.Errorf("the plan as it is: %v", err)
	}
	if err := check(Checker{Full: true}); err == nil || !strings.Contains(err.Error(), "NOT RUN") {
		t.Errorf("the full load was asked for and has not run: %v", err)
	}
	for _, n := range needs {
		for _, content := range []bool{false, true} {
			if err := check(Checker{judge: without(n.name, content)}); err == nil || !strings.Contains(err.Error(), n.what) {
				t.Errorf("%q (content: %v): %v", n.name, content, err)
			}
		}
	}
	if (Checker{}).Verdict(nil) == nil {
		t.Error("no check at all is good")
	}
}
