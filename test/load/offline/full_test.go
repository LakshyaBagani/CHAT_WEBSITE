package offline

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/report"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// played are the files of a run that nobody has made. It tests whether a real one would be
// judged in the right way.
type played struct {
	manifest control.Manifest
	result   control.Result
	readings []monitor.Reading
	blind    bool // without a monitor
}

// invented is an hour with the full load in which all is well.
func invented(t *testing.T) *played {
	t.Helper()
	line, err := plan.New(plan.BK300, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	s := hour(line)
	h := invent(plan.BK300, s, plan.GoalMinutes)
	p := &played{}
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p.manifest = control.Manifest{RunID: "INVENTED", Profile: plan.BK300, Start: start, Timeline: line}
	p.result = control.Result{RunID: "INVENTED", Verdict: audit.Pass, Seconds: 3600, Audit: &audit.Report{Verdict: audit.Pass}, Stages: []control.StageResult{{
		Name: s.Name, Phase: s.Phase, Level: s.Level, To: 3600, Verdict: control.Met, Checks: h.judge(gate.JudgeGoal), Minutes: h.minutes(),
	}}}
	f := plan.FleetOf(plan.BK300)
	for at := stats.Width / 2; at < time.Hour; at += stats.Width {
		busy, cores := map[string]monitor.Value{}, map[string]monitor.Value{}
		for _, x := range []struct {
			kind  string
			n     int
			cores monitor.Value
			busy  monitor.Value
		}{{"app", f.App, 4, 0.6}, {"bookie", f.Bookies, 4, 0.2}, {"kafka", f.Kafka, 8, 0.3}, {"media", f.Calls, 4, 0.1}, {"workers", f.Workers, 4, 0.9}, {"control", 1, 4, 0.9}} {
			for i := range x.n {
				labels := machine(x.kind, i+1)
				busy[labels], cores[labels] = x.busy, x.cores
			}
		}
		p.readings = append(p.readings, monitor.Reading{Time: start.Add(at), Values: map[string]map[string]monitor.Value{
			"host_cpu": busy, "host_cpus": cores, "host_memory": {machine("app", 1): 0.5, machine("workers", 1): monitor.Value(at.Hours())},
			"chat_oldest_task": {"": 0.2}, "kafka_oldest": {`{topic="chat.fanout"}`: 0.1}, "outbox_oldest": {`{service="group"}`: 0.1},
			"chat_tasks_waiting": {"": 900}, "store_waiting": {"": 40}, "service_memory": {`{service="chat"}`: 2e9},
		}})
	}
	return p
}

func machine(kind string, i int) string {
	return fmt.Sprintf(`{cluster="%s",host="%s-%d"}`, kind, kind, i)
}

// every changes one signal in all readings from a time on.
func (p *played) every(signal string, from time.Duration, change func(values map[string]monitor.Value)) {
	for _, r := range p.readings {
		if r.Time.Sub(p.manifest.Start) >= from {
			change(r.Values[signal])
		}
	}
}

func (p *played) report(t *testing.T) *report.Report {
	t.Helper()
	run, watched := t.TempDir(), t.TempDir()
	save := func(dir, name string, lines ...any) {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		for _, x := range lines {
			if err := json.NewEncoder(f).Encode(x); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	save(run, control.ManifestFile, p.manifest)
	save(run, control.ResultFile, p.result)
	save(watched, monitor.SummaryFile, monitor.Summary{From: p.manifest.Start.Add(-time.Minute), To: p.manifest.Start.Add(time.Hour)})
	var list []any
	for _, r := range p.readings {
		list = append(list, r)
	}
	save(watched, monitor.ReadingsFile, list...)
	if p.blind {
		watched = ""
	}
	r, err := report.Make(run, watched)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Only an hour with the full load in which everything was measured and everything is good is
// the goal. What was not measured has not run, and what is bad has failed.
func TestWhatARunShowsOfTheGoal(t *testing.T) {
	const (
		theHour = "an hour with everything"
		lost    = "no message is lost"
		all65   = "the backend uses at most 65%"
		each65  = "each kind of server uses at most 65%"
		grows   = "nothing grows"
	)
	for name, c := range map[string]struct {
		change func(p *played)
		failed []string
		notRun []string
		says   string // in the report
	}{
		"all is well": {func(*played) {}, nil, nil, "**The goal was MET**"},
		"the bookies are too busy": {func(p *played) {
			p.every("host_cpu", 0, func(v map[string]monitor.Value) {
				for i := range 6 {
					v[machine("bookie", i+1)] = 0.7
				}
			})
		}, []string{each65}, nil, "**Throughput met, 65% headroom missed**: too busy are bookie"},
		"all are too busy": {func(p *played) {
			p.every("host_cpu", 0, func(v map[string]monitor.Value) {
				for k := range v {
					v[k] = 0.66
				}
			})
		}, []string{all65, each65}, nil, "65% headroom missed"},
		"one server is not measured": {func(p *played) {
			p.every("host_cpu", 0, func(v map[string]monitor.Value) { delete(v, machine("kafka", 5)) })
		}, nil, []string{all65, each65}, "the goal is not proven"},
		"one is not measured, and others are too busy": {func(p *played) {
			p.every("host_cpu", 0, func(v map[string]monitor.Value) {
				delete(v, machine("kafka", 5))
				for i := range 6 {
					v[machine("bookie", i+1)] = 0.7
				}
			})
		}, []string{each65}, []string{all65}, "**Throughput met, 65% headroom missed**: too busy are bookie"},
		"a server is measured for half of the hour": {func(p *played) {
			p.every("host_cpu", 30*time.Minute, func(v map[string]monitor.Value) { delete(v, machine("app", 7)) })
		}, nil, []string{all65, each65}, "the goal is not proven"},
		"nobody knows how many processors one server has": {func(p *played) {
			p.every("host_cpus", 0, func(v map[string]monitor.Value) { delete(v, machine("app", 7)) })
		}, nil, []string{all65}, "the goal is not proven"},
		"a signal is not there": {func(p *played) {
			p.every("chat_oldest_task", 0, func(v map[string]monitor.Value) { clear(v) })
		}, nil, []string{grows}, "| oldest delivery that waits in Chat (s) | – | – | **not known** |"},
		"the monitor stops":   {func(p *played) { p.readings = p.readings[:200] }, nil, []string{all65, each65, grows}, "the goal is not proven"},
		"there is no monitor": {func(p *played) { p.blind = true }, nil, []string{all65, each65, grows}, "the goal is not proven"},
		"memory grows": {func(p *played) {
			p.every("service_memory", 30*time.Minute, func(v map[string]monitor.Value) { v[`{service="chat"}`] = 3e9 })
		}, []string{grows}, nil, "**Throughput met, but something grew during the hour**: memory (bytes)"},
		"a message is lost": {func(p *played) {
			p.result.Verdict, p.result.Audit = audit.Fail, &audit.Report{Verdict: audit.Fail, Missing: 1}
		}, []string{theHour, lost}, nil, "**The goal was MISSED**"},
		"nobody has compared the phones": {func(p *played) { p.result.Audit = nil }, nil, []string{lost}, ""},
		"the evidence is broken": {func(p *played) {
			p.result.Verdict, p.result.Audit = audit.Invalid, &audit.Report{Verdict: audit.Invalid}
		}, nil, []string{theHour, lost}, "**The goal was NOT RUN**"},
		"a gate is missing": {func(p *played) {
			s := &p.result.Stages[0]
			var kept []gate.Check
			for _, x := range s.Checks {
				if !strings.HasPrefix(x.Name, needs[0].name) {
					kept = append(kept, x)
				}
			}
			s.Checks = kept
		}, nil, []string{needs[0].what}, ""},
		"a gate was missed": {func(p *played) {
			s := &p.result.Stages[0]
			for i := range s.Checks {
				if strings.HasPrefix(s.Checks[i].Name, needs[5].name) {
					s.Checks[i].OK = false
				}
			}
			s.Verdict, s.Why = control.Missed, "the single tick is slow"
		}, []string{theHour, needs[5].what}, nil, "**The goal was MISSED**: "},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := invented(t)
			c.change(p)
			r := p.report(t)
			b := &book{part: FullScale}
			Checker{Profile: plan.BK300, Full: true, Run: r}.full(b)
			want := map[State][]string{Failed: c.failed, NotRun: c.notRun}
			found := 0
			for _, x := range b.list {
				if x.State == OK {
					continue
				}
				found++
				ok := false
				for _, w := range want[x.State] {
					ok = ok || strings.HasPrefix(x.Name, w)
				}
				if !ok {
					t.Errorf("%+v", x)
				}
			}
			if found != len(c.failed)+len(c.notRun) {
				t.Errorf("%d checks are not good, and not %d", found, len(c.failed)+len(c.notRun))
			}
			if text := r.Markdown(); !strings.Contains(text, c.says) {
				t.Errorf("the report does not say %q: %s", c.says, text[:min(len(text), 1500)])
			}
		})
	}
}

// No run of another size or another plan shows anything, and no short one shows the hour.
func TestOtherRunsShowNothing(t *testing.T) {
	small := invented(t)
	small.manifest.Profile = plan.BKSmall
	short := invented(t)
	short.result.Stages[0].Minutes = short.result.Stages[0].Minutes[:59]
	recorded := filepath.Join("..", "report", "testdata", "recorded")
	real, err := report.Make(filepath.Join(recorded, "run"), filepath.Join(recorded, "monitor"))
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		run  *report.Report
		good int
		why  string
	}{
		"no run":                   {nil, 0, "there is no run with the full load"},
		"a small run":              {small.report(t), 0, "the run has the profile bk_small"},
		"a recorded run of p0":     {real, 0, "the run has the profile p0"},
		"an hour without a minute": {short.report(t), 4, "59"}, // nothing lost, two about the processors, and no growth
	} {
		b := &book{part: FullScale}
		checker := Checker{Profile: plan.BK300, Full: true, Run: c.run}
		checker.full(b)
		good, why := 0, false
		for _, x := range b.list {
			if x.State == OK {
				good++
			}
			why = why || x.State == NotRun && strings.Contains(x.Found, c.why)
		}
		if good != c.good || !why || len(b.list) != len(needs)+5 {
			t.Errorf("%s: %d of %d are good: %+v", name, good, len(b.list), b.list)
		}
		if checker.Verdict(b.list) == nil {
			t.Errorf("%s: nothing is wrong", name)
		}
	}
}
