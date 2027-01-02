package report

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// recorded is a part of a real run on one machine: 5,000 people and up to 240 messages a
// second. It was no run for the goal. The names of its machines are left out.
const recorded = "testdata/recorded"

func TestARecordedRunIsNotTheGoal(t *testing.T) {
	r, err := Make(filepath.Join(recorded, "run"), filepath.Join(recorded, "monitor"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Goal != nil || strings.Contains(r.Markdown(), "## The goal") {
		t.Errorf("another plan says something about the goal: %+v", r.Goal)
	}
	i := slices.IndexFunc(r.Servers, func(s Servers) bool { return s.Stage == "rate_240" })
	if i < 0 {
		t.Fatalf("no servers: %+v", r.Servers)
	}
	// The average of the 22 numbers in the file, worked out without this code.
	p := r.Servers[i].pools
	if len(p) != 1 || p[0].Kind != "local" || p[0].Servers != 1 || math.Abs(float64(p[0].CPU)-0.539127) > 1e-6 {
		t.Errorf("%+v", p)
	}
	if b := backend(p); !math.IsNaN(float64(b)) {
		t.Errorf("the monitor has not said how many processors there are, but %v were in use", b)
	}

	// The same numbers under the name of a plan for the goal.
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(filepath.Join(recorded, "run"))); err != nil {
		t.Fatal(err)
	}
	var m control.Manifest
	if err := read(filepath.Join(dir, control.ManifestFile), &m); err != nil {
		t.Fatal(err)
	}
	m.Profile = plan.BK300
	write(t, dir, control.ManifestFile, m)
	if r, err = Make(dir, filepath.Join(recorded, "monitor")); err != nil {
		t.Fatal(err)
	}
	if g := r.Goal; g == nil || g.Verdict != control.GoalNotRun || g.Held || g.Confirmed != 0 {
		t.Errorf("%+v", g)
	}
	if text := r.Markdown(); !strings.Contains(text, "**The goal was NOT RUN**") {
		t.Error("the report does not say that the goal was not run")
	}
}

func TestTrends(t *testing.T) {
	for name, c := range map[string]struct {
		first, last, floor float64
		grew               bool
	}{
		"steady":               {100, 104, 1, false},
		"a quarter more":       {100, 125, 1, false},
		"more than that":       {100, 126, 1, true},
		"small numbers":        {0.01, 0.9, 1, false},
		"from nothing":         {0, 30, 1, true},
		"less":                 {100, 10, 1, false},
		"never in time":        {math.Inf(1), math.Inf(1), 25, false},
		"not in time any more": {40, math.Inf(1), 25, true},
	} {
		if x := trend(name, c.first, c.last, c.floor); x.Grew != c.grew || !x.Known() {
			t.Errorf("%s: %+v", name, x)
		}
	}
	each := make([]gate.Minute, 60)
	for i := range each {
		each[i].P99 = stats.Number(50 + i) // from 54.5 to 104.5 on average
	}
	if x := fromPhones(each); !x[0].Grew || math.Abs(float64(x[0].First)-54.5) > 1e-9 || math.Abs(float64(x[0].Last)-104.5) > 1e-9 || x[1].Grew {
		t.Errorf("%+v", x)
	}
	list, err := grown("", time.Time{}, time.Time{})
	if err != nil || len(list) != len(trends) || slices.ContainsFunc(list, Trend.Known) {
		t.Errorf("without a monitor: %+v, %v", list, err)
	}
}

// How busy the backend is counts each processor once, and a server that nobody has measured
// makes the answer unknown.
func TestHowBusyTheBackendIs(t *testing.T) {
	good := []Pool{{"app", 44, 0.6, 0.7, 176}, {"bookie", 6, 0.2, 0.3, 24}, {"kafka", 5, 0.4, 0.4, 40}, {"media", 4, 0.1, 0.1, 16}}
	if b := float64(backend(complete(good, plan.BK300))); math.Abs(b-(0.6*176+0.2*24+0.4*40+0.1*16)/256) > 1e-9 {
		t.Errorf("%v of the processors are in use", b)
	}
	few := slices.Clone(good)
	few[1].Servers = 5
	for name, list := range map[string][]Pool{"a bookie is missing": few, "all of Kafka is missing": slices.Delete(slices.Clone(good), 2, 3), "nothing is there": nil} {
		if all := complete(list, plan.BK300); len(all) != 4 || !math.IsNaN(float64(backend(all))) {
			t.Errorf("%s: %+v, %v", name, all, backend(all))
		}
	}
	if few[1].CPU != 0.2 {
		t.Error("the list that was given has changed")
	}
}
