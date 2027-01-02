package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/offline"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

// Main ends with exit code 1 for every error, so a check that was asked for and has not run
// never looks like a good one.
func TestVerify(t *testing.T) {
	recorded := filepath.Join("..", "..", "report", "testdata", "recorded")
	run := []string{"-run", filepath.Join(recorded, "run"), "-monitor", filepath.Join(recorded, "monitor")}
	for name, c := range map[string]struct {
		args []string
		err  string // "": none
	}{
		"offline":                       {nil, ""},
		"the goal was asked for":        {[]string{"-full"}, "NOT RUN: an hour with everything"},
		"a run of another plan":         {append([]string{"-full"}, run...), "the run has the profile p0"},
		"the same without -full":        {run, ""},
		"a run that is not there":       {[]string{"-run", filepath.Join(t.TempDir(), "none")}, "manifest.json"},
		"a plan that has no such goal":  {[]string{"-profile", plan.Small}, "does not ask for the goal"},
		"a seed that cannot be":         {[]string{"-seed", "-1"}, "cannot be negative"},
		"something that nobody expects": {[]string{"all"}, `what is "all"?`},
	} {
		err := start(t.Context(), append([]string{"verify", "-profile", plan.BKSmall}, c.args...))
		if c.err == "" && err != nil || c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)) {
			t.Errorf("%s: %v", name, err)
		}
	}
	var out bytes.Buffer
	if err := answer(t.Context(), &out, offline.Checker{Profile: plan.BKSmall, Workers: 1}); err != nil {
		t.Error(err)
	}
	for _, want := range []string{"full scale: 0 ok, 0 failed, 27 not run", "FULL SCALE: NOT RUN"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("%q is missing in:\n%s", want, out.String())
		}
	}
}
