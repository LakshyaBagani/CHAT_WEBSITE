package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

func TestStagesForTheCharts(t *testing.T) {
	read := func(args ...string) (list []planned) {
		t.Helper()
		file := filepath.Join(t.TempDir(), "stages.json")
		if err := start(context.Background(), append([]string{"dry-run", "-json", file}, args...)); err != nil {
			t.Fatal(err)
		}
		text, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(text, &list); err != nil {
			t.Fatal(err)
		}
		for i, s := range list {
			if i > 0 && s.From != list[i-1].To || s.To <= s.From || s.Ramp > s.To-s.From || s.Added != (s.Row == 0 && s.Phase != "") {
				t.Errorf("stage %d: %+v", i, s)
			}
		}
		return list
	}

	all := read("-profile", plan.Axes250)
	if end := all[len(all)-1]; len(all) != 77 || end.To != 15_300 || end.Row != 77 {
		t.Errorf("%d stages, the last one is %+v", len(all), end)
	}
	if s := all[53]; s.Users != 275_000 || s.Active != 250_000 || s.Sends != 10_000 || s.PairCalls != 1250 || s.Phase != "connections" || s.Added {
		t.Errorf("row 54 is %+v", s)
	}
	less := read("-profile", plan.Axes250, "-if-sends", "1400", "-if-users", "200000")
	added := 0
	for _, s := range less {
		if s.Added {
			added++
		}
	}
	if added == 0 || less[len(less)-1].Row != 77 {
		t.Errorf("%d of %d stages were added", added, len(less))
	}
	names := func(list []planned) (text string) {
		for _, s := range list {
			text += s.Name + " "
		}
		return text
	}
	small := read("-profile", plan.Axes250, "-if-sends", "34200")
	if text := names(small); !strings.Contains(text, " throughput_34000_ramp throughput_34000 throughput_34500_ramp throughput_34000_settle throughput_34000_confirm ") {
		t.Errorf("no small steps: %s", text)
	}
	if none := read("-profile", plan.Axes250, "-if-sends", "34200", "-extra", "0"); none[len(none)-1].To > 15_300 {
		t.Errorf("without extra time it ends after %v", none[len(none)-1].To)
	}
	if text := names(read("-profile", plan.Axes250, "-repair-at", "2h18m")); !strings.Contains(text, " throughput_25000 throughput_20000_settle ") || !strings.Contains(text, " throughput_25000_ramp_2 throughput_25000_2 throughput_30000_ramp ") {
		t.Errorf("no repair: %s", text)
	}
	if old := read("-profile", plan.Small); old[0].Added || old[0].Phase != "" {
		t.Errorf("%+v", old[0])
	}
}

func TestSuppositionsAboutTheBackend(t *testing.T) {
	for args, want := range map[string]string{
		"-profile core -if-sends 1000":     "does not depend on the backend",
		"-profile core -repair-at 1h":      "does not depend on the backend",
		"-profile axes250 -if-users -1":    "cannot be negative",
		"-profile axes250 -repair-at -1m":  "cannot be negative",
		"-profile axes250 -extra 1500ms":   "whole seconds",
		"-profile axes_small -if-sends 20": "",
	} {
		err := start(context.Background(), append([]string{"dry-run"}, strings.Fields(args)...))
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%s: %v, want %q", args, err, want)
		}
	}
}
