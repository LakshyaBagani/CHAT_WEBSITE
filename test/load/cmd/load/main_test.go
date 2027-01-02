package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

func TestCommands(t *testing.T) {
	t.Setenv("LOAD_TOKEN", "short")
	t.Setenv(stepsSetting, "")
	steps, err := filepath.Abs(filepath.Join("..", "..", "plan", "testdata", "p0.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	for args, want := range map[string]string{
		"":                               "choose a command",
		"fly":                            "choose a command",
		"dry-run -profile enormous":      "unknown profile",
		"dry-run small":                  `what is "small"`,
		"dry-run -profile core -stretch": "no such optional part",
		"dry-run -profile p0":            "needs a file",
		"dry-run -steps x":               "its own stages",
		"worker":                         "LOAD_TOKEN must have at least",
		"agent":                          "LOAD_TOKEN must have at least",
		"monitor":                        "LOAD_TOKEN must have at least",
		"run":                            "run.json",
		"audit":                          "there is no run",
		"report":                         "there is no run",
		"logs -level loud":               "is not a level",
		"logs -from 5m":                  "needs -run",
		"logs -stage peak":               "needs -run",
		"logs -text (":                   "missing closing",
	} {
		if err := start(context.Background(), strings.Fields(args)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("load %s: got %v, want %q", args, err, want)
		}
	}
	if err := start(context.Background(), []string{"dry-run", "-profile", plan.P0, "-steps", steps}); err != nil {
		t.Error(err)
	}
	t.Setenv(stepsSetting, steps) // as the scripts do that start many runs
	for _, name := range plan.Profiles {
		if err := start(context.Background(), []string{"dry-run", "-profile", name, "-workers", "2"}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestExtraTime(t *testing.T) {
	approved := &budget.Prices{Approval: budget.Approval{Soft: 100, Most: 200, CleanupCost: 5, Nominal: 21600, Longest: 21600 + 5400, Cleanup: 3600}}
	if approved.Extra() != 90*time.Minute {
		t.Fatal(approved.Extra())
	}
	axes, small, pair := &site.Site{Profile: plan.Axes250}, &site.Site{Profile: plan.AxesSmall}, &site.Site{Profile: plan.Pair}
	aws := &site.Site{Profile: plan.Axes250, Repair: &site.Repair{}}
	for name, c := range map[string]struct {
		site   *site.Site
		prices *budget.Prices
		asked  time.Duration
		want   time.Duration
		err    string
	}{
		"as approved":                {axes, approved, -1, 90 * time.Minute, ""},
		"less than approved":         {axes, approved, time.Hour, time.Hour, ""},
		"more than approved":         {axes, approved, 2 * time.Hour, 0, "are approved"},
		"none":                       {axes, approved, 0, 0, ""},
		"without a budget":           {axes, nil, -1, 2 * time.Hour, ""},
		"on AWS, nobody approved it": {aws, nil, -1, 0, "names no budget"},
		"asked on a laptop":          {small, nil, 5 * time.Minute, 5 * time.Minute, ""},
		"another plan":               {pair, nil, -1, 0, ""},
		"asked for another plan":     {pair, nil, time.Hour, 0, "only for plans that look for limits"},
	} {
		got, err := extraFor(c.site, c.prices, c.asked)
		if got != c.want || (err == nil) != (c.err == "") || err != nil && !strings.Contains(err.Error(), c.err) {
			t.Errorf("%s: %v, %v", name, got, err)
		}
	}
}

func TestWhoRepairs(t *testing.T) {
	var o control.Options
	if err := repairs(t.Context(), &o, &site.Site{}, "", false); err != nil || o.Operator != nil {
		t.Errorf("somebody repairs without being asked: %v", err)
	}
	if err := repairs(t.Context(), &o, &site.Site{}, "true", false); err != nil || o.Operator == nil || o.OperatorName != "command" {
		t.Errorf("%+v, %v", o, err)
	}
	if err := repairs(t.Context(), &o, &site.Site{Repair: &site.Repair{}}, "true", false); err == nil {
		t.Error("two ways to repair")
	}
}

// A run that begins needs all machines. One that goes on must come to its end.
func TestMachinesThatDoNotListen(t *testing.T) {
	for name, value := range map[string]string{
		"AWS_ENDPOINT_URL":  "http://127.0.0.1:1", // nobody is there, and it is not AWS
		"AWS_ACCESS_KEY_ID": "none", "AWS_SECRET_ACCESS_KEY": "none", "AWS_PROFILE": "", "AWS_CONFIG_FILE": os.DevNull, "AWS_SHARED_CREDENTIALS_FILE": os.DevNull,
	} {
		t.Setenv(name, value)
	}
	o := control.Options{Log: slog.New(slog.DiscardHandler)}
	s := &site.Site{RunID: "axes7", Repair: &site.Repair{Region: "ap-south-1", Tag: "axes7", Documents: map[string]site.Document{
		"diagnose": {Name: "chat-load-axes7-diagnose", Version: "1"}, "restart": {Name: "chat-load-axes7-restart", Version: "1"},
	}}}
	if err := repairs(t.Context(), &o, s, "", false); err == nil || o.Operator != nil {
		t.Errorf("the run begins without its machines: %v", err)
	}
	if err := repairs(t.Context(), &o, s, "", true); err != nil || o.Operator == nil || o.OperatorName != "ssm" {
		t.Errorf("the run does not go on: %+v, %v", o.OperatorName, err)
	}
	s.Repair.Tag = "axes8"
	if err := repairs(t.Context(), &o, s, "", true); err == nil {
		t.Error("the tag of another run")
	}
}
