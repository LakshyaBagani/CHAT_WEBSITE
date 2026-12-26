package main

import (
	"context"
	"strings"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
)

func TestCommands(t *testing.T) {
	t.Setenv("LOAD_TOKEN", "short")
	t.Chdir(t.TempDir())
	for args, want := range map[string]string{
		"":                               "choose a command",
		"fly":                            "choose a command",
		"dry-run -profile enormous":      "unknown profile",
		"dry-run small":                  `what is "small"`,
		"dry-run -profile core -stretch": "no such optional part",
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
	for _, name := range plan.Profiles {
		if err := start(context.Background(), []string{"dry-run", "-profile", name, "-workers", "2"}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
