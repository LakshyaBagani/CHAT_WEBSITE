package budget

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var began = time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)

func at(hours float64) time.Time { return began.Add(time.Duration(hours * float64(time.Hour))) }

func prices() Prices {
	return Prices{
		Currency: "USD", Taken: time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC), Began: began,
		Hourly: 8, Once: 4, PerMillionMessages: 0.05, PerMillionCopies: 0.01, PerGB: 0.2, PerGBFiles: 0.01,
		After:    90 * time.Minute,
		Approval: Approval{Soft: 60, Most: 100, Nominal: 21600, Longest: 28800, Cleanup: 3600, CleanupCost: 10},
	}
}

func TestForecast(t *testing.T) {
	// 100 x 0.05 + 400 x 0.01 + 10 x 0.2 + 100 x 0.01 = 12
	used := Used{Messages: 100e6, Copies: 400e6, EvidenceBytes: 10e9, FileBytes: 100e9}
	for name, c := range map[string]struct {
		now, end float64
		used     Used
		want     float64
	}{
		"nothing used":                {1, 5, Used{}, 4 + 8*6.5},
		"the end is now":              {5, 5, used, 4 + 8*6.5 + 12},
		"as much again":               {2.5, 5, used, 4 + 8*6.5 + 24},
		"an end that is over":         {3, 2, used, 4 + 8*4.5 + 12},
		"only messages":               {5, 5, Used{Messages: 100e6}, 56 + 5},
		"only copies":                 {5, 5, Used{Copies: 400e6}, 56 + 4},
		"only evidence":               {5, 5, Used{EvidenceBytes: 10e9}, 56 + 2},
		"only files":                  {5, 5, Used{FileBytes: 100e9}, 56 + 1},
		"in the moment of the start":  {0, 5, Used{}, 56},
		"a clock before the start":    {-1, 5, Used{}, 56},
		"an earlier end is cheaper":   {1, 2, Used{}, 4 + 8*3.5},
		"an hour more costs an hour":  {1, 3, Used{}, 4 + 8*4.5},
		"half of the time, half used": {4, 6, Used{Messages: 100e6}, 4 + 8*7.5 + 7.5},
	} {
		p := prices()
		if got := p.Forecast(at(c.now), at(c.end), c.used); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

func TestShort(t *testing.T) {
	for name, c := range map[string]struct {
		change   func(*Prices)
		now, end float64
		used     Used
		want     string // "": there is money
	}{
		"enough": {nil, 1, 5, Used{}, ""},
		// 56 + 680 x 0.05 = 90
		"just above the reserve":      {nil, 5, 5.0000001, Used{Messages: 681e6}, "the run would cost 90.05 USD until everything is deleted; 100.00 are approved, and 10.00 of them are kept for the cleanup"},
		"just below it":               {nil, 5, 5.0000001, Used{Messages: 679e6}, ""},
		"above the soft budget only":  {nil, 5, 5.0000001, Used{Messages: 200e6}, ""},
		"a larger approval":           {func(p *Prices) { p.Approval.Most = 150 }, 5, 5.0000001, Used{Messages: 1000e6}, ""},
		"the last approved minute":    {nil, 1, 7, Used{}, ""},
		"after the approved time":     {nil, 1, 7.01, Used{}, "by the approved time it must end at 2026-12-30T17:00:00Z"},
		"counted a moment ago":        {nil, 1, 5, Used{At: at(1).Add(-staleAfter)}, ""},
		"counted long ago":            {nil, 1, 5, Used{At: at(1).Add(-staleAfter - time.Second)}, "counted 121 s ago"},
		"no approval":                 {func(p *Prices) { p.Approval = Approval{} }, 1, 5, Used{}, "approved_max_cost_usd"},
		"what is still to come":       {nil, 2.5, 5, Used{Messages: 400e6}, "96.00 USD"},
		"an earlier end":              {nil, 2.5, 3, Used{Messages: 400e6}, ""},
		"an expensive attempt before": {func(p *Prices) { p.Once = 40 }, 1, 5, Used{}, "92.00 USD"},
		"the time is over":            {nil, 5, 5, Used{}, "over since 2026-12-30T15:00:00Z"},
		"no end":                      {nil, 1, -1e5, Used{}, "over since"},
		"an end next week":            {nil, 1, 170, Used{}, "more than a day"},
		"a clock before the start":    {nil, -0.1, 5, Used{}, "the clock says"},
		"a clock of another day":      {nil, 25, 26, Used{}, "the clock says"},
		"old prices":                  {func(p *Prices) { p.Taken = began.Add(-14*24*time.Hour - time.Second) }, 0, 5, Used{}, "more than 14 days"},
		"prices of tomorrow":          {func(p *Prices) { p.Taken = began.Add(24 * time.Hour) }, 1, 5, Used{}, "not over"},
		"nothing in the file":         {func(p *Prices) { *p = Prices{} }, 1, 5, Used{}, "cannot be used"},
		"no price for the machines":   {func(p *Prices) { p.Hourly = 0 }, 1, 5, Used{}, "cannot be free"},
		"a price that is no number":   {func(p *Prices) { p.PerGB = math.NaN() }, 1, 5, Used{}, "not a number"},
		"less than nothing used":      {nil, 1, 5, Used{Copies: -1}, "below 0"},
		"a count that is no number":   {nil, 1, 5, Used{Messages: math.NaN()}, "not a number"},
		"a count without an end":      {nil, 1, 5, Used{FileBytes: math.Inf(1)}, "not a number"},
	} {
		p := prices()
		if c.change != nil {
			c.change(&p)
		}
		got := p.Short(at(c.now), at(c.end), c.used)
		if (got == "") != (c.want == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
	if got := (*Prices)(nil).Short(at(1), at(5), Used{}); !strings.Contains(got, "no prices") {
		t.Errorf("no prices: %q", got)
	}
}

func TestLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "budget.json")
	// written is the good file with one name changed; nil takes it out.
	written := func(name string, value any) string {
		t.Helper()
		raw, err := json.Marshal(prices())
		if err != nil {
			t.Fatal(err)
		}
		var all map[string]any
		if err := json.Unmarshal(raw, &all); err != nil {
			t.Fatal(err)
		}
		if name != "" {
			all[name] = value
			if value == nil {
				delete(all, name)
			}
		}
		if raw, err = json.Marshal(all); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, days := range []float64{0, 1, 12} { // the prices are 34 hours older than the run
		p, err := load(written("", nil), at(24*days))
		if err != nil || *p != prices() {
			t.Errorf("after %v days: %+v, %v", days, p, err)
		}
	}
	if _, err := load(written("", nil), at(24*13)); err == nil || !strings.Contains(err.Error(), "more than 14 days") {
		t.Errorf("old prices: %v", err)
	}
	if _, err := load(written("per_million_copies", 0), at(1)); err != nil {
		t.Errorf("something that costs nothing: %v", err)
	}
	for _, name := range []string{"currency", "taken", "began", "hourly", "once", "per_million_messages", "per_million_copies", "per_gb", "per_gb_files", "after",
		"approval"} {
		if _, err := load(written(name, nil), at(1)); err == nil || !strings.Contains(err.Error(), "missing: "+name) {
			t.Errorf("without %s: %v", name, err)
		}
	}
	for name, c := range map[string]struct {
		name  string
		value any
		want  string
	}{
		"a typo":                {"houry", 3, "houry"},
		"a price below 0":       {"per_gb", -1, "below 0"},
		"free machines":         {"hourly", 0, "cannot be free"},
		"no time after":         {"after", 0, "time after the load"},
		"half of an approval":   {"approval", map[string]any{"soft_budget_usd": 100, "nominal_runtime_seconds": 21600, "guaranteed_cleanup_reserve_seconds": 3600}, "missing: approved_max_cost_usd, approved_max_runtime_seconds, cleanup_cost_reserve_usd"},
		"an empty value":        {"approval", map[string]any{"approved_max_cost_usd": nil}, "approved_max_cost_usd"},
		"less than the reserve": {"after", time.Minute, "less than the 1h0m0s"},
		"not a time":            {"began", "yesterday", "yesterday"},
	} {
		if _, err := load(written(c.name, c.value), at(1)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := Load(path + ".not-there"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("no file: %v", err)
	}
}

func TestApproval(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*Approval)
		extra  time.Duration
		want   []string // what is wrong
	}{
		"eight hours":           {func(*Approval) {}, 2 * time.Hour, nil},
		"six hours":             {func(a *Approval) { a.Longest = 21600 }, 0, nil},
		"seven hours":           {func(a *Approval) { a.Longest = 25200 }, time.Hour, nil},
		"ten hours":             {func(a *Approval) { a.Longest = 36000 }, 2 * time.Hour, nil},
		"a longer cleanup":      {func(a *Approval) { a.Cleanup = 5400 }, 90 * time.Minute, nil},
		"nothing":               {func(a *Approval) { *a = Approval{} }, 0, []string{"soft_budget_usd", "approved_max_cost_usd", "cleanup_cost_reserve_usd", "guaranteed_cleanup_reserve_seconds", "nominal_runtime_seconds"}},
		"a second too short":    {func(a *Approval) { a.Longest = 21599 }, 0, []string{"approved_max_runtime_seconds must be at least 21600"}},
		"no room for a cleanup": {func(a *Approval) { a.Longest, a.Cleanup = 21600, 3601 }, 0, []string{"approved_max_runtime_seconds must be at least 21601"}},
		"more than a day":       {func(a *Approval) { a.Longest = 86401 }, 0, []string{"more than a day"}},
		"a short cleanup":       {func(a *Approval) { a.Cleanup = 3599 }, 0, []string{"guaranteed_cleanup_reserve_seconds must be at least 3600"}},
		"endless money":         {func(a *Approval) { a.Most = math.Inf(1) }, 0, []string{"approved_max_cost_usd"}},
		"no reserve":            {func(a *Approval) { a.CleanupCost = 0 }, 0, []string{"cleanup_cost_reserve_usd"}},
		"only a reserve":        {func(a *Approval) { a.CleanupCost = 100 }, 0, []string{"leaves nothing"}},
	} {
		p := prices()
		c.change(&p.Approval)
		if got := p.Extra(); got != c.extra {
			t.Errorf("%s: %v more, want %v", name, got, c.extra)
		}
		err := p.Approval.check()
		if (err == nil) != (c.want == nil) {
			t.Errorf("%s: %v", name, err)
		}
		for _, want := range c.want {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s: %v, want %q", name, err, want)
			}
		}
	}
	if got := (*Prices)(nil).Extra(); got != 0 {
		t.Errorf("without prices there are %v more", got)
	}
}

func TestOver(t *testing.T) {
	p := prices() // 56 without any use, and the soft budget is 60
	if got := p.Over(at(5), at(5), Used{Messages: 80e6}); got != "" {
		t.Errorf("at the soft budget: %q", got)
	}
	used := Used{Messages: 100e6}
	if got := p.Over(at(5), at(5), used); !strings.Contains(got, "61.00 USD, more than the planned 60") {
		t.Errorf("above it: %q", got)
	}
	if got := p.Short(at(5), at(5.1), used); got != "" {
		t.Errorf("the soft budget has ended the load: %q", got)
	}
	if got := (*Prices)(nil).Over(at(5), at(5), used); got != "" {
		t.Errorf("no prices: %q", got)
	}
}
