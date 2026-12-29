// Package budget says what a run has cost and will cost. It asks nobody: the
// prices come from a file that was written before the machines started.
package budget

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"time"
)

const (
	// oldest is how old prices may be.
	oldest = 14 * 24 * time.Hour
	// longest is more than any run takes.
	longest = 24 * time.Hour
	// staleAfter is how old the counts of what was used may be.
	staleAfter = 2 * time.Minute
	// ending is the part of Approval.Nominal that comes after the load, and the
	// least that Approval.Cleanup may be.
	ending = time.Hour
	// mostExtra is the longest that the load may last on top of its plan.
	mostExtra = 2 * time.Hour
)

// Used is what a run has used and that is not billed by the hour.
type Used struct {
	Messages      float64 `json:"messages"` // confirmed
	Copies        float64 `json:"copies"`
	FileBytes     float64 `json:"file_bytes"` // uploaded and downloaded
	EvidenceBytes float64 `json:"evidence_bytes"`
	// At is when this was counted. Zero: just now.
	At time.Time `json:"at,omitzero"`
}

// Prices are the file. All money is in one currency and with tax.
type Prices struct {
	Currency string    `json:"currency"`
	Taken    time.Time `json:"taken"`  // when somebody has looked up the prices
	Began    time.Time `json:"began"`  // when the first machine was started
	Hourly   float64   `json:"hourly"` // everything that is billed by time
	Once     float64   `json:"once"`   // everything that is paid once, also for the deletion
	// Each is the price of one unit of what the run uses. A gigabyte of evidence
	// is downloaded from AWS, one of files stays there and is far cheaper.
	PerMillionMessages float64 `json:"per_million_messages"`
	PerMillionCopies   float64 `json:"per_million_copies"`
	PerGB              float64 `json:"per_gb"` // of evidence
	PerGBFiles         float64 `json:"per_gb_files"`
	// After the load, the evidence is collected and everything is deleted. All of
	// it is billed for so long. In the file it is in nanoseconds.
	After    time.Duration `json:"after"`
	Approval Approval      `json:"approval"`
}

// Load reads the file. It refuses one that is not complete, or whose prices are
// older than 14 days.
func Load(path string) (*Prices, error) { return load(path, time.Now()) }

func load(path string, now time.Time) (*Prices, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("budget: %w", err)
	}
	// A price of 0 is allowed, but not one that nobody has given.
	var given map[string]any
	if err := json.Unmarshal(raw, &given); err != nil {
		return nil, fmt.Errorf("budget: %w", err)
	}
	approval, _ := given["approval"].(map[string]any) // without one, all of it is missing
	if names := append(missing[Prices](given), missing[Approval](approval)...); len(names) > 0 {
		return nil, fmt.Errorf("budget: missing: %s", strings.Join(names, ", "))
	}
	p := &Prices{}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(p); err != nil {
		return nil, fmt.Errorf("budget: %w", err)
	}
	if err := errors.Join(p.check(), p.fresh(now)); err != nil {
		return nil, fmt.Errorf("budget: %w", err)
	}
	return p, nil
}

// missing are the names of the fields of T that nobody has given.
func missing[T any](given map[string]any) (names []string) {
	for f := range reflect.TypeFor[T]().Fields() {
		if name := f.Tag.Get("json"); given[name] == nil {
			names = append(names, name)
		}
	}
	return names
}

// check finds what cannot be a price or a limit.
func (p *Prices) check() error {
	switch {
	case p == nil:
		return errors.New("there are no prices")
	case strings.TrimSpace(p.Currency) == "":
		return errors.New("the currency is empty")
	case p.Taken.IsZero() || p.Began.IsZero():
		return errors.New("it does not say when the prices were taken and when the run began")
	case !sound(p.Hourly, p.Once, p.PerMillionMessages, p.PerMillionCopies, p.PerGB, p.PerGBFiles):
		return errors.New("a price is below 0 or not a number")
	case p.Hourly == 0:
		return errors.New("the machines cannot be free")
	case p.After <= 0 || p.After > longest:
		return fmt.Errorf("%v cannot be the time after the load", p.After)
	}
	if err := p.Approval.check(); err != nil {
		return err
	}
	if reserve := seconds(p.Approval.Cleanup); p.After < reserve {
		return fmt.Errorf("%v are paid for after the load, less than the %v that are reserved", p.After, reserve)
	}
	return nil
}

func (p *Prices) fresh(now time.Time) error {
	switch age := now.Sub(p.Taken); {
	case age > oldest:
		return fmt.Errorf("the prices are of %s, more than 14 days ago", p.Taken.Format(time.DateOnly))
	case age < 0:
		return fmt.Errorf("the prices are of %s, which is not over", p.Taken.Format(time.DateOnly))
	}
	return nil
}

func sound(numbers ...float64) bool {
	for _, n := range numbers {
		if !(n >= 0) || math.IsInf(n, 0) { // also false for NaN
			return false
		}
	}
	return true
}

// Forecast is what the run will have cost when everything is deleted, if the
// load ends at end. Until then it uses as much an hour as on average so far. An
// end that is over counts as now.
func (p *Prices) Forecast(now, end time.Time, u Used) float64 {
	if end.Before(now) {
		end = now
	}
	so := now.Sub(p.Began)
	more := 1.0
	if so > 0 {
		more = float64(end.Sub(p.Began)) / float64(so)
	}
	const million, gigabyte = 1e6, 1e9
	use := u.Messages/million*p.PerMillionMessages + u.Copies/million*p.PerMillionCopies +
		u.EvidenceBytes/gigabyte*p.PerGB + u.FileBytes/gigabyte*p.PerGBFiles
	return p.Once + p.Hourly*(end.Sub(p.Began)+p.After).Hours() + use*more
}

// Short says why no more load may be paid for, or "". It also says no when the
// prices, the times or the counts make no sense: then nobody knows the cost.
func (p *Prices) Short(now, end time.Time, u Used) string {
	if err := p.check(); err != nil {
		return "the prices cannot be used: " + err.Error()
	}
	if err := p.fresh(now); err != nil {
		return err.Error()
	}
	switch {
	case now.Before(p.Began) || now.Sub(p.Began) > longest:
		return fmt.Sprintf("the clock says %s, but the run began at %s", now.UTC().Format(time.RFC3339), p.Began.UTC().Format(time.RFC3339))
	case !now.Before(end):
		return "the time for load is over since " + end.UTC().Format(time.RFC3339)
	case end.Sub(p.Began) > longest:
		return fmt.Sprintf("the load cannot end at %s, more than a day after the run began", end.UTC().Format(time.RFC3339))
	case !sound(u.Messages, u.Copies, u.FileBytes, u.EvidenceBytes):
		return "what the run has used is below 0 or not a number"
	}
	if !u.At.IsZero() && now.Sub(u.At) > staleAfter {
		return fmt.Sprintf("what the run has used was counted %.0f s ago, so nobody knows what it costs", now.Sub(u.At).Seconds())
	}
	a := p.Approval
	if last := p.Began.Add(seconds(a.Longest) - seconds(a.Cleanup)); end.After(last) {
		return fmt.Sprintf("the load would end at %s, and by the approved time it must end at %s", end.UTC().Format(time.RFC3339), last.UTC().Format(time.RFC3339))
	}
	if f := p.Forecast(now, end, u); f > a.Most-a.CleanupCost {
		return fmt.Sprintf("the run would cost %.2f %s until everything is deleted; %.2f are approved, and %.2f of them are kept for the cleanup",
			f, p.Currency, a.Most, a.CleanupCost)
	}
	return ""
}

// Approval is what the owner of the account has allowed. There is no default: a
// run in the cloud without it does not start.
type Approval struct {
	Soft        float64 `json:"soft_budget_usd"`                    // above it there is only a note
	Most        float64 `json:"approved_max_cost_usd"`              // with tax, until everything is deleted
	Nominal     int     `json:"nominal_runtime_seconds"`            // of the whole plan, with its setup and its end
	Longest     int     `json:"approved_max_runtime_seconds"`       // of the whole run
	Cleanup     int     `json:"guaranteed_cleanup_reserve_seconds"` // after the load
	CleanupCost float64 `json:"cleanup_cost_reserve_usd"`           // for what is billed later
}

// check names everything that makes no sense, not only the first.
func (a Approval) check() error {
	var bad []error
	say := func(wrong bool, format string, args ...any) {
		if wrong {
			bad = append(bad, fmt.Errorf(format, args...))
		}
	}
	say(!sound(a.Soft) || a.Soft == 0, "soft_budget_usd must be an amount above 0")
	say(!sound(a.Most) || a.Most == 0, "approved_max_cost_usd must be an amount above 0")
	say(!sound(a.CleanupCost) || a.CleanupCost == 0, "cleanup_cost_reserve_usd must be an amount above 0")
	say(a.CleanupCost >= a.Most, "cleanup_cost_reserve_usd leaves nothing of approved_max_cost_usd for the run")
	say(seconds(a.Cleanup) < ending, "guaranteed_cleanup_reserve_seconds must be at least %.0f", ending.Seconds())
	say(seconds(a.Nominal) <= ending, "nominal_runtime_seconds must be more than the %.0f after the load", ending.Seconds())
	say(seconds(a.Longest) > longest, "approved_max_runtime_seconds is more than a day")
	need := a.planned() + seconds(a.Cleanup)
	say(seconds(a.Longest) < need, "approved_max_runtime_seconds must be at least %.0f: the plan and the cleanup need them", need.Seconds())
	return errors.Join(bad...)
}

// planned is the time of the setup and of the plan.
func (a Approval) planned() time.Duration { return seconds(a.Nominal) - ending }

func seconds(n int) time.Duration { return time.Duration(n) * time.Second }

// Extra is how much longer than the plan the load may last: what is left of the
// approved time after the setup, the plan and the reserve for the cleanup.
func (p *Prices) Extra() time.Duration {
	if p == nil || p.Approval.check() != nil {
		return 0
	}
	a := p.Approval
	return min(seconds(a.Longest)-a.planned()-seconds(a.Cleanup), mostExtra)
}

// Over says that the forecast is above the soft budget, or "". It ends nothing:
// whoever asks writes it down once, and goes on.
func (p *Prices) Over(now, end time.Time, u Used) string {
	if p.check() != nil { // Short says so
		return ""
	}
	f := p.Forecast(now, end, u)
	if f <= p.Approval.Soft {
		return ""
	}
	return fmt.Sprintf("the run would cost %.2f %s, more than the planned %.0f; %.2f are approved, so it goes on", f, p.Currency, p.Approval.Soft, p.Approval.Most)
}
