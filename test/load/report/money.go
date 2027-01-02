package report

import (
	"fmt"
	"math"
	"path/filepath"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// money reads the prices and what the owner has approved. Both are in one file.
func (r *Report) money(run string) {
	var p budget.Prices
	if err := read(filepath.Join(run, control.PricesFile), &p); err != nil {
		if !missingFile(err) { // a run on a laptop costs nothing
			r.miss("The prices of this run could not be read", err)
		}
		return
	}
	r.prices = &p
}

// forecasts are what the run would cost at the start, and when it was first above
// the note, in seconds. Below zero: never. They are worked out again from the
// prices, with the numbers of the phones.
func (r *Report) forecasts() (first, noted float64) {
	p, length := r.prices, time.Duration(0)
	for _, s := range r.Manifest.Timeline {
		length += s.Length()
	}
	length = max(length, time.Duration(r.Result.Seconds*float64(time.Second)))
	start := r.Manifest.Start
	first, noted = p.Forecast(start, start.Add(length), budget.Used{}), -1
	if p.Approval.Soft <= 0 {
		return first, noted
	}
	var used budget.Used
	if first > p.Approval.Soft {
		return first, 0
	}
	for _, w := range r.windows {
		add(&used, w)
		at := time.Duration(w.Index+1) * stats.Width
		if p.Forecast(start.Add(at), start.Add(length), used) > p.Approval.Soft {
			return first, at.Seconds()
		}
	}
	return first, noted
}

func add(u *budget.Used, w stats.Window) {
	u.Messages += float64(w.Counts[phone.Confirmed])
	u.Copies += float64(w.Counts[phone.Copies])
	u.FileBytes += float64(w.Counts[bytesUp] + w.Counts[bytesDown])
}

func (r *Report) paid(line func(string, ...any)) {
	if r.prices == nil {
		line("| Cost | not known: the run has no prices |")
		return
	}
	p, a := r.prices, r.prices.Approval
	if a.Most > 0 {
		line("| Approved by the owner (planned) | at most %.2f %s with tax, until everything is deleted, and at most %s from the first machine to the last; %.2f of it only for what is billed after the load |", a.Most, p.Currency, clock(float64(a.Longest)), a.CleanupCost)
	} else {
		line("| Approved by the owner | not written down |")
	}
	first, noted := r.forecasts()
	line("| Forecast at the start (calculated) | %.2f %s, if the whole plan had run, without what messages and files cost |", first, p.Currency)
	if a.Soft > 0 {
		text := "the forecast never was above it"
		if noted >= 0 {
			text = "the forecast was above it after " + clock(noted)
		}
		line("| Note at %.0f %s, which stops nothing (calculated) | %s |", a.Soft, p.Currency, text)
	}
	var used budget.Used
	for _, w := range r.windows {
		add(&used, w)
	}
	end := r.Manifest.Start.Add(time.Duration(r.Result.Seconds * float64(time.Second)))
	limit := ""
	if a.Most > 0 {
		limit = fmt.Sprintf(". Growth had to stop before a forecast of %.0f", a.Most-a.CleanupCost)
	}
	line("| Cost at the end | about %.2f %s: a calculation from prices of %s, not the bill. It has the time until everything is deleted, but not the copies of the evidence%s |",
		p.Forecast(end, end, used), p.Currency, p.Taken.Format(time.DateOnly), limit)
}

// headline is the answer in one sentence for each part. It has only original
// messages in it.
func (r *Report) headline(line func(string, ...any)) {
	line("Only original messages are counted as messages here. Reactions, edits, deletes, copies and repeats are not; they have their own numbers below.\n")
	for _, p := range r.parts() {
		a := r.axis(p.phase)
		if p.phase == plan.Rising || !ran(a) || a.Best == nil {
			continue
		}
		windows, _ := r.at(a.Best)
		if len(windows) == 0 {
			line("- **%s:** %s (planned; there are no numbers of it); %s.", p.name, load(p.phase, a.Best.Level), r.confirmation(a))
			continue
		}
		seconds, sent := float64(len(windows))*stats.Width.Seconds(), int64(0)
		for _, w := range windows {
			sent += w.Counts[phone.Confirmed]
		}
		line("- **%s:** %s users online and %s messages/s confirmed (measured for %s); %s.", p.name, whole(float64(windows[len(windows)-1].Gauges["online"])), some(math.Round(10*float64(sent)/seconds)/10), lasted(seconds), r.confirmation(a))
	}
	line("%s", "")
}
