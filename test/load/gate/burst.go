package gate

import (
	"math"
	"slices"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

const minute = int(time.Minute / stats.Width) // windows

// Waiting is how much work waited in the backend at a time since the start.
type Waiting struct {
	At time.Duration
	N  float64
}

// Burst is what a short time with many more messages has shown. The rates are of
// one second.
type Burst struct {
	Planned   float64 `json:"planned_rps"`
	Offered   float64 `json:"offered_rps"` // written by the phones
	Confirmed float64 `json:"confirmed_rps"`
	Delivered float64 `json:"delivered_rps"` // copies that came to other phones
	// All of these count from the end of the burst. Null: it has not happened as
	// long as anybody watched.
	Drained   stats.Number `json:"drained_s"`   // the waiting work was back to where it was before
	Steady    stats.Number `json:"steady_s"`    // two good minutes in a row were over
	Recovered stats.Number `json:"recovered_s"` // both
}

// NewBurst looks at the windows of a burst, at those after it, and at the work
// that waited before and after. planned is how many messages the burst had.
func NewBurst(burst, after []stats.Window, waiting []Waiting, planned float64, begin, end time.Duration, l Limits) Burst {
	seconds := max((end - begin).Seconds(), 1)
	seen := max(float64(len(burst))*stats.Width.Seconds(), 1)
	rate := func(name string) float64 { return float64(Sum(burst, name)) / seen }
	b := Burst{
		Planned: planned / seconds, Offered: rate(phone.Sent), Confirmed: rate(phone.Confirmed), Delivered: rate(phone.Copies),
		Drained: drained(waiting, begin, end), Steady: steady(after, end, l),
	}
	b.Recovered = max(b.Drained, b.Steady) // not a number if one of them is not
	return b
}

const (
	usualFor = 2 * time.Minute // before a burst: the waiting work goes up and down
	inARow   = 3               // looks: the waiting work is really down
)

// drained is when the waiting work was back to where it was.
func drained(waiting []Waiting, begin, end time.Duration) stats.Number {
	usual, known, low := 0.0, false, 0
	var since time.Duration
	for _, w := range waiting {
		switch {
		case w.At < begin-usualFor || w.At >= begin && w.At < end:
		case w.At < begin:
			usual, known = max(usual, w.N), true
		case w.N > usual:
			low = 0
		default:
			if low++; low == 1 {
				since = w.At
			}
			if known && low == inARow {
				return stats.Number((since - end).Seconds())
			}
		}
	}
	return stats.Number(math.NaN())
}

// steady is when two good minutes in a row were over.
func steady(after []stats.Window, end time.Duration, l Limits) stats.Number {
	for n := 2 * minute; n <= len(after); n++ {
		if good(after[n-2*minute:n-minute], l) && good(after[n-minute:n], l) {
			return stats.Number((time.Duration(after[n-1].Index+1)*stats.Width - end).Seconds())
		}
	}
	return stats.Number(math.NaN())
}

// good reports whether the messages of a minute meet their goals. Phones without
// a connection have not even sent theirs.
func good(windows []stats.Window, l Limits) bool {
	share, due := Missed(windows)
	if float64(due)*share > 1 && share > 1-l.FirstTry {
		return false
	}
	return !slices.ContainsFunc(judgeMessages(windows, l), func(c Check) bool { return !c.OK })
}
