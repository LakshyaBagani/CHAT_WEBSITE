// Package ticktest has the rule by which an app keeps ticks, for the tests of
// the servers. The app has it in apps/core/src/ticks.ts.
package ticktest

import (
	"cmp"
	"math"
	"slices"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// Shown is one kind of tick of one person in one chat: everything up to UpTo has
// it, except what was saved at the times in Except. The zero value has none.
type Shown struct {
	UpTo   *commonv1.Position
	Except []*chatv1.TimeRange
}

func compare(a, b *commonv1.Position) int {
	return cmp.Or(cmp.Compare(a.GetSavedAtMs(), b.GetSavedAtMs()), cmp.Compare(a.GetMessageId(), b.GetMessageId()))
}

// Take adds a receipt. A message has the tick if this receipt says so or an
// earlier one did, so a tick never goes away.
func (s Shown) Take(r *chatv1.Receipt) Shown {
	low, high := s, Shown{r.UpTo, r.Except}
	if low.UpTo == nil {
		return high
	}
	if compare(low.UpTo, high.UpTo) > 0 {
		low, high = high, low
	}
	unsaid := append(slices.Clone(low.Except), &chatv1.TimeRange{FirstMs: low.UpTo.SavedAtMs + 1, LastMs: math.MaxInt64})
	var except []*chatv1.TimeRange
	for _, a := range high.Except {
		for _, b := range unsaid {
			if first, last := max(a.FirstMs, b.FirstMs), min(a.LastMs, b.LastMs); first <= last {
				except = append(except, &chatv1.TimeRange{FirstMs: first, LastMs: last})
			}
		}
	}
	return Shown{high.UpTo, except}
}

// TakeOld is Take of an app that does not know the exceptions.
func (s Shown) TakeOld(r *chatv1.Receipt) Shown {
	if s.UpTo == nil || compare(r.UpTo, s.UpTo) > 0 {
		return Shown{UpTo: r.UpTo}
	}
	return s
}

// Read reports whether a message counts as read. The times that a tick excepts
// are about messages that never arrived, so they do not matter for one that did.
func Read(delivered, read Shown, p *commonv1.Position) bool {
	return read.Has(p) || read.UpTo != nil && delivered.Has(p) && compare(p, read.UpTo) <= 0
}

// Has reports whether a message has the tick.
func (s Shown) Has(p *commonv1.Position) bool {
	return s.UpTo != nil && compare(p, s.UpTo) <= 0 &&
		!slices.ContainsFunc(s.Except, func(r *chatv1.TimeRange) bool { return r.FirstMs <= p.SavedAtMs && p.SavedAtMs <= r.LastMs })
}
