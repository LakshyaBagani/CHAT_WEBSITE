package userlog

import (
	"cmp"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// maxHidden is how many ranges are kept for one sender. Then the two oldest
// become one, and later ticks say nothing about what is between them.
const maxHidden = 16

const (
	// everyone is the key of the row about messages of all senders.
	everyone = "*"
	// copyDelay is how long a group message can take to a member's log: as long as
	// Kafka keeps it, first in chat.copies and then in chat.copies.retry.
	copyDelay = 10 * 24 * time.Hour
)

func (b *Batch) hidden(sender string) *chatv1.HiddenRow {
	if row, ok := b.put[RowKey{KindHidden, sender}].(*chatv1.HiddenRow); ok {
		return row
	}
	return b.s.hidden[sender]
}

// noteHidden keeps the times of messages that the owner of the log never gets,
// because he had blocked the sender. A tick counts for everything up to a
// position, so it must name what it does not count for. at is the time of a
// message that was just saved.
func (b *Batch) noteHidden(sender string, at int64, hidden bool) {
	old := b.hidden(sender)
	if !b.s.limits.Fixes.BlockedTicks || !hidden && !old.GetOpen() {
		return
	}
	row := &chatv1.HiddenRow{Open: hidden}
	if old != nil {
		row.Ranges = proto.CloneOf(old).Ranges
	}
	switch n := len(row.Ranges); {
	case !hidden: // the next hidden one begins a new range
	case old.GetOpen():
		row.Ranges[n-1].LastMs = at
	default:
		addRange(row, at, at)
	}
	b.add(Row{RowKey: RowKey{KindHidden, sender}, Body: row})
}

func addRange(row *chatv1.HiddenRow, first, last int64) {
	n := len(row.Ranges)
	if n > 0 && first <= row.Ranges[n-1].LastMs+1 {
		row.Ranges[n-1].LastMs = max(row.Ranges[n-1].LastMs, last)
		return
	}
	if n == maxHidden {
		row.Ranges[1].FirstMs = row.Ranges[0].FirstMs
		row.Ranges = row.Ranges[1:]
	}
	row.Ranges = append(row.Ranges, &chatv1.TimeRange{FirstMs: first, LastMs: last})
}

// completeUntil is the time until which everything that came into the log was
// confirmed by some device, or is in the row of everybody. 0: not known.
func (b *Batch) completeUntil() (until int64) {
	if b.s.LogSeq == 0 { // nothing came yet
		return b.At.UnixMilli() - 1
	}
	for _, d := range b.devices() {
		until = max(until, d.CompleteUntilMs)
	}
	return until
}

// expired returns the row of everybody with what has expired by now and never
// came to any device. No row says any more whose messages these were, so it
// holds for all senders. added: it says more than the saved one.
func (b *Batch) expired() (row *chatv1.HiddenRow, added bool) {
	row = b.hidden(everyone)
	since, gone := b.completeUntil(), b.At.Add(-messageTTL).UnixMilli()
	if !b.s.limits.Fixes.ExpiredTicks || since == 0 || gone <= since {
		return row, false
	}
	if row == nil {
		row = &chatv1.HiddenRow{}
	}
	row = proto.CloneOf(row)
	addRange(row, since+1, gone)
	return row, true
}

// noteComplete is called when a device is the first to confirm everything up to a
// seq.
func (b *Batch) noteComplete(device string, seq int64) {
	since := b.completeUntil()
	if row, added := b.expired(); added {
		b.add(Row{RowKey: RowKey{KindHidden, everyone}, Body: row})
	}
	until := b.At.UnixMilli() - 1
	if i, _ := b.s.find(seq + 1); seq < b.s.tailFrom {
		until = 0 // the next one is not in memory
	} else if i < len(b.s.tail) {
		// The database rounds the time that a message has left.
		until = b.s.tail[i].expires.Add(-messageTTL - 2*time.Second).UnixMilli()
	}
	if until > since {
		d := proto.CloneOf(b.device(device))
		d.CompleteUntilMs = until
		b.putDevice(device, d)
	}
}

// exceptions returns the times that a tick says nothing about: when messages have
// expired and, in a direct chat, when the sender was blocked.
func (b *Batch) exceptions(key tickKey, upTo *commonv1.Position) []*chatv1.TimeRange {
	var expired *chatv1.HiddenRow
	if b.s.limits.Fixes.ExpiredTicks {
		expired, _ = b.expired()
	}
	return b.s.exceptions(key, upTo, expired, b.hidden(key.sender))
}

// exceptions gets the row of everybody, or nil, and the one of the sender.
func (s *State) exceptions(key tickKey, upTo *commonv1.Position, expired, blocked *chatv1.HiddenRow) (except []*chatv1.TimeRange) {
	direct := key.kind == commonv1.ChatKind_CHAT_KIND_DIRECT
	var all []*chatv1.TimeRange
	if s.limits.Fixes.ExpiredTicks {
		for _, r := range expired.GetRanges() {
			if !direct { // the position has the time of the sender's log
				r = &chatv1.TimeRange{FirstMs: r.FirstMs - copyDelay.Milliseconds(), LastMs: r.LastMs}
			}
			all = append(all, r)
		}
	}
	if s.limits.Fixes.BlockedTicks && direct {
		all = append(all, blocked.GetRanges()...)
		slices.SortStableFunc(all, func(a, b *chatv1.TimeRange) int { return cmp.Compare(a.FirstMs, b.FirstMs) })
	}
	for _, r := range all {
		if r.FirstMs > upTo.GetSavedAtMs() {
			break
		}
		if n := len(except); n > 0 && r.FirstMs <= except[n-1].LastMs {
			except[n-1] = &chatv1.TimeRange{FirstMs: except[n-1].FirstMs, LastMs: max(except[n-1].LastMs, r.LastMs)}
			continue
		}
		except = append(except, r)
	}
	return except
}
