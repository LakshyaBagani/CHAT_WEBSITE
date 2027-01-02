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
	// expiryMargin is how much longer than now a range of the journal lasts, so that
	// the acks that wait for it can be saved.
	expiryMargin = time.Minute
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
	if b.s.LogSeq == 0 || b.s.journaled() && b.s.journal.top == 0 && len(b.devices()) == 0 { // nothing came yet
		return b.At.UnixMilli() - 1
	}
	for _, d := range b.devices() {
		until = max(until, d.CompleteUntilMs)
	}
	if b.s.journaled() {
		until = max(until, b.s.completeUntil())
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
	if b.s.journaled() {
		gone += expiryMargin.Milliseconds()
	}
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
	if until := b.s.completeAt(seq, b.At); until > since {
		d := proto.CloneOf(b.device(device))
		d.CompleteUntilMs = until
		b.putDevice(device, d)
	}
}

// completeAt is the time until which nothing is missing once everything up to a seq
// is confirmed. 0: not known, because the next one is not in memory.
func (s *State) completeAt(seq int64, now time.Time) int64 {
	switch i, _ := s.find(seq + 1); {
	case seq < s.tailFrom:
		return 0
	case i < len(s.tail):
		// The database rounds the time that a message has left.
		return s.tail[i].expires.Add(-messageTTL - 2*time.Second).UnixMilli()
	}
	return now.UnixMilli() - 1
}

// completeUntil is Batch.completeUntil for the journal, as far as it is saved.
func (s *State) completeUntil() (until int64) {
	for _, d := range s.devices {
		until = max(until, d.CompleteUntilMs)
	}
	if n := len(s.hidden[everyone].GetRanges()); n > 0 {
		until = max(until, s.hidden[everyone].Ranges[n-1].LastMs)
	}
	return max(until, s.finishedTo[WorkComplete])
}

// ExpiredUnseen reports whether messages can have expired before any device had
// them, and no row says so yet. Then no ack may be saved before a batch with
// PlanExpired: its double ticks would count for these messages too. Only with the
// journal; without it, the batch of an ack does both.
func (s *State) ExpiredUnseen(now time.Time) bool {
	if !s.journaled() || s.Deleted || !s.limits.Fixes.ExpiredTicks {
		return false
	}
	since := s.completeUntil()
	return since > 0 && now.Add(-messageTTL).UnixMilli() > since
}

// PlanExpired notes the times of what has expired unseen.
func (s *State) PlanExpired(b *Batch) {
	if b.gone() {
		return
	}
	if row, added := b.expired(); added {
		b.add(Row{RowKey: RowKey{KindHidden, everyone}, Body: row})
	}
}

// NoteAcks prepares the time that goes with acks into their plain write. Call it
// before JournalWrite.
func (s *State) NoteAcks(acks Acks, now time.Time) {
	if s.Deleted || !s.limits.Fixes.ExpiredTicks {
		return
	}
	highest := int64(0)
	for id, seq := range acks {
		if d := s.devices[id.String()]; d != nil && d.State != removed {
			highest = max(highest, min(seq, s.journal.top))
		}
	}
	if at := s.completeAt(highest, now); highest >= s.deliveredTo() && at > s.journal.complete {
		s.journal.complete, s.journal.completeSeq = at, highest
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
				r = &chatv1.TimeRange{FirstMs: max(min(r.FirstMs, 1), r.FirstMs-copyDelay.Milliseconds()), LastMs: r.LastMs}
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
