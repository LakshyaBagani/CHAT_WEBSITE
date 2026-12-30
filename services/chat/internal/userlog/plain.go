package userlog

import (
	"cmp"
	"slices"
	"strconv"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

// Split says what is saved by plain writes, which have no condition: they are
// cheaper, but the database does not refuse those of an old master. So they hold
// only what stays true and can be repeated, late or in any order: ticks never
// change, and the other numbers only grow.
type Split struct {
	Read     bool // read the tables of plain writes, and clean them up
	Receipts bool // ticks for the owner of the log
	Tasks    bool // tasks that Kafka has
	Progress bool // ticks that a device has confirmed
	Journal  bool // everything but what a user sends: one conditional batch for each message
}

// reserve is how many numbers a batch sets aside for ticks. A number may only
// leave this server if the saved LogSeq is at least as high: a new master goes on
// above it, so it can never give the same number to a message. An ack for the
// tick would then confirm a message that no device has.
const reserve = 1000

const (
	// TickTTL is how long ticks wait for a device.
	TickTTL = messageTTL
	// ProgressTTL is longer than TickTTL: the number must outlive the ticks.
	ProgressTTL = 60 * 24 * time.Hour
	// IDTTL is that of rows in entry_ids, the same as in user_log.
	IDTTL = idTTL
	// DeleteAhead is how far the timestamp of a delete without a condition is ahead
	// of the clock, so that it also covers what an old master writes later.
	DeleteAhead = 24 * time.Hour
)

// Work is a kind of task, or something else that is finished up to a number.
type Work string

const (
	WorkCopy      Work = "copy"
	WorkReceipts  Work = "receipts"
	WorkMediaLink Work = "media_link"
	WorkPush      Work = "push"

	// WorkDelivered: the senders of all entries up to this seq have their double
	// ticks, or a saved task has them.
	WorkDelivered Work = "delivered"
	// WorkIDs: all plain entries up to this seq have a row in entry_ids, and none
	// of a failed write is left.
	WorkIDs Work = "ids"
	// WorkReal: the entry with this seq is real, and all masters know it.
	WorkReal Work = "real"
	// WorkComplete is no seq but a time in ms. Everything that came into the log
	// until then was confirmed by some device, or is in the row of everybody. Only
	// with Fixes.ExpiredTicks. It may be too low, never too high.
	WorkComplete Work = "complete"
)

func workOf(t *chatv1.TaskRow) Work {
	switch t.GetWork().(type) {
	case *chatv1.TaskRow_Copy:
		return WorkCopy
	case *chatv1.TaskRow_Receipts:
		return WorkReceipts
	case *chatv1.TaskRow_MediaLink:
		return WorkMediaLink
	case *chatv1.TaskRow_Push:
		return WorkPush
	}
	return "" // newer than this code
}

// taskSeq is the seq in the key of a task, or 0 if the key has none. Such a task
// never counts as finished here.
func taskSeq(key string) int64 {
	n, err := strconv.ParseInt(key[:min(16, len(key))], 16, 64)
	if err != nil {
		return 0
	}
	return n
}

// PlainWrite is a change that is saved without a condition.
type PlainWrite struct {
	Entries   []*chatv1.LogEntry // new, with their seq
	Links     []*chatv1.LogEntry // only of a group, see journal.links
	Tasks     []PlainTask
	IDs       []IDRow          // of entries that are settled
	Finished  map[Work]int64   // everything of this kind up to this number is finished
	Confirmed map[string]int64 // this device has everything up to this seq
	Groups    map[string]int64 // how far the user is in the logs of his groups; the migration explains the keys

	Burnt            []Gap  // their rows in user_entries go
	DeleteEntriesTo  int64  // rows of user_entries that no device waits for; 0: none
	DeleteTasksTo    string // rows of plain_tasks, with this key; empty: none
	DeleteMessagesTo int64  // msg rows of user_log; 0: none
	DeleteLogTasksTo string // task rows of user_log, with this key; empty: none
}

// PlainTask is a task that a plain write saves. Keys are those of user_log.
type PlainTask struct {
	Key string
	Row *chatv1.TaskRow
}

// IDRow says where the entry with an id is.
type IDRow struct {
	ID  string
	Row *chatv1.IdRow
}

// Empty reports whether there is nothing to save.
func (w PlainWrite) Empty() bool {
	return len(w.Entries)+len(w.Links)+len(w.Tasks)+len(w.IDs)+len(w.Finished)+len(w.Confirmed)+len(w.Groups)+len(w.Burnt) == 0 &&
		w.DeleteEntriesTo == 0 && w.DeleteTasksTo == "" && w.DeleteMessagesTo == 0 && w.DeleteLogTasksTo == ""
}

// PlainRows is what the tables of plain writes have for a user. Entries are the
// newest ones in order, and all of those above EntriesFrom. All rows above
// Finished[WorkIDs] are always there: only Judge can tell which of them count.
type PlainRows struct {
	Entries     []Message
	EntriesFrom int64
	Tasks       map[string]*chatv1.TaskRow // by key, finished ones too
	Finished    map[Work]int64
	Confirmed   map[string]int64
	Groups      map[string]int64 // only with Limits.Shared
}

// LastSeq is the highest seq that was given out, or that must count as such.
func (s *State) LastSeq() int64 { return s.lastSeq }

// Settled is the seq up to which it is certain what the log has. Ticks from there
// on may still be on their way to the database. A device must not get anything
// above it: with its ack it would also confirm ticks that it never got.
func (s *State) Settled() int64 {
	if s.journal.unsure {
		return s.journal.sureTo
	}
	if s.journaled() {
		return s.journal.top
	}
	if s.open > 0 {
		return s.open - 1
	}
	return s.lastSeq
}

// KnownTo is the highest seq that a device can have when the log was just loaded:
// what an earlier master has sent is in the log.
func (s *State) KnownTo() int64 { return max(s.journal.top, s.Settled()) }

// Room is how many ticks can get a number without a batch.
func (s *State) Room() int { return int(s.LogSeq - s.lastSeq) }

// Resume goes on after the last number of an earlier state of the same owner. It
// must only be called when nobody else can have given out numbers since then.
// Otherwise all numbers up to LogSeq count as used.
func (s *State) Resume(lastSeq int64) {
	if lastSeq <= s.LogSeq {
		s.lastSeq = lastSeq
	}
}

// Confirmed returns the saved progress of the devices that are ahead of their
// row.
func (s *State) Confirmed() Acks {
	acks := Acks{}
	for text, seq := range s.confirmed {
		id, err := ParseID[DeviceID](text)
		if d := s.devices[text]; err == nil && d != nil && d.State != removed && seq > d.AckedSeq {
			acks[id] = seq
		}
	}
	return acks
}

// OnlyTicks reports whether a device that confirms everything up to seq confirms
// nothing new but ticks. They cause no other work, and the device names its
// number again when it connects. So this needs no batch of its own.
func (s *State) OnlyTicks(id DeviceID, seq int64) bool {
	d := s.devices[id.String()]
	from := d.GetAckedSeq()
	if s.journaled() {
		from = s.Cursor(id)
	}
	if d == nil || d.State == removed || seq <= from {
		return true
	}
	if from < s.tailFrom {
		return false // nobody knows without reading
	}
	first, _ := s.find(from + 1)
	for _, it := range s.tail[first:] {
		if it.entry.Seq > seq {
			break
		}
		if m := it.entry.GetMessage(); s.journaled() && it.entry.GetMissedCall() == nil && (m == nil || m.SenderId == s.owner.String()) {
			continue // it causes no tick and has no notification, like ticks
		}
		if it.entry.GetReceipts() == nil {
			return false
		}
	}
	return true
}

// AddPlain completes a state that was just loaded.
func (s *State) AddPlain(rows PlainRows, now time.Time) {
	s.finishedTo, s.confirmed = map[Work]int64{}, map[string]int64{}
	for work, seq := range rows.Finished {
		s.finishedTo[work] = seq
	}
	for device, seq := range rows.Confirmed {
		s.confirmed[device] = seq
	}
	s.markFinished()

	s.ticksDeleted, s.ticksLeft = 0, rows.EntriesFrom
	from := max(s.tailFrom, rows.EntriesFrom)
	n, _ := s.find(from + 1)
	s.dropTail(n, from)
	lowest, _ := s.lowestConfirmed(nil)
	for _, m := range rows.Entries {
		if m.Entry.Seq <= max(lowest, from) {
			s.ticksLeft = max(s.ticksLeft, m.Entry.Seq)
			continue
		}
		it := newTailItem(m.Entry, now.Add(m.TTL), time.Time{})
		it.plain = true
		s.tail = append(s.tail, it)
		s.tailBytes += it.size
	}
	slices.SortStableFunc(s.tail, func(a, b tailItem) int { return cmp.Compare(a.entry.Seq, b.entry.Seq) })
	s.limitTail()
}

// markFinished notes which tasks are finished according to the saved numbers.
func (s *State) markFinished() {
	for _, key := range s.taskKeys {
		if work, seq := workOf(s.tasks[key]), taskSeq(key); work != "" && seq > 0 && seq <= s.finishedTo[work] {
			s.finished[key] = true
		}
	}
}

// PlanPlain collects what can be saved without a condition: new ticks, finished
// tasks, and ticks that devices have confirmed. The caller has checked with Room
// that there are numbers. These are used up even if nothing is saved: a write
// that seems to have failed can still arrive. If there are ticks, ApplyPlain or
// PlainFailed must follow before the next call. Batches can be planned, saved and
// applied in between: their numbers are higher.
func (s *State) PlanPlain(ticks []*chatv1.LogEntry, acks Acks, done map[string]bool) PlainWrite {
	var w PlainWrite
	if s.Deleted {
		return w
	}
	for _, e := range ticks {
		s.lastSeq++
		w.Entries = append(w.Entries, &chatv1.LogEntry{Seq: s.lastSeq, EntryId: e.EntryId, Body: e.Body})
	}
	if len(ticks) > 0 {
		s.open = w.Entries[0].Seq
	}
	if s.limits.Split.Tasks {
		w.Finished = s.newlyFinished(done)
	}
	if s.limits.Split.Progress {
		for id, seq := range acks {
			text := id.String()
			d := s.devices[text]
			seq = min(seq, s.Settled())
			if d == nil || d.State == removed || seq <= max(d.AckedSeq, s.confirmed[text]) {
				continue
			}
			if w.Confirmed == nil {
				w.Confirmed = map[string]int64{}
			}
			w.Confirmed[text] = seq
		}
	}
	if lowest, ok := s.lowestConfirmed(w.Confirmed); ok && s.canDeleteTicks(lowest) {
		w.DeleteEntriesTo = lowest
	}
	return w
}

// newlyFinished returns, for each kind of task, the highest number up to which
// all of them are finished. One that is finished before an earlier one has to
// wait: the number would name both.
func (s *State) newlyFinished(done map[string]bool) map[Work]int64 {
	if len(done) == 0 {
		return nil
	}
	open := map[Work]int64{} // seq of the first unfinished task
	for _, key := range s.taskKeys {
		if work := workOf(s.tasks[key]); !s.finished[key] && !done[key] && open[work] == 0 {
			open[work] = taskSeq(key)
		}
	}
	var to map[Work]int64
	for _, key := range s.taskKeys {
		work, seq := workOf(s.tasks[key]), taskSeq(key)
		if work == "" || !done[key] || seq <= max(s.finishedTo[work], to[work]) || open[work] > 0 && seq >= open[work] {
			continue
		}
		if to == nil {
			to = map[Work]int64{}
		}
		to[work] = seq
	}
	return to
}

// Unsaved reports whether a plain write would save something new about the ticks
// that devices have confirmed.
func (s *State) Unsaved(acks Acks) bool {
	return s.limits.Split.Read && !s.PlanPlain(nil, acks, nil).Empty()
}

// lowestConfirmed is the seq up to which all devices have their ticks, as far as
// this is saved, or about to be saved with newer.
func (s *State) lowestConfirmed(newer map[string]int64) (lowest int64, ok bool) {
	for id, d := range s.devices {
		if d.State == removed {
			continue
		}
		if at := max(d.AckedSeq, s.confirmed[id], newer[id]); !ok || at < lowest {
			lowest, ok = at, true
		}
	}
	return lowest, ok
}

// canDeleteTicks reports whether the table can have ticks up to a seq.
func (s *State) canDeleteTicks(upTo int64) bool {
	return upTo > s.ticksDeleted && (s.ticksLeft > s.ticksDeleted ||
		slices.ContainsFunc(s.tail, func(it tailItem) bool { return it.plain && it.entry.Seq <= upTo }))
}

// ApplyPlain changes the state after a plain write was saved. now is the time of
// the write. Batches may have been applied since it was planned.
func (s *State) ApplyPlain(w PlainWrite, now time.Time) {
	if s.Deleted {
		return // the account is gone, and with it what was written
	}
	for _, e := range w.Entries {
		if e.Seq <= s.tailFrom { // so many messages came meanwhile
			s.ticksLeft = max(s.ticksLeft, e.Seq)
			continue
		}
		it := newTailItem(e, now.Add(TickTTL), now)
		it.plain = true
		at, _ := s.find(e.Seq)
		s.insertTail(at, it)
	}
	s.open = 0
	for work, seq := range w.Finished {
		s.finishedTo[work] = seq
	}
	s.markFinished()
	for device, seq := range w.Confirmed {
		s.confirmed[device] = seq
	}
	if upTo := w.DeleteEntriesTo; upTo > 0 {
		s.ticksDeleted = upTo
		s.tail = slices.DeleteFunc(s.tail, func(it tailItem) bool {
			gone := it.plain && it.entry.Seq <= upTo
			if gone {
				s.tailBytes -= it.size
			}
			return gone
		})
	}
}

// PlainFailed notes a plain write whose result is not known, or does not matter
// any more. Its ticks get new numbers when they come again. The old ones are
// deleted with the others.
func (s *State) PlainFailed(w PlainWrite) {
	if n := len(w.Entries); n > 0 {
		s.ticksLeft = max(s.ticksLeft, w.Entries[n-1].Seq)
		s.open = 0
	}
}
