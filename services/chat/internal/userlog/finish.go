package userlog

import (
	"cmp"
	"slices"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

// The end of tasks and entries with the journal. A task that is done leaves the
// memory at once. A plain write then saves up to which number all of its kind are
// finished, and deletes the rows before the first unfinished one.

// doneTask is a finished task whose row still exists.
type doneTask struct {
	key   string
	work  Work
	plain bool // the row is in plain_tasks
}

// openWork counts unfinished tasks for the limits.
type openWork struct {
	forKafka int // notifications and media links
	forLogs  int // copies and ticks
	logBytes int // of these
}

// add counts n tasks like t.
func (o *openWork) add(t *chatv1.TaskRow, n int) {
	switch workOf(t) {
	case WorkPush, WorkMediaLink:
		o.forKafka += n
	default:
		o.forLogs += n
		o.logBytes += n * (proto.Size(t) + rowOverhead)
	}
}

// Finish notes that a task is done, a saved one or a tick in memory. It is saved
// with the next plain write.
func (s *State) Finish(key string) {
	j := &s.journal
	t := s.tasks[key]
	if t == nil {
		if !s.finishGroupTask(key) {
			j.rounds.finish(key)
		}
		return
	}
	d := doneTask{key: key, work: workOf(t), plain: j.plainTasks[key]}
	s.deleteTask(key)
	delete(j.plainTasks, key)
	i, _ := slices.BinarySearchFunc(j.done, key, func(d doneTask, key string) int { return cmp.Compare(d.key, key) })
	j.done = slices.Insert(j.done, i, d)
	if !d.plain {
		j.untold[key] = true
	}
}

// taskDeleted notes that a batch has deleted a task. It deletes rows of user_log.
func (s *State) taskDeleted(key string) {
	if s.tasks[key] != nil {
		s.Finish(key)
	}
	s.journal.done = slices.DeleteFunc(s.journal.done, func(d doneTask) bool { return d.key == key && !d.plain })
	delete(s.journal.untold, key)
}

// doneNumbers returns, for each kind of work, the highest new number up to which
// all tasks are finished. One that is done before an earlier one has to wait: the
// number would name both.
func (s *State) doneNumbers() map[Work]int64 {
	if len(s.journal.done) == 0 {
		return nil
	}
	open := map[Work]int64{} // the first unfinished one
	for _, key := range s.taskKeys {
		if work := workOf(s.tasks[key]); open[work] == 0 {
			open[work] = taskSeq(key)
		}
	}
	to := map[Work]int64{}
	for _, d := range s.journal.done {
		seq, first := taskSeq(d.key), open[d.work]
		if d.work != "" && seq > max(s.finishedTo[d.work], to[d.work]) && (first == 0 || seq < first) {
			to[d.work] = seq
		}
	}
	return to
}

// doneTo returns the last key of plain_tasks, or of user_log, before which no task
// is unfinished, if there are rows to delete.
func (s *State) doneTo(plain bool) (last string) {
	j := &s.journal
	for _, d := range slices.Backward(j.done) {
		if d.plain == plain {
			last = d.key
			break
		}
	}
	if plain {
		last = max(last, j.burntTask)
	}
	if last == "" {
		return ""
	}
	first := "~" // after all keys
	if n := len(j.gaps); plain && n > 0 && j.gaps[n-1].After >= j.top {
		// A later master can still take an entry of this gap as real, with its task.
		first = SeqKey(j.gaps[n-1].After + 1)
	}
	for _, key := range s.taskKeys {
		if j.plainTasks[key] == plain {
			first = min(first, key)
			break
		}
	}
	if last < first {
		return last
	}
	last = ""
	for _, d := range j.done {
		if d.plain == plain && d.key < first {
			last = d.key
		}
	}
	return last
}

// hasRows reports whether user_entries, or the messages of user_log, can have
// something up to a seq.
func (s *State) hasRows(to int64, plain bool) bool {
	deleted, left := s.deletedTo, s.journal.messageLeft
	if plain {
		deleted, left = s.ticksDeleted, s.ticksLeft
	}
	if to <= deleted {
		return false
	}
	if left > deleted {
		return true
	}
	for _, it := range s.tail {
		if it.entry.Seq > to {
			break
		}
		if it.plain == plain {
			return true
		}
	}
	return false
}

// rowsDeleted forgets what a plain write has deleted.
func (s *State) rowsDeleted(w PlainWrite) {
	j := &s.journal
	if w.DeleteTasksTo != "" || w.DeleteLogTasksTo != "" {
		j.done = slices.DeleteFunc(j.done, func(d doneTask) bool {
			return d.plain && d.key <= w.DeleteTasksTo || !d.plain && d.key <= w.DeleteLogTasksTo
		})
		if j.burntTask <= w.DeleteTasksTo {
			j.burntTask = ""
		}
	}
	if to := w.DeleteEntriesTo; to > 0 {
		s.ticksDeleted = max(s.ticksDeleted, to)
		s.dropRows(to, true)
	}
	if to := w.DeleteMessagesTo; to > 0 {
		s.deletedTo = max(s.deletedTo, to)
		s.dropRows(to, false)
	}
}

// dropRows forgets the entries of one table up to a seq, which are deleted.
func (s *State) dropRows(to int64, plain bool) {
	s.tail = slices.DeleteFunc(s.tail, func(it tailItem) bool {
		gone := it.plain == plain && it.entry.Seq <= to
		if gone {
			s.tailBytes -= it.size
		}
		return gone
	})
}

// sealJournal adds the deletes that are due. The slaves learn them only from
// batches, so also those that a plain write has made already.
func (b *Batch) sealJournal() {
	if b.s.journal.unsure && !slices.ContainsFunc(b.Puts, func(r Row) bool { return r.Kind == KindMessage }) {
		b.putEntry(&chatv1.LogEntry{EntryId: b.s.newID(b), Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{}}})
	}
	if b.Empty() {
		return
	}
	j := &b.s.journal
	keys := sortedKeys(j.untold)
	for _, key := range keys[:min(maxDueRows, len(keys))] {
		b.Deletes = append(b.Deletes, RowKey{KindTask, key})
	}
	if to := j.proven; b.s.hasRows(to, false) || to > j.toldDeleted && b.s.deletedTo > j.toldDeleted {
		b.DeleteMessagesUpTo = to
	}
}

// finishPushes ends the notifications for which gone is true.
func (s *State) finishPushes(gone func(*chatv1.PushTask) bool) {
	if s.journal.open.forKafka == 0 {
		return
	}
	for _, key := range slices.Clone(s.taskKeys) {
		if push := s.tasks[key].GetPush(); push != nil && gone(push) {
			s.Finish(key)
		}
	}
}

// finishOldPushes ends, after a load, the notifications that are not needed any
// more: a phone has the entry, the message was read or deleted later, or the entry
// is gone, or the rest of a failed write.
func (s *State) finishOldPushes() {
	if s.journal.open.forKafka == 0 {
		return
	}
	phoneHas := int64(0)
	for id, d := range s.devices {
		if d.State != removed && isPhone(d) {
			phoneHas = max(phoneHas, s.cursor(id, d))
		}
	}
	s.finishPushes(func(p *chatv1.PushTask) bool {
		if p.Seq == 0 {
			return false
		}
		_, exists := s.find(p.Seq)
		return p.Seq <= phoneHas || p.Seq > s.tailFrom && !exists || s.InGap(p.Seq)
	})
	for _, it := range s.tail {
		deleted, read := it.entry.GetMessage().GetContent().GetDelete().GetTargetId(), it.entry.GetReadSync()
		if deleted == "" && read == nil {
			continue
		}
		s.finishPushes(func(p *chatv1.PushTask) bool {
			m := p.GetCommand().GetMessage()
			if m == nil || p.Seq >= it.entry.Seq {
				return false
			}
			if deleted != "" {
				return m.MessageId == deleted
			}
			row, _ := s.id(m.MessageId)
			return wasRead(m, row, read.Chat, read.Read)
		})
	}
}

// busyWith reports whether so much work waits that a request must come again.
// Copies and ticks that wait for the logs of others refuse only what makes new
// ones: if two users refused each other's copies, neither would ever get done.
func (b *Batch) busyWith(newWork bool) bool {
	open, limit := b.s.journal.open, b.s.limits.MaxTasks
	return open.forKafka+b.opened.forKafka >= limit ||
		newWork && (open.forLogs+b.opened.forLogs >= 10*limit || open.logBytes+b.opened.logBytes >= maxOpenBytes)
}
