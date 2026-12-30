package userlog

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

// With Split.Journal, a conditional batch saves only what a user sends, and the
// rare changes: devices, a deleted chat or account. Copies, reads, ticks and acks
// are saved by plain writes, one at a time for each user. The database does not
// refuse the plain writes of an old master, so these rules hold:
//
//   - A seq leaves this server only when its entry is settled: the write was
//     confirmed, and a look into ZooKeeper that began after that has said that this
//     server is still the master. Otherwise the seq is burnt and never used again.
//   - Every entry names the real one before it. So a later master recognises the
//     rows of burnt seqs, whenever they arrive. See Judge.
//   - A saved number, like "all ids up to here", names only what was settled before
//     the write of that number began.

const (
	maxDueRows   = 200           // id rows, and gaps, in one plain write
	groupIDs     = 50            // that the log of a group collects: they are in another partition than its messages
	idsBehind    = 100           // so far WorkIDs may stay behind; a load must read what is above it
	maxOldGaps   = 256           // deleted gaps that are remembered
	clockError   = time.Minute   // between two servers
	maxOpenBytes = 4 << 20       // copies and ticks that not all logs have yet
	completeStep = 6 * time.Hour // so much older WorkComplete may be than what is known
)

// journal is the part of a State that only Split.Journal uses.
type journal struct {
	on     bool // AddJournal was called; a slave's copy never has it
	rounds tickRounds
	top    int64 // the highest seq that is real; the next entry names it

	// unsure: see Unsure. What is above sureTo must not be used yet.
	unsure   bool
	sureTo   int64
	batchTop int64 // the highest entry that a batch has saved

	// gaps are seqs without an entry that can have rows. A gap may be deleted once
	// a real entry above it is saved: only that one tells later masters that the
	// rows do not count.
	gaps    []Gap
	oldGaps []Gap // deleted, but a page that was read earlier can still have the rows

	dueIDs []IDRow // of real entries, by seq; their rows are not saved yet
	due    map[string]*chatv1.IdRow
	since  time.Time // all ids that came later are in memory

	proven      int64 // see Prove
	messageLeft int64 // up to here user_log can have messages that tail does not have
	complete    int64 // WorkComplete, once everything up to completeSeq is confirmed
	completeSeq int64
	toldDeleted int64 // the slaves know that the messages up to here are gone

	plainTasks map[string]bool // unfinished tasks that are in plain_tasks, not in user_log
	done       []doneTask      // finished, but their rows are not deleted yet; by key
	untold     map[string]bool // finished tasks of user_log that the slaves still have
	burntTask  string          // the last key of a plain write that failed; its rows go
	open       openWork        // without the ticks of rounds

	// links are entries that a batch has saved in the log of a group. They have no
	// message: they only settle which rows below them count. Who reads the group's
	// messages reads one table, so a plain write brings them there, before or together
	// with the first message above them.
	links []*chatv1.LogEntry
}

func (s *State) journaled() bool { return s.journal.on }

// Place returns where the log has the entry with an id, once b is saved. The entry
// before it is not set if nobody knows it without reading. It is nil if there is no such
// entry.
func (s *State) Place(b *Batch, id string) *chatv1.LogPlace {
	row, _ := b.id(id)
	if row == nil {
		return nil
	}
	if e, ok := b.put[RowKey{KindMessage, SeqKey(row.Seq)}].(*chatv1.LogEntry); ok {
		return &chatv1.LogPlace{Seq: row.Seq, PrevSeq: e.PrevSeq}
	}
	if i, ok := s.find(row.Seq); ok {
		return &chatv1.LogPlace{Seq: row.Seq, PrevSeq: s.tail[i].entry.PrevSeq}
	}
	return &chatv1.LogPlace{Seq: row.Seq}
}

// NewPlain starts a change that a plain write will save. It is planned like a
// batch, with PlanAfter and PlanRead. Its entries get seqs that were set aside
// earlier: ask Fits before the write is made.
func (s *State) NewPlain(now time.Time) *Batch { return s.NewBatch(now) }

// Fits reports whether enough seqs were set aside for a change of NewPlain. If not,
// it is planned again in a batch, which also sets new ones aside.
func (b *Batch) Fits() bool { return b.lastSeq <= b.s.LogSeq }

// Unsure reports whether the next change must be a batch, right after a load. The
// newest entry was perhaps never confirmed to anybody. This master takes it as real,
// but an old one that lives on may think that its write failed, and still save
// entries that do not name it. The next load would then believe those. An entry of a
// batch, which names it, settles that. Seal adds one if there is none.
func (s *State) Unsure() bool { return s.journal.unsure }

// JournalWrite makes the next plain write: the entries and tasks of b, which can be
// nil, and everything that waits for a write: acks, ids, finished tasks, gaps,
// deletes. It uses up the seqs of b. FactsSaved or Burn must follow before the next
// call. Batches can be planned, saved and applied in between. If one has entries,
// it must have those of b too, and Burn must follow: its entries do not name them.
func (s *State) JournalWrite(b *Batch, acks Acks) PlainWrite {
	var w PlainWrite
	if s.Deleted || s.journal.unsure {
		return w
	}
	if b != nil {
		for _, r := range b.Puts {
			switch body := r.Body.(type) {
			case *chatv1.LogEntry:
				w.Entries = append(w.Entries, body)
			case *chatv1.TaskRow:
				w.Tasks = append(w.Tasks, PlainTask{Key: r.Sort, Row: body})
			}
		}
		s.lastSeq = max(s.lastSeq, b.lastSeq)
	}
	s.addFacts(&w, acks)
	w.Links = slices.Clone(s.journal.links)
	if !s.limits.Group || len(w.Entries) == 0 || len(s.journal.dueIDs) >= groupIDs || len(s.journal.gaps) > 0 {
		s.addIDs(&w, true)
	}
	if to := s.journal.proven; s.hasRows(to, true) {
		w.DeleteEntriesTo = to
	}
	if to := s.journal.proven; s.hasRows(to, false) {
		w.DeleteMessagesTo = to
	}
	w.DeleteTasksTo, w.DeleteLogTasksTo = s.doneTo(true), s.doneTo(false)
	return w
}

// FactsWrite is for an actor that stops and may not be the master any more. It has
// only what stays true whoever writes it: acks, ids and finished tasks.
func (s *State) FactsWrite(acks Acks) PlainWrite {
	var w PlainWrite
	if s.Deleted || s.journal.unsure {
		return w
	}
	s.addFacts(&w, acks)
	s.addIDs(&w, false)
	return w
}

func (w *PlainWrite) finish(work Work, upTo int64) {
	if w.Finished == nil {
		w.Finished = map[Work]int64{}
	}
	w.Finished[work] = upTo
}

// addFacts adds acks and the numbers of finished tasks and ticks.
func (s *State) addFacts(w *PlainWrite, acks Acks) {
	for id, seq := range acks {
		text := id.String()
		d := s.devices[text]
		seq = min(seq, s.journal.top) // nobody has more than that
		if d == nil || d.State == removed || seq <= s.cursor(text, d) {
			continue
		}
		if w.Confirmed == nil {
			w.Confirmed = map[string]int64{}
		}
		w.Confirmed[text] = seq
	}
	if told := s.journal.rounds.toldTo(); told > s.toldTo() {
		w.finish(WorkDelivered, told)
	}
	for work, seq := range s.doneNumbers() {
		w.finish(work, seq)
	}
	s.addComplete(w)
	s.addGroupNumbers(w)
}

// addComplete adds WorkComplete if it is true once w is saved. While a user is busy
// that happens rarely; his last write, which has no entries, always brings it.
func (s *State) addComplete(w *PlainWrite) {
	j, confirmed := &s.journal, s.deliveredTo()
	for _, seq := range w.Confirmed {
		confirmed = max(confirmed, seq)
	}
	newer := j.complete - s.completeUntil()
	if newer >= completeStep.Milliseconds() || newer > 0 && len(w.Entries)+len(w.Confirmed) == 0 {
		if j.completeSeq <= confirmed {
			w.finish(WorkComplete, j.complete)
		}
	}
}

// addIDs adds the id rows that are due and, if deletes are allowed, the gaps. The
// numbers name only what earlier writes have saved: this one can be without an answer
// and on one replica, and then a read may find its numbers, but not its rows.
func (s *State) addIDs(w *PlainWrite, deletes bool) {
	j := &s.journal
	w.IDs = slices.Clone(j.dueIDs[:min(maxDueRows, len(j.dueIDs))])
	for _, g := range j.gaps {
		if deletes && g.After < j.top && len(w.Burnt) < maxDueRows {
			w.Burnt = append(w.Burnt, g)
		}
	}
	clean, saved := s.clean(), s.finishedTo[WorkIDs]
	if len(w.IDs)+len(w.Burnt)+len(w.Finished)+len(w.Confirmed) == 0 && clean-saved <= idsBehind && s.sure() >= j.top {
		return // not worth a write
	}
	if clean > saved {
		w.finish(WorkIDs, clean)
	}
	if j.top > s.sure() {
		w.finish(WorkReal, j.top)
	}
}

// clean is the seq up to which all id rows are saved and all gaps are deleted.
func (s *State) clean() int64 {
	j := &s.journal
	to := j.top
	if len(j.dueIDs) > 0 {
		to = min(to, j.dueIDs[0].Row.Seq-1)
	}
	if len(j.gaps) > 0 {
		to = min(to, j.gaps[0].After)
	}
	if len(j.links) > 0 {
		to = min(to, j.links[0].Seq-1)
	}
	return to
}

// sure is the highest seq that every later load takes as real, whatever an old
// master still writes.
func (s *State) sure() int64 {
	return max(s.finishedTo[WorkIDs], s.finishedTo[WorkReal], s.toldTo(), s.deliveredToAny(), s.journal.batchTop)
}

// FactsSaved notes that a plain write was confirmed: its acks, ids, finished tasks,
// gaps and deletes count, whatever becomes of its entries.
func (s *State) FactsSaved(w PlainWrite) {
	if s.Deleted {
		return
	}
	j := &s.journal
	for work, seq := range w.Finished {
		s.finishedTo[work] = max(s.finishedTo[work], seq)
	}
	s.groupNumbersSaved(w.Groups)
	for _, id := range w.IDs {
		delete(j.due, id.ID)
	}
	if n := len(w.Links); n > 0 { // later ones have a higher seq
		saved := w.Links[n-1].Seq
		j.links = slices.DeleteFunc(j.links, func(e *chatv1.LogEntry) bool { return e.Seq <= saved })
	}
	if len(w.IDs) > 0 {
		j.dueIDs = slices.DeleteFunc(j.dueIDs, func(r IDRow) bool { return j.due[r.ID] == nil })
	}
	if len(w.Burnt) > 0 {
		j.gaps = slices.DeleteFunc(j.gaps, func(g Gap) bool { return slices.Contains(w.Burnt, g) })
		j.oldGaps = append(j.oldGaps, w.Burnt...)
		j.oldGaps = slices.Delete(j.oldGaps, 0, max(0, len(j.oldGaps)-maxOldGaps))
	}
	s.rowsDeleted(w)
	phoneHas := int64(0)
	for device, seq := range w.Confirmed {
		s.confirmed[device] = max(s.confirmed[device], seq)
		if isPhone(s.devices[device]) {
			phoneHas = max(phoneHas, seq)
		}
	}
	s.finishPushes(func(p *chatv1.PushTask) bool { return p.Seq > 0 && p.Seq <= phoneHas })
	if s.limits.KeepHistory { // it stays only in the tables
		if to := s.everybodyHas(); to > s.tailFrom {
			n, _ := s.find(to + 1)
			s.dropTail(n, to)
		}
	}
}

// Settle notes that the entries and tasks of a plain write count: after FactsSaved,
// a look into ZooKeeper that began after the write has said yes. b is the change
// that JournalWrite got, and at is its time.
func (s *State) Settle(b *Batch, w PlainWrite, at time.Time) {
	if s.Deleted {
		return // the account is gone, and with it what was written
	}
	j := &s.journal
	for _, e := range w.Entries {
		j.top = max(j.top, e.Seq)
		if e.Seq <= s.tailFrom {
			s.ticksLeft = max(s.ticksLeft, e.Seq)
			continue
		}
		it := newTailItem(e, at.Add(EntryTTL(e, at)), at)
		it.plain = true
		i, _ := s.find(e.Seq)
		s.insertTail(i, it)
	}
	for _, t := range w.Tasks {
		j.plainTasks[t.Key] = true
		s.putTask(t.Key, t.Row)
	}
	if b == nil {
		return
	}
	for _, r := range b.Puts {
		if row, ok := r.Body.(*chatv1.IdRow); ok {
			s.putID(r.Sort, row, at)
			s.idDue(r.Sort, row)
		}
	}
	for _, key := range b.Deletes {
		s.Finish(key.Sort)
	}
	for _, key := range b.groupDone {
		s.Finish(key)
	}
}

// Burn notes that the entries and tasks of a plain write do not count: it failed,
// nobody could say whether this server is still the master, or a batch has just
// saved them again under other seqs. Their content comes again.
func (s *State) Burn(w PlainWrite) {
	if s.Deleted {
		return
	}
	j := &s.journal
	if n := len(w.Tasks); n > 0 {
		j.burntTask = max(j.burntTask, w.Tasks[n-1].Key)
	}
	n := len(w.Entries)
	if n == 0 {
		return
	}
	g := Gap{After: w.Entries[0].Seq - 1, Before: w.Entries[n-1].Seq + 1}
	// Above the highest entry one gap is enough: there is nothing else between.
	if last := len(j.gaps) - 1; last >= 0 && g.After >= j.top && j.gaps[last].After >= j.top {
		j.gaps[last].Before = max(j.gaps[last].Before, g.Before)
		return
	}
	j.gaps = append(j.gaps, g)
	slices.SortFunc(j.gaps, func(a, b Gap) int { return cmp.Compare(a.After, b.After) })
}

// Prove is called when a look into ZooKeeper has said yes: whoever becomes the
// master later knows everything that was saved before that look began. So what all
// devices have, and whose ticks are told, can be deleted. Apply does it too.
func (s *State) Prove() { s.journal.proven = max(s.journal.proven, s.needless()) }

// WantsProof reports whether Prove would allow another delete.
func (s *State) WantsProof() bool {
	to := s.needless()
	return to > s.journal.proven && (s.hasRows(to, true) || s.hasRows(to, false))
}

// needless is the seq up to which the entries can be deleted.
func (s *State) needless() int64 {
	if s.limits.KeepHistory {
		return 0 // they expire
	}
	return s.everybodyHas()
}

// everybodyHas is the seq up to which nobody waits for the entries, as far as it is
// saved. Above clean a load needs them to tell which rows are real.
func (s *State) everybodyHas() int64 {
	lowest, ok := s.lowestConfirmed(nil)
	if !ok || s.Deleted {
		return 0 // without a device the messages wait for the next one
	}
	return min(lowest, s.toldTo(), s.clean())
}

// HasDue reports whether a plain write without entries would save anything.
func (s *State) HasDue(acks Acks) bool { return !s.JournalWrite(nil, acks).Empty() }

// AtRest reports whether nothing is left to do: no task, no tick, and nothing that
// waits for a write. Then the hint can go.
func (s *State) AtRest(acks Acks) bool {
	return s.TaskCount() == 0 && !s.journal.unsure && s.journal.rounds.toldTo() >= s.deliveredTo() && !s.WantsProof() && !s.HasDue(acks) && s.groupsAtRest()
}

// Cursor is the seq up to which a device has everything, as far as it is saved.
func (s *State) Cursor(id DeviceID) int64 { return s.cursor(id.String(), s.devices[id.String()]) }

func (s *State) cursor(id string, d *chatv1.DeviceRow) int64 {
	return max(d.GetAckedSeq(), s.confirmed[id])
}

// deliveredTo is the highest seq that any device has confirmed, also a removed one,
// as far as it is saved.
func (s *State) deliveredTo() int64 {
	to := s.toldTo()
	for _, d := range s.devices {
		to = max(to, d.AckedSeq)
	}
	for _, seq := range s.confirmed {
		to = max(to, seq)
	}
	return min(to, s.journal.top)
}

// toldTo is the seq up to which all double ticks are told, as far as it is saved.
func (s *State) toldTo() int64 { return max(s.finishedTo[WorkDelivered], s.DeliveredSeq) }

// id returns the record of a message id. known: it is certain that there is one, or
// that there is none.
func (s *State) id(id string) (row *chatv1.IdRow, known bool) {
	if row = s.journal.due[id]; row != nil {
		return row, true
	}
	body, known := s.ids.get(id)
	row, _ = body.(*chatv1.IdRow)
	return row, known
}

// putID notes the record of an id, or with nil that there is none. at is when it came,
// or zero if it was read. If another id is forgotten for it, that counts for isNew.
func (s *State) putID(id string, row *chatv1.IdRow, at time.Time) {
	var body proto.Message
	if row != nil {
		body = row
	}
	if dropped, ok := s.ids.putAt(id, body, at); ok && dropped.After(s.journal.since) {
		s.journal.since = dropped
	}
}

func (s *State) idDue(id string, row *chatv1.IdRow) {
	s.journal.due[id] = row
	s.journal.dueIDs = append(s.journal.dueIDs, IDRow{ID: id, Row: row})
}

// isNew reports whether a message can not be in the log yet, although its id is not
// in memory: it was saved after this actor began to keep all ids.
func (s *State) isNew(e *chatv1.LogEntry) bool {
	at := e.GetMessage().GetSavedAtMs()
	return at > s.journal.since.Add(clockError).UnixMilli()
}

// UnknownIDs returns the ids that the plan of an entry needs, if they are neither
// in memory nor sure to be new: a message that was saved after this actor began to
// remember ids cannot have come before. after is as in CheckOrder. An id of an
// earlier entry of the same change does not have to be read.
func (s *State) UnknownIDs(entry *chatv1.LogEntry, after string) []string {
	if s.Deleted || entry.GetReceipts() != nil || s.ownForNobody(s.devices, entry) {
		return nil
	}
	var ids []string
	switch row, known := s.id(entry.EntryId); {
	case row != nil:
		return nil // a repeat
	case !known && !s.isNew(entry):
		ids = append(ids, entry.EntryId)
	}
	for _, id := range []string{after, entry.GetMessage().GetPrevId()} {
		if _, known := s.id(id); id != "" && !known && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return ids
}

// RememberIDs notes what was read for these ids. One that is not in found does not
// exist. After it, the plan of the entry asks for no id.
func (s *State) RememberIDs(ids []string, found map[string]*chatv1.IdRow) {
	for _, id := range ids {
		if row, _ := s.id(id); row != nil {
			continue // it came while they were read
		}
		s.putID(id, found[id], time.Time{})
	}
}

// ownForNobody reports whether an entry is the owner's own message, and he has no
// device but the one that sent it.
func (s *State) ownForNobody(devices map[string]*chatv1.DeviceRow, entry *chatv1.LogEntry) bool {
	m := entry.GetMessage()
	if m == nil || m.SenderId != s.owner.String() || s.limits.KeepHistory {
		return false // or it is kept for a phone that he gets later
	}
	for id, d := range devices {
		if id != m.SenderDeviceId && d.State != removed {
			return false
		}
	}
	return true
}

// PlanAfter is CheckOrder and PlanAppend for the journal, in the right order: what
// this log does not need has no order. Its errors are those of both.
func (s *State) PlanAfter(b *Batch, entry *chatv1.LogEntry, after string, trace map[string]string) error {
	if after == "" || b.gone() || s.ownForNobody(b.devices(), entry) || EntryTTL(entry, b.At) <= 0 {
		return s.PlanAppend(b, entry, trace)
	}
	if known, err := b.id(entry.EntryId); err != nil && !s.isNew(entry) {
		return err
	} else if known == nil {
		if err := s.CheckOrder(b, entry, after); err != nil {
			return err
		}
	}
	return s.PlanAppend(b, entry, trace)
}

// MissingRows returns the range (after, upTo] of user_log that AddJournal needs but
// that is not in memory: Judge must see all rows above the saved number of ids. A row
// of a failed write can be on one replica only, so that this load does not find it, but
// a later one does. Only the entries above it show that its seq is in a gap. Nothing is
// missing if after >= upTo.
func (s *State) MissingRows(rows PlainRows) (after, upTo int64) {
	after = rows.Finished[WorkIDs]
	return after, max(after, s.tailFrom)
}

// AddJournal completes a state that was just loaded. All seqs up to lastSeq may
// have been used. missing are the rows of MissingRows. Since the time since, no
// entry can have come that this actor does not see.
func (s *State) AddJournal(rows PlainRows, lastSeq int64, missing []*chatv1.LogEntry, since, now time.Time) {
	s.startJournal(since)
	j := &s.journal
	s.lastSeq = lastSeq
	if s.Deleted {
		j.top = lastSeq
		return
	}
	s.finishedTo, s.confirmed = map[Work]int64{}, map[string]int64{}
	maps.Copy(s.finishedTo, rows.Finished)
	maps.Copy(s.confirmed, rows.Confirmed)
	s.loadGroups(rows.Groups)

	idsTo := s.finishedTo[WorkIDs]
	stray := s.judge(rows.Entries, missing, idsTo)
	for _, it := range s.tail { // these are from user_log
		j.batchTop = max(j.batchTop, it.entry.Seq)
		if s.limits.Group && it.entry.Seq > idsTo {
			j.links = append(j.links, it.entry)
		}
	}
	for _, e := range missing {
		j.batchTop = max(j.batchTop, e.Seq)
	}
	j.sureTo = s.sure()
	j.unsure = j.top > j.sureTo
	j.top = max(j.top, j.sureTo)
	if lastSeq > j.top { // an old master can still write there
		j.gaps = append(j.gaps, Gap{After: j.top, Before: lastSeq + 1})
		if s.limits.Shared {
			// Its tasks go with its entries. Without copies there may be no later task whose
			// row takes them along.
			j.burntTask = SeqKey(lastSeq + 1)
		}
	}
	s.lastSeq = max(lastSeq, j.top)

	s.addRows(rows, stray, idsTo, now)
	for _, t := range s.tasks {
		j.open.add(t, 1)
	}
	for key, t := range rows.Tasks {
		j.plainTasks[key] = true
		s.putTask(key, t)
	}
	for _, key := range slices.Clone(s.taskKeys) {
		// Snapshot says with an empty row that a task was finished.
		work, seq := workOf(s.tasks[key]), taskSeq(key)
		if work != "" && seq > 0 && seq <= s.finishedTo[work] || proto.Size(s.tasks[key]) == 0 {
			s.Finish(key)
		}
	}
	s.finishOldPushes()
	j.rounds = newTickRounds(s.toldTo())
}

func (s *State) startJournal(since time.Time) {
	s.journal = journal{on: true, since: since, due: map[string]*chatv1.IdRow{}, plainTasks: map[string]bool{}, untold: map[string]bool{}}
}

// deliveredToAny is deliveredTo without the limit.
func (s *State) deliveredToAny() (to int64) {
	for _, d := range s.devices {
		to = max(to, d.AckedSeq)
	}
	for _, seq := range s.confirmed {
		to = max(to, seq)
	}
	return to
}

// judge finds the gaps, and the highest real entry. It returns the rows that do not
// count.
func (s *State) judge(plain []Message, missing []*chatv1.LogEntry, idsTo int64) (stray map[int64]bool) {
	all := slices.Clone(missing)
	for _, it := range s.tail {
		all = append(all, it.entry)
	}
	for _, m := range plain {
		all = append(all, m.Entry)
	}
	all = slices.DeleteFunc(all, func(e *chatv1.LogEntry) bool { return e.Seq <= idsTo }) // these are all real
	slices.SortFunc(all, func(a, b *chatv1.LogEntry) int { return cmp.Compare(a.Seq, b.Seq) })
	real, gaps := Judge(all)
	stray = map[int64]bool{}
	for _, e := range all {
		stray[e.Seq] = true
	}
	for _, e := range real {
		delete(stray, e.Seq)
		s.journal.top = max(s.journal.top, e.Seq)
	}
	for _, g := range gaps {
		if g.After = max(g.After, idsTo); g.After+1 < g.Before {
			s.journal.gaps = append(s.journal.gaps, g)
		}
	}
	return stray
}

// addRows puts the real rows of user_entries beside the messages.
func (s *State) addRows(rows PlainRows, stray map[int64]bool, idsTo int64, now time.Time) {
	from := max(s.tailFrom, rows.EntriesFrom)
	s.deletedTo, s.ticksDeleted, s.ticksLeft, s.open = 0, 0, rows.EntriesFrom, 0
	s.journal.messageLeft = s.tailFrom
	n, _ := s.find(from + 1)
	s.dropTail(n, from)
	for _, it := range s.tail {
		if id := idRow(it.entry, now); id != nil {
			s.putID(it.entry.EntryId, id, s.journal.since)
		}
	}
	for _, m := range rows.Entries {
		e := m.Entry
		if stray[e.Seq] {
			continue
		}
		if id := idRow(e, now); id != nil {
			s.putID(e.EntryId, id, s.journal.since)
			if e.Seq > idsTo {
				s.idDue(e.EntryId, id)
			}
		}
		if e.Seq <= from {
			s.ticksLeft = max(s.ticksLeft, e.Seq)
			continue
		}
		it := newTailItem(e, now.Add(m.TTL), time.Time{})
		it.plain = true
		s.tail = append(s.tail, it)
		s.tailBytes += it.size
	}
	slices.SortStableFunc(s.tail, func(a, b tailItem) int { return cmp.Compare(a.entry.Seq, b.entry.Seq) })
	s.limitTail()
}

// idRow makes the record of an entry's id, or nil if a repeat of it is harmless.
func idRow(e *chatv1.LogEntry, now time.Time) *chatv1.IdRow {
	if m := e.GetMessage(); m != nil {
		return &chatv1.IdRow{SenderId: m.SenderId, SenderDeviceId: m.SenderDeviceId, Chat: m.Chat, SavedAtMs: m.SavedAtMs, Seq: e.Seq}
	}
	if e.GetReceipts() != nil || e.GetReadSync() != nil {
		return nil
	}
	return &chatv1.IdRow{SavedAtMs: now.UnixMilli(), Seq: e.Seq}
}

// InGap reports whether a row that was read is the rest of a failed write. Pages
// from the database must leave such rows out.
func (s *State) InGap(seq int64) bool {
	in := func(g Gap) bool { return g.After < seq && seq < g.Before }
	return slices.ContainsFunc(s.journal.gaps, in) || slices.ContainsFunc(s.journal.oldGaps, in)
}

// GapsIn returns the gaps in the range (after, upTo], for a page that is read beside
// the actor. Ask before the read begins: afterwards a gap can be gone, and the page
// can still have what was in it.
func (s *State) GapsIn(after, upTo int64) []Gap {
	apart := func(g Gap) bool { return g.Before <= after+1 || g.After >= upTo }
	return slices.DeleteFunc(slices.Concat(s.journal.gaps, s.journal.oldGaps), apart)
}

// WithoutPrev returns an entry as devices get it: which one came before it is only
// for servers.
func WithoutPrev(e *chatv1.LogEntry) *chatv1.LogEntry {
	if e.PrevSeq == nil && e.GroupVersion == 0 {
		return e
	}
	return &chatv1.LogEntry{Seq: e.Seq, EntryId: e.EntryId, Own: e.Own, Body: e.Body}
}
