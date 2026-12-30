package actor

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	journalQueue = 256         // jobs of one user that can wait for a plain write
	roundEntries = 100         // of one plain write
	roundBytes   = 256 << 10   //
	reserveSeqs  = 1000        // that a claim sets aside
	fewSeqs      = 100         // not worth keeping for the next actor
	confirmLimit = time.Second // a slow ZooKeeper must not hold up a user for longer
	restDelay    = 30 * time.Second
	maxHurried   = 4 // two do: the first saves what is finished, the second deletes it
)

// journal is what an actor needs for the plain writes of Split.Journal. There is
// one at a time (Actor.saving). Copies, ticks and reads wait in the queue for it,
// and acks and finished tasks go along. What only a conditional batch can save is
// planned in attempt, as without the journal.
type journal struct {
	queue []*job // in the order in which they came
	round []*job // taken from the queue; a helper looks for the ids that they name

	// restAt is when things that can wait, like finished tasks and deletes, get a
	// write of their own, if no other one has taken them along.
	restAt time.Time
	proved bool // ZooKeeper was asked for them already
	// hurried counts the writes that did not wait for restAt, because other users need
	// the memory of this one.
	hurried int

	ticking   bool // a helper reads old entries for double ticks
	ticksAt   time.Time
	ticksWait time.Duration
}

// enqueue takes the jobs that a plain write can save, and returns the others.
func (a *Actor) enqueue(jobs []*job) (others []*job) {
	for _, j := range jobs {
		switch j.op.(type) {
		case Append, AppendToGroup, MarkRead, Offer:
			if len(a.journal.queue) >= journalQueue {
				a.journal.queue = a.stillWanted(a.journal.queue)
			}
			if len(a.journal.queue)+a.groups.held >= journalQueue {
				j.answer(nil, ErrBusy)
				continue
			}
			a.journal.queue = append(a.journal.queue, j)
		default:
			others = append(others, j)
		}
	}
	return others
}

// failQueue answers the jobs that wait, because nothing can be done for them now.
func (a *Actor) failQueue() {
	a.failAll(a.journal.queue, ErrUnavailable)
	a.journal.queue = nil
}

// takeRound takes the jobs of the next plain write from the queue.
func (a *Actor) takeRound() []*job {
	queue := a.stillWanted(a.journal.queue)
	n, entries, bytes := 0, 0, 0
	for ; n < len(queue); n++ {
		entries++
		bytes += queue[n].op.size()
		if read, ok := queue[n].op.(MarkRead); ok {
			entries += len(read.UpTo) // one task for each sender
		}
		if n > 0 && (entries > roundEntries || bytes > roundBytes) {
			break
		}
	}
	a.journal.queue = queue[n:]
	return queue[:n:n]
}

// plainWake is when the journal has to act without being asked.
func (a *Actor) plainWake() time.Time {
	var next time.Time
	if a.saving == nil && a.journal.round == nil {
		next = earliest(a.markAt, a.journal.restAt)
	}
	if !a.journal.ticking {
		next = earliest(next, a.journal.ticksAt)
	}
	return next
}

func isDue(at, now time.Time) bool { return !at.IsZero() && !now.Before(at) }

// advance makes the next plain write, if none is on its way and something waits for
// one. The state can be gone afterwards.
func (a *Actor) advance(now time.Time) {
	for a.state != nil && a.saving == nil && a.journal.round == nil {
		taken := a.takeRound()
		round := a.openLines(taken)
		if len(round) == 0 && len(taken) > 0 {
			continue
		}
		if len(round) == 0 && !isDue(a.markAt, now) && !isDue(a.journal.restAt, now) {
			return
		}
		var ids []string
		for _, j := range round {
			switch o := j.op.(type) {
			case Append:
				ids = append(ids, a.state.UnknownIDs(o.Entry, o.After)...)
			case AppendToGroup:
				ids = append(ids, a.state.UnknownIDs(o.Entry, o.After)...)
			}
		}
		if len(ids) == 0 {
			a.writeRound(round)
			continue
		}
		slices.Sort(ids)
		a.journal.round = round
		a.lookUpIDs(slices.Compact(ids))
	}
}

// restLater plans a write for what no other one has taken along. It is called after
// everything else, because each step can leave something.
func (a *Actor) restLater(now time.Time) {
	if a.saving == nil && a.markAt.IsZero() && a.journal.restAt.IsZero() && (a.state.HasDue(a.acks) || a.state.WantsProof()) {
		a.journal.restAt = now.Add(restDelay)
	}
}

// hurry saves at once what could wait, before a quiet actor leaves to make room. Left
// for later, it would keep the hint: the sweep loads the user again, and if others need
// the memory all the time, he never stays for long enough. It reports false if there is
// nothing like that, if tasks are open anyway, or if writes fail.
func (a *Actor) hurry() bool {
	j := &a.journal
	if !a.split().Journal || a.state == nil || a.state.TaskCount() > 0 || a.atRest() || a.markRetry > 0 || j.hurried >= maxHurried {
		return false
	}
	j.hurried++
	j.restAt = time.Now()
	return true
}

// hurriedAll reports whether an actor that hurried can leave now.
func (a *Actor) hurriedAll() bool { return a.journal.hurried > 0 && a.quiet() && !a.hurry() }

// lookUpIDs reads all ids that the round needs at once, and then writes the round.
func (a *Actor) lookUpIDs(ids []string) {
	state := a.state
	a.help(func(ctx context.Context) func() {
		ctx, cancel := context.WithTimeout(ctx, helperLimit)
		defer cancel()
		found, err := a.registry.deps.Plain.IDs(ctx, a.user, ids)
		return func() {
			round := a.journal.round
			a.journal.round = nil
			switch {
			case err != nil:
				a.failAll(round, ErrUnavailable)
				a.log.Warn("cannot look for ids", "ids", len(ids), "err", err)
			case a.state != state: // it was loaded again, or will be
				a.journal.queue = append(round, a.journal.queue...)
			default:
				a.state.RememberIDs(ids, found)
				a.writeRound(round)
			}
		}
	})
}

// writeRound plans the jobs and starts the plain write. Everything that is due goes
// along, and what is not due as well, if there is a write.
func (a *Actor) writeRound(round []*job) {
	now := time.Now()
	soon, rest := isDue(a.markAt, now), isDue(a.journal.restAt, now)
	switch epoch, ok := a.registry.term.Current(); {
	case !ok:
		a.failAll(round, ErrUnavailable)
		if soon || rest {
			a.journal.restAt = time.Time{}
			a.markLater()
		}
		return
	case epoch != a.epoch: // perhaps the user belongs to another shard now
		a.journal.queue = append(round, a.journal.queue...)
		a.forget()
		a.flushAt = now
		return
	}
	if len(a.acks) > 0 && a.state.ExpiredUnseen(now) {
		a.save([]*job{{op: noteExpired{}}}, false, false)
		if a.state != nil && a.state.ExpiredUnseen(time.Now()) { // it was not saved
			a.failAll(round, ErrUnavailable)
			a.journal.restAt = time.Time{}
			a.markLater()
			return
		}
		a.journal.queue = append(round, a.journal.queue...)
		return
	}

	b := a.state.NewPlain(now)
	s := &plainSave{state: a.state, at: now, result: make(chan error, 1)}
	for _, j := range round {
		answer, err := a.plan(context.WithoutCancel(a.ctx), j.op, b)
		switch {
		case errors.Is(err, errRead):
			j.answer(nil, ErrUnavailable)
		case err != nil: // nothing was planned for it
			j.answer(nil, err)
		default:
			s.jobs, s.answers = append(s.jobs, j), append(s.answers, reply{answer: answer})
		}
	}
	if group := a.registry.config.Limits.Group; group && (!b.Fits() || a.state.Unsure()) {
		a.save([]*job{{op: reserve{}}}, false, false)
		if a.state == nil || a.state.Unsure() { // it was not saved
			a.failAll(s.jobs, ErrUnavailable)
			return
		}
		a.journal.queue = append(s.jobs, a.journal.queue...)
		return
	} else if !b.Fits() || a.state.Unsure() {
		a.saveRound(s.jobs) // in a batch, which also sets new seqs aside
		return
	}
	// Nothing new was saved for some of them because something is not there.
	s.asks = b.Skips() > 0
	switch {
	case !b.Empty() || soon || a.state.GroupStartsDue() || rest && (a.journal.proved || !a.state.WantsProof()):
		a.state.NoteAcks(a.acks, now)
		s.batch, s.write = b, a.state.JournalWrite(b, a.acks)
		a.ticket.Begin()
		s.asks = s.asks || s.opens()
		a.markAt, a.journal.restAt, a.journal.proved = time.Time{}, time.Time{}, false
	case rest: // ask first, so that the write can also delete
		s.asks = true
	}
	a.ticket.Hold() // unless the write has the acks
	a.saving = s
	if s.write.Empty() && !s.asks {
		a.plainSaved(nil)
		return
	}
	// Whoever takes over must look at this user if this server stops with open work.
	hint := a.hintEpoch != a.epoch && (len(s.write.Tasks)+len(s.write.Confirmed)+len(s.write.Groups) > 0 || hasOffers(s.jobs))
	a.hinted = a.hinted || hint
	if hint {
		s.hints = a.epoch
	}
	epoch, w, asks, ctx := a.epoch, s.write, s.asks, context.WithoutCancel(a.ctx)
	a.helpers.Go(func() { s.result <- a.writeJournal(ctx, epoch, w, hint, asks) })
}

// saveRound saves the jobs of a round in a batch. Offers are never in one: they wait for
// the next plain write.
func (a *Actor) saveRound(jobs []*job) {
	var offers, others []*job
	for _, j := range jobs {
		if _, ok := j.op.(Offer); ok {
			offers = append(offers, j)
		} else {
			others = append(others, j)
		}
	}
	if len(offers) == 0 {
		a.save(others, false, false)
		return
	}
	if len(others) == 0 {
		others = []*job{{op: reserve{}}}
	}
	a.save(others, false, false)
	if a.state == nil || a.state.Unsure() { // it was not saved
		a.failAll(offers, ErrUnavailable)
		return
	}
	a.journal.queue = append(offers, a.journal.queue...)
}

func hasOffers(jobs []*job) bool {
	return slices.ContainsFunc(jobs, func(j *job) bool { _, ok := j.op.(Offer); return ok })
}

// writeJournal saves w and then asks ZooKeeper, if asks is set. If its error is not
// one of confirm, w may not be saved. It runs in a helper.
func (a *Actor) writeJournal(ctx context.Context, epoch int64, w userlog.PlainWrite, hint, asks bool) error {
	deps := a.registry.deps
	if hint {
		if err := deps.Hints.PutHint(ctx, a.user, epoch); err != nil {
			return err
		}
	}
	results := deps.Metrics.PlainWrites
	if !w.Empty() {
		if err := deps.Plain.WritePlain(ctx, a.user, w); err != nil {
			results.WithLabelValues("unknown").Inc()
			return err
		}
	}
	if asks {
		if err := a.confirm(ctx, epoch); err != nil {
			results.WithLabelValues("not_confirmed").Inc()
			return err
		}
	}
	if !w.Empty() {
		results.WithLabelValues("saved").Inc()
	}
	return nil
}

// errLeftOut means that a plain write was saved, but that its entries may not count.
var errLeftOut = errors.New("a batch without an answer may have skipped it")

// journalSaved handles the result of a plain write of the journal. If the state was
// thrown away in the meantime, the next load reads what was saved.
func (a *Actor) journalSaved(s *plainSave, err error) {
	a.acksWritten(s.write, s.at, err)
	if err == nil && a.state != s.state && s.opens() {
		// The batch has these jobs too, but it can have refused some of them, and its
		// entries do not name those of this write. If the callers come again, their ids
		// show what was saved.
		err = errLeftOut
	}
	if err == nil && s.hints != 0 && s.hints == a.epoch {
		a.hintEpoch = a.epoch
	}
	replaced, unsure := errors.Is(err, errReplaced), errors.Is(err, errNotConfirmed)
	switch {
	case a.state != s.state || a.state.Deleted:
	case replaced:
		a.doubt()
	default:
		if err == nil || unsure {
			a.factsSaved(s.write)
		}
		switch {
		case err != nil:
			a.state.Burn(s.write)
			a.journal.restAt = time.Time{}
			a.markLater()
		case s.batch != nil:
			a.state.Settle(s.batch, s.write, s.at)
		}
		if err == nil && s.asks {
			a.state.Prove()
			a.journal.proved = s.batch == nil
		}
		a.measure()
	}
	if err == nil {
		a.finish(s.jobs, s.answers)
		return
	}
	a.failAll(s.jobs, ErrUnavailable)
	a.log.Warn("a plain write was not saved", "requests", len(s.jobs), "err", err)
}

// factsSaved is called after a plain write whose numbers count.
func (a *Actor) factsSaved(w userlog.PlainWrite) {
	a.markRetry = 0
	if len(w.Tasks)+len(w.Confirmed)+len(w.Groups) > 0 {
		a.hintEpoch = a.epoch
	}
	a.state.FactsSaved(w)
	maps.DeleteFunc(a.acks, func(id userlog.DeviceID, seq int64) bool { return seq <= a.state.Cursor(id) })
}

// opens reports whether the write has something that no device and no worker may
// know before it is settled.
func (s *plainSave) opens() bool { return len(s.write.Entries)+len(s.write.Tasks) > 0 }

// takeAlong plans the jobs of the plain write that is on its way again, in b. So the
// batch does not wait for it, and its entries never skip any that count later.
func (a *Actor) takeAlong(ctx context.Context, b *userlog.Batch) ([]reply, error) {
	if a.saving == nil || !a.saving.opens() {
		return nil, nil
	}
	answers := make([]reply, len(a.saving.jobs))
	for i, j := range a.saving.jobs {
		answer, err := a.plan(ctx, j.op, b)
		if errors.Is(err, errRead) {
			return nil, err
		}
		answers[i] = reply{answer, err}
	}
	return answers, nil
}

// tookAlong is called when that batch was saved. Of the plain write, only the
// numbers count now.
func (a *Actor) tookAlong(answers []reply) {
	s := a.saving
	if s == nil || !s.opens() {
		return
	}
	a.state.Burn(s.write)
	jobs := s.jobs
	s.batch, s.jobs, s.answers, s.write.Entries, s.write.Tasks = nil, nil, nil, nil, nil
	for i, j := range jobs {
		if _, ok := j.op.(Offer); ok { // the batch says nothing about their hint
			s.jobs, s.answers = append(s.jobs, j), append(s.answers, answers[i])
		} else {
			a.finish([]*job{j}, answers[i:i+1])
		}
	}
}

// errOvertaken means that there are entries above all seqs that this master has set
// aside: a newer one has claimed the user between the claim and the load.
var errOvertaken = errors.New("another master has written to the log")

// addJournal completes a state that was just loaded. since is a moment before the
// claim.
func (a *Actor) addJournal(ctx context.Context, rows userlog.PlainRows, lastSeq int64, since time.Time) error {
	var missing []*chatv1.LogEntry
	after, upTo := a.state.MissingRows(rows)
	for after < upTo {
		page, err := a.registry.deps.Log.Messages(ctx, a.user, after, upTo, readPage)
		if err != nil {
			return err
		}
		for _, e := range page {
			missing = append(missing, &chatv1.LogEntry{Seq: e.Seq, PrevSeq: e.PrevSeq})
			after = e.Seq
		}
		if len(page) < readPage {
			break
		}
	}
	a.state.AddJournal(rows, lastSeq, missing, since, time.Now())
	if a.state.Room() < 0 {
		return errOvertaken
	}
	return nil
}

// keepsSeqs reports whether the actor before this one, of the same master, has told
// how far it gave out seqs. Then the claim need not set new ones aside.
func (a *Actor) keepsSeqs(epoch int64) bool {
	return a.numbers.last > 0 && a.numbers.epoch == epoch
}

// startTicks makes the double ticks for what devices have newly confirmed. Entries
// that are not in memory are read first. It reports whether there are new tasks.
func (a *Actor) startTicks(now time.Time) bool {
	j := &a.journal
	if j.ticking || now.Before(j.ticksAt) {
		return false
	}
	j.ticksAt = time.Time{}
	after, upTo, readUpTo := a.state.TicksDue()
	if after >= upTo {
		return false
	}
	if after >= readUpTo {
		made := a.state.MakeTicks(upTo, readUpTo, nil, now)
		a.measure()
		return made
	}
	j.ticking = true
	state, gaps := a.state, a.state.GapsIn(after, readUpTo)
	a.help(func(ctx context.Context) func() {
		older, err := a.oldTicks(ctx, after, readUpTo, gaps)
		return func() {
			j.ticking = false
			if err != nil {
				var wait time.Duration
				j.ticksWait, wait = longer(j.ticksWait)
				j.ticksAt = time.Now().Add(wait)
				a.log.Warn("cannot read messages for their ticks", "err", err)
				return
			}
			j.ticksWait = 0
			if a.state == state {
				// If it says no, startWork comes here again.
				a.state.MakeTicks(upTo, readUpTo, older, time.Now())
				a.measure()
			}
		}
	})
	return false
}

func (a *Actor) oldTicks(ctx context.Context, after, upTo int64, gaps []userlog.Gap) (userlog.Ticks, error) {
	older := userlog.Ticks{}
	for after < upTo {
		page, next, err := a.page(ctx, after, upTo, readPage, gaps)
		if err != nil {
			return nil, err
		}
		for _, e := range page {
			older.Add(a.user, e)
		}
		after = next
	}
	return older, nil
}

// page reads entries with after < seq <= upTo from the database, in order. It has all
// of them up to next, which is upTo if there are fewer than limit. gaps are those of
// this range from before the call: what lies in them is left over from failed writes.
// It runs in a helper.
func (a *Actor) page(ctx context.Context, after, upTo int64, limit int, gaps []userlog.Gap) (list []*chatv1.LogEntry, next int64, err error) {
	deps := a.registry.deps
	ctx, cancel := context.WithTimeout(ctx, helperLimit)
	defer cancel()
	list, err = deps.Log.Messages(ctx, a.user, after, upTo, limit)
	if err == nil && a.split().Read {
		list, err = withTicks(ctx, deps.Plain, a.user, list, after, upTo, limit)
	}
	if err != nil {
		return nil, after, err
	}
	next = upTo
	if len(list) == limit {
		next = list[limit-1].Seq
	}
	return slices.DeleteFunc(list, func(e *chatv1.LogEntry) bool {
		return slices.ContainsFunc(gaps, func(g userlog.Gap) bool { return e.Seq > g.After && e.Seq < g.Before })
	}), next, nil
}

// atRest reports whether nothing at all is left to do, so that nobody has to look at
// the user when this actor has stopped.
func (a *Actor) atRest() bool {
	if !a.split().Journal {
		return a.state.TaskCount() == 0
	}
	return a.state.AtRest(a.acks)
}

// saveFacts is the last write of an actor. It has only what stays true whoever
// writes it, so nobody has to be asked.
func (a *Actor) saveFacts() {
	if a.state == nil {
		return
	}
	now := time.Now()
	acks := a.acks
	if a.state.ExpiredUnseen(now) {
		acks = nil // they need a batch first; the devices send them again
	}
	a.state.NoteAcks(acks, now)
	w := a.state.FactsWrite(acks)
	if w.Empty() {
		return
	}
	hint := a.hintEpoch != a.epoch && len(w.Confirmed)+len(w.Groups) > 0
	a.hinted = a.hinted || hint
	a.ticket.Begin()
	began := time.Now()
	err := a.writeJournal(context.WithoutCancel(a.ctx), a.epoch, w, hint, false)
	a.acksWritten(w, began, err)
	if err != nil {
		a.state.Burn(w)
		a.log.Warn("the last plain write was not saved", "err", err)
		return
	}
	a.factsSaved(w)
}
