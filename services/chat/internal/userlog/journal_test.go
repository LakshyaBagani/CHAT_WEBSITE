package userlog

import (
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// newJournalUser is a user with a phone whose log was just loaded.
func newJournalUser(t *testing.T, devices ...string) *user {
	u := newUser(t, bob)
	rows := map[string]*chatv1.DeviceRow{bobPhone: {Kind: phone, State: active}}
	for _, d := range devices {
		rows[d] = &chatv1.DeviceRow{Kind: web, State: active}
	}
	u.s = NewState(u.s.owner, Limits{MaxTasks: 10, PushWait: 5 * time.Second, Split: Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true}},
		Static{LogSeq: reserve}, Loaded{Devices: rows}, start)
	u.s.AddJournal(PlainRows{}, 0, nil, start, start)
	return u
}

// copyOf is a message of alice in a direct chat, as it comes to another log.
func (u *user) copyOf(id string) *chatv1.LogEntry { return u.message(id, alice, "") }

func (u *user) message(id, sender, prev string) *chatv1.LogEntry {
	device := alicePhone
	if sender == bob {
		device = bobPhone
	}
	e := appended(id, sender, device, prev)
	e.GetMessage().SavedAtMs = u.now.UnixMilli()
	return e
}

// begin makes a plain write with entries, which are new.
func (u *user) begin(acks Acks, entries ...*chatv1.LogEntry) (*Batch, PlainWrite) {
	u.t.Helper()
	b := u.s.NewPlain(u.now)
	for _, e := range entries {
		u.s.RememberIDs(u.s.UnknownIDs(e, ""), nil)
		if err := u.s.PlanAfter(b, e, "", nil); err != nil {
			u.t.Fatal(err)
		}
	}
	if !b.Fits() {
		u.t.Fatal("no seqs left")
	}
	return b, u.s.JournalWrite(b, acks)
}

// save makes a plain write that counts.
func (u *user) save(acks Acks, entries ...*chatv1.LogEntry) PlainWrite {
	u.t.Helper()
	b, w := u.begin(acks, entries...)
	u.s.FactsSaved(w)
	u.s.Settle(b, w, u.now)
	u.s.Prove()
	return w
}

func seqsOf(entries []*chatv1.LogEntry) (seqs []int64) {
	for _, e := range entries {
		seqs = append(seqs, e.Seq)
	}
	return seqs
}

func prevsOf(entries []*chatv1.LogEntry) (seqs []int64) {
	for _, e := range entries {
		seqs = append(seqs, e.GetPrevSeq())
	}
	return seqs
}

func wantEqual[T comparable](t *testing.T, what string, got []T, want ...T) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s: %v, want %v", what, got, want)
	}
}

func TestJournalEntriesNameTheRealOneBefore(t *testing.T) {
	u := newJournalUser(t)
	w := u.save(nil, u.copyOf(newID()), u.copyOf(newID()))
	wantEqual(t, "seqs", seqsOf(w.Entries), 1, 2)
	wantEqual(t, "names", prevsOf(w.Entries), 0, 1)
	if len(w.Tasks) != 2 || len(w.IDs) != 0 || len(w.Finished) != 0 {
		t.Fatalf("%+v", w)
	}

	_, lost := u.begin(nil, u.copyOf(newID()))
	wantEqual(t, "seqs", seqsOf(lost.Entries), 3)
	if u.s.Settled() != 2 {
		t.Fatalf("a device can get %d", u.s.Settled())
	}
	u.s.Burn(lost)
	_, lost = u.begin(nil, u.copyOf(newID()))
	u.s.Burn(lost)
	if w := u.s.JournalWrite(nil, nil); len(w.Burnt) > 0 {
		t.Fatalf("no entry names what is below the gap %v yet", w.Burnt)
	}
	w = u.save(nil, u.copyOf(newID()))
	wantEqual(t, "seqs", seqsOf(w.Entries), 5)
	wantEqual(t, "names", prevsOf(w.Entries), 2)

	u.now = u.now.Add(time.Second)
	u.sendNew(alice, "") // a batch
	last := u.s.tail[len(u.s.tail)-1].entry
	if last.Seq != 6 || last.GetPrevSeq() != 5 || u.s.Settled() != 6 {
		t.Fatalf("%d names %d", last.Seq, last.GetPrevSeq())
	}
	w = u.save(nil)
	wantEqual(t, "gaps", w.Burnt, Gap{2, 5})
	// One read can see the numbers of a write without an answer, and another not its
	// rows. So the number of ids says only what earlier writes have saved.
	if len(w.IDs) != 1 || w.Finished[WorkIDs] != 2 || w.Finished[WorkReal] != 0 || u.s.clean() != 6 {
		t.Fatalf("%+v", w)
	}
	if u.s.HasDue(nil) {
		t.Fatalf("not worth a write: %+v", u.s.JournalWrite(nil, nil))
	}
	wantEqual(t, "gaps of a page", u.s.GapsIn(0, 6), Gap{2, 5})
	wantEqual(t, "gaps of a page above", u.s.GapsIn(4, 6))
	if !u.s.InGap(3) || u.s.InGap(5) { // a page can have been read before
		t.Fatal("wrong gap")
	}
	for _, e := range u.entries() {
		if e.PrevSeq != nil {
			t.Fatal("a device gets prev_seq")
		}
	}
}

func TestJournalBatchTakesAnOpenWriteAlong(t *testing.T) {
	u := newJournalUser(t)
	e := u.copyOf(newID())
	_, w := u.begin(nil, e)
	b := u.s.NewBatch(u.now)
	if err := u.s.PlanAfter(b, e, "", nil); err != nil {
		t.Fatal(err)
	}
	b.Seal()
	u.s.Apply(b)
	u.s.FactsSaved(w)
	u.s.Burn(w)
	entries := u.entries()
	if len(entries) != 1 || entries[0].Seq != 2 || u.s.Settled() != 2 {
		t.Fatalf("%v", entries)
	}
	due := u.s.JournalWrite(nil, nil)
	wantEqual(t, "gaps", due.Burnt, Gap{0, 2})
	if due.DeleteTasksTo != taskKey(1, 0) {
		t.Fatalf("tasks of the write that failed: %q", due.DeleteTasksTo)
	}
}

// taskKeys lists the unfinished tasks of the kinds.
func (u *user) taskKeys(kinds ...Work) (keys []string) {
	for _, t := range u.s.Tasks() {
		if slices.Contains(kinds, workOf(t.TaskRow)) {
			keys = append(keys, t.Key)
		}
	}
	return keys
}

func TestJournalFinishedTasksWithHoles(t *testing.T) {
	u := newJournalUser(t)
	u.save(nil, u.copyOf(newID()), u.copyOf(newID()), u.copyOf(newID())) // pushes 1, 2, 3 in plain_tasks
	u.sendNew(alice, "")                                                 // copy and push 4 in user_log
	pushes := u.taskKeys(WorkPush)
	if len(pushes) != 4 {
		t.Fatalf("%v", pushes)
	}
	u.s.Finish(pushes[1])
	u.s.Finish(pushes[3])
	w := u.save(nil)
	if n, ok := w.Finished[WorkPush]; ok || w.DeleteTasksTo != "" || w.DeleteLogTasksTo != "" {
		t.Fatalf("push 1 and copy 4 are open, but %d, %+v", n, w)
	}
	u.s.Finish(pushes[0])
	w = u.save(nil)
	if w.Finished[WorkPush] != 2 || w.DeleteTasksTo != pushes[1] || w.DeleteLogTasksTo != "" {
		t.Fatalf("%+v", w)
	}
	u.s.Finish(u.taskKeys(WorkCopy)[0])
	u.s.Finish(pushes[2])
	w = u.save(nil)
	if w.Finished[WorkPush] != 4 || w.Finished[WorkCopy] != 4 || w.DeleteTasksTo != pushes[2] || w.DeleteLogTasksTo != pushes[3] {
		t.Fatalf("%+v", w)
	}
	if u.s.TaskCount() != 0 || u.s.HasDue(nil) {
		t.Fatalf("%d tasks, due %+v", u.s.TaskCount(), u.s.JournalWrite(nil, nil))
	}

	b := u.s.NewBatch(u.now)
	b.Need()
	b.Seal()
	if len(b.Deletes) != 2 { // the slaves do not know it yet
		t.Fatalf("a batch deletes %v", b.Deletes)
	}
	u.s.Apply(b)
	b = u.s.NewBatch(u.now)
	b.Need()
	if b.Seal(); len(b.Deletes) > 0 {
		t.Fatal("told twice")
	}
}

func TestJournalLimits(t *testing.T) {
	plan := func(u *user, f func(*Batch) error) error {
		return f(u.s.NewPlain(u.now))
	}
	copied := func(u *user) error {
		e := u.copyOf(newID())
		u.s.RememberIDs([]string{e.EntryId}, nil)
		return plan(u, func(b *Batch) error { return u.s.PlanAppend(b, e, nil) })
	}
	sent := func(u *user) error {
		return plan(u, func(b *Batch) error { _, err := u.s.PlanSend(b, fromAlice(newID(), "", text("x"))); return err })
	}
	read := func(u *user) error {
		return plan(u, func(b *Batch) error {
			return u.s.PlanRead(b, Read{Device: bobPhone, Chat: Direct(alice), UpTo: []*chatv1.ReadUpTo{{SenderId: alice}}})
		})
	}
	u := newJournalUser(t)
	u.s.lasts.put(lastKey(Direct(alice), alicePhone), nil)
	add := func(n int, row func(key string) *chatv1.TaskRow) {
		for i := range n {
			key := taskKey(int64(i+1), 0)
			u.s.putTask(key, row(key))
		}
	}
	add(99, func(string) *chatv1.TaskRow { return &chatv1.TaskRow{Work: &chatv1.TaskRow_Copy{}} })
	if err := errors.Join(copied(u), sent(u), read(u)); err != nil {
		t.Fatal(err)
	}
	add(100, func(string) *chatv1.TaskRow { return &chatv1.TaskRow{Work: &chatv1.TaskRow_Copy{}} })
	if err := copied(u); err != nil {
		t.Fatalf("copies of others are never refused because of copies: %v", err)
	}
	if err := sent(u); !errors.Is(err, ErrBusy) {
		t.Fatalf("a message: %v", err)
	}
	if err := read(u); !errors.Is(err, ErrBusy) {
		t.Fatalf("a read: %v", err)
	}
	add(10, func(string) *chatv1.TaskRow { return &chatv1.TaskRow{Work: &chatv1.TaskRow_Push{}} })
	if err := copied(u); !errors.Is(err, ErrBusy) {
		t.Fatalf("notifications wait for Kafka: %v", err)
	}
	for _, key := range slices.Clone(u.s.taskKeys) {
		u.s.Finish(key)
	}
	if u.s.journal.open != (openWork{}) {
		t.Fatalf("%+v", u.s.journal.open)
	}
}

func TestJournalUnknownIDs(t *testing.T) {
	u := newJournalUser(t)
	first := u.copyOf(newID()) // sent before the load
	event := func() *chatv1.LogEntry {
		return &chatv1.LogEntry{EntryId: newID(), Body: &chatv1.LogEntry_MissedCall{MissedCall: &chatv1.MissedCall{}}}
	}
	later := func(prev string) *chatv1.LogEntry {
		e := u.message(newID(), alice, prev)
		e.GetMessage().SavedAtMs = start.Add(2 * time.Minute).UnixMilli()
		return e
	}
	wantEqual(t, "old message", u.s.UnknownIDs(first, ""), first.EntryId)
	wantEqual(t, "new message", u.s.UnknownIDs(later(""), ""))
	wantEqual(t, "ids of others", u.s.UnknownIDs(later("prev"), "after"), "after", "prev")
	call := event()
	wantEqual(t, "event", u.s.UnknownIDs(call, ""), call.EntryId)
	wantEqual(t, "ticks", u.s.UnknownIDs(tick(alice), ""))
	wantEqual(t, "own copy for nobody", u.s.UnknownIDs(u.message(newID(), bob, "x"), "y"))

	b := u.s.NewPlain(u.now)
	var need *NeedError
	if err := u.s.PlanAppend(b, first, nil); !errors.As(err, &need) || need.Key.Sort != first.EntryId {
		t.Fatalf("a plan must not guess: %v", err)
	}
	u.save(nil, first)
	wantEqual(t, "repeat", u.s.UnknownIDs(first, "whatever"))
	b, _ = u.begin(nil, first)
	if len(b.Puts) > 0 {
		t.Fatal("saved twice")
	}
	u.s.RememberIDs([]string{first.EntryId}, nil) // was read before it was saved
	if row, _ := u.s.id(first.EntryId); row == nil {
		t.Fatal("forgotten")
	}

	// When ids are forgotten, messages from before that are not known by time.
	u.now = start.Add(time.Hour)
	for i := range maxIDs + 1 {
		u.s.putID(newID(), &chatv1.IdRow{Seq: int64(i)}, u.now)
	}
	if got := u.s.journal.since; !got.Equal(u.now) {
		t.Fatalf("since %v", got)
	}
	for i := range 2 * maxIDs { // the one that was used last is not the one that came last
		u.s.putID(newID(), &chatv1.IdRow{Seq: int64(i)}, start)
	}
	if got := u.s.journal.since; !got.Equal(u.now) {
		t.Fatalf("since went back to %v", got)
	}
	if row, _ := u.s.id(first.EntryId); row == nil {
		t.Fatal("its row in entry_ids is not saved yet, so it must stay in memory")
	}
}

// Ids that do not exist are remembered too. They must not push out one that exists
// without a trace: its repeat would count as a new message.
func TestJournalForgetsNoIDSilently(t *testing.T) {
	for _, remember := range map[string]func(*State, string){
		"looked up":        func(s *State, id string) { s.RememberIDs([]string{id}, nil) },
		"after a conflict": func(s *State, id string) { s.Remember(RowKey{KindID, id}, nil) },
	} {
		u := newJournalUser(t)
		u.now = start.Add(time.Hour)
		m := u.copyOf(newID())
		u.save(nil, m)
		u.save(nil) // its row in entry_ids
		for range maxIDs {
			remember(u.s, newID())
		}
		wantEqual(t, "a repeat must be looked up", u.s.UnknownIDs(m, ""), m.EntryId)
	}
}

func TestJournalPlanAfter(t *testing.T) {
	plan := func(u *user, e *chatv1.LogEntry, after string) (int, int, error) {
		u.s.RememberIDs(u.s.UnknownIDs(e, after), nil)
		b := u.s.NewPlain(u.now)
		err := u.s.PlanAfter(b, e, after, nil)
		return len(b.Puts), b.Skips(), err
	}
	u := newJournalUser(t)
	if n, skips, err := plan(u, u.message(newID(), bob, ""), "missing"); n != 0 || skips != 1 || err != nil {
		t.Errorf("own copy, no other device: %d rows, %d skips, %v", n, skips, err)
	}
	if _, _, err := plan(u, u.copyOf(newID()), "missing"); !errors.Is(err, ErrOutOfOrder) {
		t.Errorf("order: %v", err)
	}
	old := u.copyOf(newID())
	old.GetMessage().SavedAtMs = u.now.Add(-messageTTL).UnixMilli()
	if n, skips, err := plan(u, old, "missing"); n != 0 || skips != 0 || err != nil {
		t.Errorf("too old: %d rows, %d skips, %v", n, skips, err)
	}
	known := u.copyOf(newID())
	u.save(nil, known)
	if n, _, err := plan(u, known, "missing"); n != 0 || err != nil {
		t.Errorf("repeat: %d rows, %v", n, err)
	}
	if n, _, err := plan(u, u.copyOf(newID()), known.EntryId); n == 0 || err != nil {
		t.Errorf("in order: %d rows, %v", n, err)
	}
	other := newJournalUser(t, bobWeb)
	if n, _, err := plan(other, other.message(newID(), bob, ""), ""); n != 2 || err != nil {
		t.Errorf("own copy for the website: %d rows, %v", n, err)
	}
}

func TestJournalManyIDs(t *testing.T) {
	u := newJournalUser(t)
	u.s.limits.MaxTasks = 1000
	for range 3 {
		var entries []*chatv1.LogEntry
		for range 100 {
			entries = append(entries, u.copyOf(newID()))
		}
		b, w := u.begin(nil, entries...)
		w.IDs, w.Finished, w.Burnt = nil, nil, nil // as if they had not been saved
		u.s.Settle(b, w, u.now)
		for _, key := range slices.Clone(u.s.taskKeys) {
			u.s.Finish(key)
		}
	}
	w := u.save(nil)
	if len(w.IDs) != maxDueRows || w.Finished[WorkIDs] != 0 {
		t.Fatalf("%d ids up to %d", len(w.IDs), w.Finished[WorkIDs])
	}
	w = u.save(nil)
	if len(w.IDs) != 100 || w.Finished[WorkIDs] != 200 || u.s.HasDue(nil) {
		t.Fatalf("%d ids up to %d", len(w.IDs), w.Finished[WorkIDs])
	}
}

func TestJournalDeletesWhatIsProven(t *testing.T) {
	u := newJournalUser(t)
	u.save(nil, u.copyOf(newID()))
	u.sendNew(alice, "")
	for _, key := range slices.Clone(u.s.taskKeys) {
		u.s.Finish(key)
	}
	ack := acked(bobPhone, 9) // more than there is
	w := u.save(ack)
	if w.Confirmed[bobPhone] != 2 || w.DeleteEntriesTo != 0 || w.DeleteMessagesTo != 0 {
		t.Fatalf("%+v", w)
	}
	after, upTo, _ := u.s.TicksDue()
	if !u.s.MakeTicks(upTo, 0, nil, u.now) || after != 0 || upTo != 2 {
		t.Fatalf("ticks for (%d, %d]", after, upTo)
	}
	if w := u.save(ack); w.DeleteEntriesTo+w.DeleteMessagesTo != 0 || u.s.AtRest(ack) {
		t.Fatalf("the ticks are not told: %+v", w)
	}
	if err := u.s.PlanDeleteAccount(u.s.NewBatch(u.now)); !errors.Is(err, ErrBusy) {
		t.Fatalf("the ticks would be lost: %v", err)
	}
	for _, task := range u.s.Tasks() {
		if !task.Report || !u.s.HasTask(task.Key) {
			t.Fatalf("%+v", task)
		}
		u.s.Finish(task.Key)
	}
	_, w = u.begin(ack)
	if w.Finished[WorkDelivered] != 2 || u.s.clean() != 2 || w.DeleteEntriesTo+w.DeleteMessagesTo != 0 {
		t.Fatalf("%+v", w)
	}
	u.s.FactsSaved(w)
	if w := u.s.JournalWrite(nil, ack); w.DeleteEntriesTo+w.DeleteMessagesTo != 0 || !u.s.WantsProof() || u.s.AtRest(ack) {
		t.Fatalf("a new master can have loaded before that was saved: %+v", w)
	}
	u.s.Prove()
	w = u.save(ack)
	if w.DeleteEntriesTo != 2 || w.DeleteMessagesTo != 2 || !u.s.AtRest(ack) || len(u.s.tail) != 0 {
		t.Fatalf("%+v", w)
	}
}

// Above clean, a load needs every row to tell which ones are real.
func TestJournalDeletesOnlyWhatIsClean(t *testing.T) {
	u := newJournalUser(t)
	_, lost := u.begin(nil, tick(alice))
	u.s.Burn(lost)
	u.save(nil, tick(alice))
	ack := acked(bobPhone, 2)
	_, w := u.begin(ack)
	wantEqual(t, "gaps", w.Burnt, Gap{0, 2})
	w.Burnt = nil // as if that had failed
	u.s.FactsSaved(w)
	_, upTo, _ := u.s.TicksDue()
	u.s.MakeTicks(upTo, 0, nil, u.now) // nobody needs one
	_, w = u.begin(ack)
	if w.Finished[WorkDelivered] != 2 || w.Finished[WorkIDs] != 0 || w.DeleteEntriesTo != 0 {
		t.Fatalf("%+v", w)
	}
	w.Burnt = nil
	u.s.FactsSaved(w)
	u.s.Prove()
	if w = u.s.JournalWrite(nil, ack); w.DeleteEntriesTo != 0 || len(w.Burnt) != 1 || u.s.WantsProof() {
		t.Fatalf("%+v", w)
	}
	u.s.FactsSaved(w)
	if !u.s.WantsProof() {
		t.Fatal("now they can go")
	}
}

// A burnt entry can still be taken as real by a later master, with its
// notification, until a real entry above it is saved.
func TestJournalKeepsTasksOfAnOpenGap(t *testing.T) {
	u := newJournalUser(t)
	_, lost := u.begin(nil, u.copyOf(newID()))
	u.s.Burn(lost)
	b := u.s.NewPlain(u.now)
	if err := u.s.PlanRead(b, Read{Device: bobPhone, Chat: Direct(alice), UpTo: []*chatv1.ReadUpTo{{SenderId: alice}}}); err != nil {
		t.Fatal(err)
	}
	w := u.s.JournalWrite(b, nil)
	u.s.FactsSaved(w)
	u.s.Settle(b, w, u.now)
	read := u.taskKeys(WorkReceipts)
	u.s.Finish(read[0])
	w = u.save(nil)
	if len(w.Entries) != 0 || w.DeleteTasksTo != "" || w.Finished[WorkReceipts] != 2 || !u.s.AtRest(nil) {
		t.Fatalf("%+v", w)
	}
	u.save(nil, u.copyOf(newID()))
	if w = u.s.JournalWrite(nil, nil); w.DeleteTasksTo != read[0] {
		t.Fatalf("%+v", w)
	}
}

func TestJournalFactsOfAnOldMaster(t *testing.T) {
	u := newJournalUser(t)
	u.save(nil, u.copyOf(newID()))
	_, lost := u.begin(nil, u.copyOf(newID()))
	u.s.FactsSaved(PlainWrite{})
	u.s.Burn(lost)
	b, w := u.begin(nil, u.copyOf(newID())) // 3
	u.s.Settle(b, w, u.now)
	facts := u.s.FactsWrite(acked(bobPhone, 3))
	if len(facts.Entries)+len(facts.Tasks)+len(facts.Burnt) > 0 || facts.DeleteTasksTo+facts.DeleteLogTasksTo != "" || facts.DeleteEntriesTo+facts.DeleteMessagesTo > 0 {
		t.Fatalf("%+v", facts)
	}
	if facts.Confirmed[bobPhone] != 3 || len(facts.IDs) != 2 || facts.Finished[WorkReal] != 3 || facts.Finished[WorkIDs] != 0 {
		t.Fatalf("%+v", facts)
	}
	u.s.FactsSaved(facts)
	if u.s.clean() != 1 {
		t.Fatal("2 can still have a row")
	}
}

func TestJournalDevicesUseSavedAcks(t *testing.T) {
	u := newJournalUser(t, bobWeb)
	for range 4 {
		u.save(nil, tick(alice))
	}
	u.save(Acks{must(ParseID[DeviceID](bobPhone)): 2, must(ParseID[DeviceID](bobWeb)): 4})
	u.register(bobOther, web, "")
	if got := u.s.Device(must(ParseID[DeviceID](bobOther))).AckedSeq; got != 2 {
		t.Errorf("a new website starts after %d", got)
	}
	next := newID()
	u.register(next, phone, bobPhone)
	if got := u.s.Cursor(must(ParseID[DeviceID](next))); got != 2 {
		t.Errorf("a new phone starts after %d", got)
	}
	if u.s.OnlyTicks(must(ParseID[DeviceID](bobPhone)), 4) != true {
		t.Error("only ticks")
	}
	u.save(nil, u.copyOf(newID()))
	if u.s.OnlyTicks(must(ParseID[DeviceID](bobPhone)), 5) {
		t.Error("a message")
	}
}

func TestJournalSend(t *testing.T) {
	u := newJournalUser(t)
	send := func(content *chatv1.Content) {
		b := u.s.NewBatch(u.now)
		r := toTeam(newID(), "", content)
		r.GroupVersion = 7
		u.s.lasts.put(lastKey(Group(team), alicePhone), nil)
		if _, err := u.s.PlanSend(b, r); err != nil {
			t.Fatal(err)
		}
		b.Seal()
		u.s.Apply(b)
	}
	send(text("a"))
	send(text("b"))
	for _, task := range u.s.Tasks() {
		if c := task.GetCopy(); c.GetGroup().GetVersion() != 7 || c.AfterMessageId != "" || !task.Report {
			t.Errorf("%v", task)
		}
	}
}

// reload is a new master that finds rows, and messages of user_log.
func reload(t *testing.T, rows PlainRows, lastSeq int64, messagesFrom int64, messages ...*chatv1.LogEntry) *user {
	u := newJournalUser(t)
	l := Loaded{Devices: u.s.devices, MessagesFrom: messagesFrom}
	for _, e := range messages {
		l.Messages = append(l.Messages, Message{Entry: e, TTL: time.Hour})
	}
	u.s = NewState(u.s.owner, u.s.limits, Static{LogSeq: lastSeq + reserve}, l, start)
	return u
}

func rowsOf(entries ...*chatv1.LogEntry) (rows []Message) {
	for _, e := range entries {
		rows = append(rows, Message{Entry: e, TTL: time.Hour})
	}
	return rows
}

func withID(e *chatv1.LogEntry) *chatv1.LogEntry {
	e.EntryId = newID()
	e.GetMessage().MessageId = e.EntryId
	return e
}

// Two plain entries and a stray, and then so many messages that a load does not
// read the oldest: without them the stray looks real.
func TestJournalLoadNeedsMissingMessages(t *testing.T) {
	one, two, stray := withID(message(1, 0)), withID(message(2, 1)), withID(message(3, 2))
	var messages []*chatv1.LogEntry
	for seq := int64(4); seq < 1504; seq++ {
		prev := seq - 1
		if seq == 4 {
			prev = 2
		}
		messages = append(messages, withID(message(seq, prev)))
	}
	rows := PlainRows{Entries: rowsOf(one, two, stray)}
	u := reload(t, rows, 2000, 503, messages[500:]...)
	after, upTo := u.s.MissingRows(rows)
	if after != 0 || upTo != 503 {
		t.Fatalf("(%d, %d]", after, upTo)
	}
	u.s.AddJournal(rows, 2000, messages[:500], start, start)
	if !u.s.InGap(3) || u.s.InGap(2) || !u.s.InGap(1600) || u.s.Settled() != 1503 || u.s.Unsure() {
		t.Fatalf("%v, settled %d", u.s.journal.gaps, u.s.Settled())
	}
	if row, _ := u.s.id(stray.EntryId); row != nil {
		t.Fatal("its content is lost if the id counts as known")
	}
	w := u.s.JournalWrite(nil, nil)
	wantEqual(t, "gaps", w.Burnt, Gap{2, 4})
	u.s.FactsSaved(w)
	if len(w.IDs) != 2 || u.s.clean() != 1503 {
		t.Fatalf("%d ids, %v", len(w.IDs), w.Finished)
	}
}

// The stray is on one replica, and this load does not find it. Its seq is known to be in
// a gap only from messages that are not in memory. A later load may find the row.
func TestJournalLoadFindsGapsWithoutRows(t *testing.T) {
	var messages []*chatv1.LogEntry
	for seq := int64(4); seq < 1504; seq++ {
		prev := seq - 1
		if seq == 4 {
			prev = 2
		}
		messages = append(messages, withID(message(seq, prev)))
	}
	rows := PlainRows{Finished: map[Work]int64{WorkIDs: 1}}
	u := reload(t, rows, 2000, 503, messages[500:]...)
	after, upTo := u.s.MissingRows(rows)
	if after != 1 || upTo != 503 {
		t.Fatalf("(%d, %d]", after, upTo)
	}
	u.s.AddJournal(rows, 2000, messages[:500], start, start)
	if u.s.clean() != 2 {
		t.Fatalf("clean up to %d: a later load takes the stray as real", u.s.clean())
	}
	wantEqual(t, "gaps", u.s.JournalWrite(nil, nil).Burnt, Gap{2, 4})
}

func TestJournalUnsure(t *testing.T) {
	e := withID(message(2, 1))
	rows := PlainRows{Entries: rowsOf(withID(message(1, 0)), e), Finished: map[Work]int64{WorkIDs: 1, WorkReal: 2}}
	known := reload(t, rows, 1000, 0)
	known.s.AddJournal(rows, 1000, nil, start, start)
	if known.s.Unsure() || known.s.Settled() != 2 {
		t.Fatalf("settled %d", known.s.Settled())
	}
	delete(rows.Finished, WorkReal)
	u := reload(t, rows, 1000, 0)
	u.s.AddJournal(rows, 1000, nil, start, start)
	if !u.s.Unsure() || u.s.Settled() != 1 || !u.s.JournalWrite(nil, acked(bobPhone, 2)).Empty() || !u.s.FactsWrite(acked(bobPhone, 1)).Empty() {
		t.Fatalf("settled %d", u.s.Settled())
	}
	for _, r := range u.s.Snapshot(start).Puts {
		if r.Kind == KindID && r.Sort == e.EntryId {
			t.Fatal("a slave must not know the id yet")
		}
	}
	b := u.s.NewBatch(u.now)
	b.Seal()
	if len(b.Puts) != 1 || b.Puts[0].Body.(*chatv1.LogEntry).GetPrevSeq() != 2 {
		t.Fatalf("%v", b.Puts)
	}
	u.s.Apply(b)
	if u.s.Unsure() || u.s.Settled() != 1001 {
		t.Fatalf("settled %d", u.s.Settled())
	}
	w := u.s.JournalWrite(nil, nil)
	wantEqual(t, "gaps", w.Burnt, Gap{2, 1001})
	if len(w.IDs) != 1 || w.IDs[0].ID != e.EntryId || w.Finished[WorkReal] != 0 {
		t.Fatalf("%+v", w)
	}
}

func TestJournalLoadDropsNotifications(t *testing.T) {
	u := newJournalUser(t, bobWeb)
	entries := []*chatv1.LogEntry{u.copyOf(newID()), u.copyOf(newID()), u.copyOf(newID()), u.copyOf(newID()), u.copyOf(newID())}
	deleted, kept := entries[2], entries[3]
	kept.GetMessage().SavedAtMs += 10
	entries[4].GetMessage().SavedAtMs += 10
	b, w := u.begin(nil, entries...)
	tasks := map[string]*chatv1.TaskRow{taskKey(9, 0): w.Tasks[0].Row}
	for _, task := range w.Tasks {
		tasks[task.Key] = task.Row
	}
	b.addPushTask(9, nil, w.Tasks[0].Row.GetPush().Command) // of an entry that is not there
	for _, r := range b.Puts {
		if r.Kind == KindTask {
			tasks[r.Sort] = r.Body.(*chatv1.TaskRow)
		}
	}
	second := entries[1].GetMessage()
	readSync := &chatv1.LogEntry{Seq: 6, PrevSeq: proto.Int64(5), EntryId: newID(), Body: &chatv1.LogEntry_ReadSync{ReadSync: &chatv1.ReadSync{Chat: Group(team),
		Read: []*chatv1.ReadUpTo{{SenderId: alice, UpTo: &commonv1.Position{SavedAtMs: second.SavedAtMs, MessageId: second.MessageId}}}}}}
	gone := &chatv1.LogEntry{Seq: 7, PrevSeq: proto.Int64(6), EntryId: newID(), Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		SenderId: alice, Chat: Group(team), Content: del(deleted.EntryId)}}}
	list := rowsOf(append(w.Entries, readSync, gone)...)
	list[4].Entry.PrevSeq = proto.Int64(4)
	rows := PlainRows{Entries: list, Tasks: tasks, Confirmed: map[string]int64{bobPhone: 1}, Finished: map[Work]int64{WorkIDs: 7}}
	n := reload(t, rows, 1000, 0)
	n.s.AddJournal(rows, 1000, nil, start, start)
	var left []string
	for _, task := range n.s.Tasks() {
		left = append(left, task.GetPush().Command.GetMessage().MessageId)
	}
	wantEqual(t, "notifications", left, kept.EntryId, entries[4].EntryId)
	if w := n.s.JournalWrite(nil, nil); w.Finished[WorkPush] != 3 || w.DeleteTasksTo != taskKey(3, 0) {
		t.Fatalf("%+v", w)
	}
}

func TestJournalSlaveBecomesMaster(t *testing.T) {
	u := newJournalUser(t)
	u.sendNew(alice, "")
	u.save(nil, u.copyOf(newID()))
	u.s.Finish(u.taskKeys(WorkCopy)[0])
	copied := must(ApplyUpdate(nil, u.s.owner, u.s.limits, must(u.s.Snapshot(u.now).CacheUpdate(u.s.owner)), u.now))
	if len(copied.tail) != 1 || len(copied.taskKeys) != 2 {
		t.Fatalf("%d entries, tasks %v", len(copied.tail), copied.taskKeys)
	}
	copied.Static = u.s.Static
	copied.AddJournal(PlainRows{}, 1000, nil, u.now, u.now)
	u.s = copied
	if len(u.taskKeys(WorkCopy)) != 0 || len(u.taskKeys(WorkPush)) != 1 {
		t.Fatalf("%v", u.tasks())
	}
	if w := u.s.JournalWrite(nil, nil); w.DeleteLogTasksTo == "" {
		t.Fatal("the row of the finished task stays for ever")
	}
}

// With KeepHistory nothing is deleted that all devices have, but memory lets it go. A new
// phone gets it, also what its owner wrote himself.
func TestJournalKeepsHistory(t *testing.T) {
	u := newJournalUser(t)
	u.s.limits.KeepHistory = true
	u.save(nil, u.copyOf(newID()), u.message(newID(), bob, ""))
	for _, key := range slices.Clone(u.s.taskKeys) {
		u.s.Finish(key)
	}
	ack := acked(bobPhone, 2)
	u.save(ack)
	_, upTo, _ := u.s.TicksDue()
	u.s.MakeTicks(upTo, 0, nil, u.now)
	for _, task := range u.s.Tasks() {
		u.s.Finish(task.Key)
	}
	for range 3 {
		if w := u.save(ack); w.DeleteEntriesTo+w.DeleteMessagesTo != 0 {
			t.Fatalf("%+v", w)
		}
	}
	if !u.s.AtRest(ack) || len(u.s.tail) != 0 || u.s.TailFrom() != 2 {
		t.Errorf("at rest %t, %d entries in memory, from %d", u.s.AtRest(ack), len(u.s.tail), u.s.TailFrom())
	}
	for _, inherit := range []string{"", bobPhone} {
		b, id := u.s.NewBatch(u.now), newID()
		if err := u.s.PlanRegister(b, id, phone, inherit); err != nil || b.device(id).AckedSeq != 0 {
			t.Errorf("a new phone starts at %d, %v", b.device(id).AckedSeq, err)
		}
	}
}
