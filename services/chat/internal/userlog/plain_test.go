package userlog

import (
	"maps"
	"slices"
	"testing"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

var allSplit = Split{Read: true, Receipts: true, Tasks: true, Progress: true}

// newSplitUser is bob with a phone, and with everything saved by plain writes
// that can be.
func newSplitUser(t *testing.T) *user {
	u := newUser(t, bob)
	u.s.limits.Split = allSplit
	u.register(bobPhone, phone, "")
	return u
}

func tick(from string) *chatv1.LogEntry {
	return &chatv1.LogEntry{EntryId: newID(), Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{
		Receipts: []*chatv1.Receipt{{Chat: Direct(from), FromUserId: from, Kind: chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED}},
	}}}
}

// plain saves a plain write and returns it.
func (u *user) plain(acks Acks, done map[string]bool, ticks ...*chatv1.LogEntry) PlainWrite {
	u.t.Helper()
	if len(ticks) > u.s.Room() {
		u.t.Fatalf("no numbers for %d ticks", len(ticks))
	}
	w := u.s.PlanPlain(ticks, acks, done)
	u.s.ApplyPlain(w, u.now)
	return w
}

func (u *user) seqs(after int64) (seqs []int64) {
	for _, e := range u.s.Entries(after, 1000, 1<<30, u.now) {
		seqs = append(seqs, e.Seq)
	}
	return seqs
}

func acked(device string, seq int64) Acks { return Acks{must(ParseID[DeviceID](device)): seq} }

func TestNoNumberIsUsedTwice(t *testing.T) {
	u := newSplitUser(t)
	if u.s.LogSeq != 1000 || u.s.LastSeq() != 0 || u.s.Room() != 1000 {
		t.Fatalf("after the first batch: %d saved, %d used", u.s.LogSeq, u.s.LastSeq())
	}
	one := newID()
	u.send(fromAlice(one, "", text("one")))      // 1
	u.plain(nil, nil, tick(alice), tick(alice))  // 2, 3
	u.send(fromAlice(newID(), one, text("two"))) // 4
	if got := u.seqs(0); !slices.Equal(got, []int64{1, 2, 3, 4}) {
		t.Errorf("seqs %v", got)
	}
	if u.s.LogSeq != 1000 {
		t.Errorf("numbers are set aside again too early: %d", u.s.LogSeq)
	}

	// A new master does not know which ones were used.
	if s := NewState(u.s.owner, u.s.limits, u.s.Static, Loaded{}, u.now); s.LastSeq() != 1000 || s.Room() != 0 {
		t.Errorf("a new master goes on after %d", s.LastSeq())
	}
	// The same one, after a short stop, does.
	s := NewState(u.s.owner, u.s.limits, u.s.Static, Loaded{}, u.now)
	s.Resume(4)
	if s.LastSeq() != 4 || s.Room() != 996 {
		t.Errorf("the same master goes on after %d", s.LastSeq())
	}
	if s.Resume(1001); s.LastSeq() != 4 {
		t.Error("it goes on after a number that was never saved")
	}

	for u.s.Room() > 0 {
		u.plain(nil, nil, tick(alice))
	}
	if u.s.LastSeq() != 1000 {
		t.Fatalf("%d numbers used", u.s.LastSeq())
	}
	_ = u.do(func(b *Batch) error { return u.s.PlanAppend(b, tick(alice), nil) }) // with a batch
	if got := u.seqs(999); !slices.Equal(got, []int64{1000, 1001}) || u.s.LogSeq != 2001 {
		t.Errorf("seqs %v, %d saved", got, u.s.LogSeq)
	}
}

func TestNumbersOfAFailedWriteAreGone(t *testing.T) {
	u := newSplitUser(t)
	lost := u.s.PlanPlain([]*chatv1.LogEntry{tick(alice)}, nil, nil)
	u.s.PlainFailed(lost)
	again := u.plain(nil, nil, tick(alice))
	if lost.Receipts[0].Seq != 1 || again.Receipts[0].Seq != 2 {
		t.Errorf("seqs %d and %d", lost.Receipts[0].Seq, again.Receipts[0].Seq)
	}
	// Perhaps it was saved after all. It goes with the others.
	if w := u.plain(acked(bobPhone, 2), nil); w.DeleteReceiptsTo != 2 {
		t.Errorf("deleted up to %d", w.DeleteReceiptsTo)
	}
}

// Messages are saved while ticks are on their way. Nobody gets a higher number, and
// no ack counts for one, before the result is known.
func TestNothingAboveTicksOnTheirWay(t *testing.T) {
	for _, saved := range []bool{true, false} {
		u := newSplitUser(t)
		one := newID()
		u.send(fromAlice(one, "", text("one")))                                    // 1
		w := u.s.PlanPlain([]*chatv1.LogEntry{tick(alice), tick(alice)}, nil, nil) // 2, 3
		u.send(fromAlice(newID(), one, text("two")))                               // 4
		if got := u.seqs(0); !slices.Equal(got, []int64{1}) || u.s.Settled() != 1 || u.s.LastSeq() != 4 {
			t.Errorf("a device can get %v, settled up to %d of %d", got, u.s.Settled(), u.s.LastSeq())
		}
		if more := u.s.PlanPlain(nil, acked(bobPhone, 900), nil); more.Confirmed[bobPhone] != 1 {
			t.Errorf("confirmed %v", more.Confirmed)
		}
		u.ack(bobPhone, 900)
		if n := u.s.Device(must(ParseID[DeviceID](bobPhone))).AckedSeq; n != 1 {
			t.Errorf("cursor %d", n)
		}
		want := []int64{4}
		if saved {
			u.s.ApplyPlain(w, u.now)
			want = []int64{2, 3, 4}
		} else {
			u.s.PlainFailed(w)
		}
		if got := u.seqs(1); !slices.Equal(got, want) || u.s.Settled() != u.s.LastSeq() {
			t.Errorf("saved %v: %v, want %v; settled up to %d of %d", saved, got, want, u.s.Settled(), u.s.LastSeq())
		}
	}
}

// So many messages come while ticks are on their way that the memory begins above
// them. The database has them, and they are deleted like others.
func TestTicksOnTheirWayBelowTheMemory(t *testing.T) {
	u := newSplitUser(t)
	w := u.s.PlanPlain([]*chatv1.LogEntry{tick(alice)}, nil, nil) // 1
	for range maxTail + 5 {
		_ = u.do(func(b *Batch) error { return u.s.PlanAppend(b, tick(alice), nil) })
	}
	u.s.ApplyPlain(w, u.now)
	if got := u.seqs(0); u.s.TailFrom() < 1 || got[0] != u.s.TailFrom()+1 || len(got) != maxTail {
		t.Errorf("%d in memory from %d on, the first is %d", len(got), u.s.TailFrom(), got[0])
	}
	if w := u.plain(acked(bobPhone, u.s.LastSeq()), nil); w.DeleteReceiptsTo != u.s.LastSeq() {
		t.Errorf("deleted up to %d", w.DeleteReceiptsTo)
	}
}

func TestWhichTasksAreFinished(t *testing.T) {
	t.Parallel()
	const copies, pushes = WorkCopy, WorkPush
	for _, tt := range []struct {
		name string
		done []int // which of the 3 messages; each has a copy and a push
		kind Work
		want int64 // seq
	}{
		{"none", nil, copies, 0},
		{"the first", []int{0}, copies, 1},
		{"all", []int{0, 1, 2}, copies, 3},
		{"not beyond a gap", []int{0, 2}, copies, 1},
		{"not without the first", []int{1, 2}, copies, 0},
		{"another kind has no gap", []int{0, 1}, pushes, 2},
	} {
		u := newSplitUser(t)
		last := ""
		for range 3 {
			id := newID()
			u.send(fromAlice(id, last, text("x")))
			last = id
		}
		done := map[string]bool{}
		for _, i := range tt.done {
			n := 0
			for _, task := range u.s.Tasks() {
				if workOf(task.TaskRow) == tt.kind {
					if n == i {
						done[task.Key] = true
					}
					n++
				}
			}
			if n != 3 {
				t.Fatalf("%d tasks of kind %s: %v", n, tt.kind, u.tasks())
			}
		}
		before := u.s.TaskCount()
		w := u.plain(nil, done)
		if w.Finished[tt.kind] != tt.want || len(w.Finished) > 1 {
			t.Errorf("%s: finished %v, want %d", tt.name, w.Finished, tt.want)
		}
		if left := u.s.TaskCount(); left != before-int(tt.want) || len(u.s.Tasks()) != left {
			t.Errorf("%s: %d of %d tasks are left", tt.name, left, before)
		}
		// Loaded again, the same ones are left.
		l := Loaded{Devices: u.s.devices, Tasks: u.s.tasks}
		s := NewState(u.s.owner, u.s.limits, u.s.Static, l, u.now)
		s.AddPlain(PlainRows{Finished: w.Finished}, u.now)
		if s.TaskCount() != u.s.TaskCount() {
			t.Errorf("%s: %d tasks after loading, want %d", tt.name, s.TaskCount(), u.s.TaskCount())
		}
	}
}

func TestFinishedTasksGoWithTheNextBatch(t *testing.T) {
	u := newSplitUser(t)
	u.send(fromAlice(newID(), "", text("x")))
	done := map[string]bool{}
	for _, task := range u.s.Tasks() {
		done[task.Key] = true
	}
	u.plain(nil, done)
	if u.s.TaskCount() != 0 || len(u.s.taskKeys) == 0 {
		t.Fatalf("%d tasks, %d rows", u.s.TaskCount(), len(u.s.taskKeys))
	}
	_ = u.do(func(b *Batch) error { u.s.PlanDone(b, nil); return nil })
	if !u.last.Empty() {
		t.Error("a batch only for finished tasks")
	}
	_ = u.do(func(b *Batch) error {
		u.s.PlanAcks(b, acked(bobPhone, 1), nil)
		u.s.PlanDone(b, nil)
		return nil
	})
	if len(u.last.Deletes) != len(done) || len(u.s.taskKeys) != 1 { // the task for the sender's tick
		t.Errorf("%d rows deleted, %d left", len(u.last.Deletes), len(u.s.taskKeys))
	}
}

func TestFinishedTasksDoNotCount(t *testing.T) {
	u := newSplitUser(t)
	u.s.limits.MaxTasks = 2
	last := ""
	for range 5 { // each makes 2 tasks; no batch deletes them, because PlanDone is not called
		id := newID()
		if resp := u.send(fromAlice(id, last, text("x"))); resp.Result != chatv1.SendResult_SEND_RESULT_SAVED {
			t.Fatalf("result %v", resp.Result)
		}
		last = id
		done := map[string]bool{}
		for _, task := range u.s.Tasks() {
			done[task.Key] = true
		}
		u.plain(nil, done)
	}
	if err := u.do(u.s.PlanDeleteAccount); err != nil {
		t.Errorf("the account cannot be deleted: %v", err)
	}
	if w := u.plain(acked(bobPhone, 5), nil); !w.Empty() {
		t.Errorf("a write for a deleted account: %+v", w)
	}
}

func TestWhatAnAckConfirms(t *testing.T) {
	u := newSplitUser(t)
	device := must(ParseID[DeviceID](bobPhone))
	u.plain(nil, nil, tick(alice), tick(alice)) // 1, 2
	u.send(fromAlice(newID(), "", text("x")))   // 3
	u.plain(nil, nil, tick(alice))              // 4
	for seq, want := range map[int64]bool{0: true, 1: true, 2: true, 3: false, 4: false} {
		if got := u.s.OnlyTicks(device, seq); got != want {
			t.Errorf("only ticks up to %d: %v", seq, got)
		}
	}
	u.ack(bobPhone, 3)
	if !u.s.OnlyTicks(device, 4) {
		t.Error("the message was confirmed before")
	}
	if !u.s.OnlyTicks(must(ParseID[DeviceID](bobWeb)), 4) {
		t.Error("an unknown device confirms something")
	}
	u.s.tailFrom = 4 // forgotten: it could be a message
	if u.s.OnlyTicks(device, 5) {
		t.Error("what is not in memory is taken for a tick")
	}
}

func TestTicksAreDeletedWhenAllDevicesHaveThem(t *testing.T) {
	u := newSplitUser(t)
	u.register(bobWeb, web, "")
	u.plain(nil, nil, tick(alice), tick(alice), tick(alice)) // 1 to 3
	if w := u.plain(acked(bobPhone, 3), nil); w.Confirmed[bobPhone] != 3 || w.DeleteReceiptsTo != 0 {
		t.Errorf("the website does not have them: %+v", w)
	}
	if got := u.seqs(0); len(got) != 3 {
		t.Errorf("left for the website: %v", got)
	}
	if w := u.plain(acked(bobWeb, 2), nil); w.DeleteReceiptsTo != 2 || len(w.Confirmed) != 1 {
		t.Errorf("both have 2: %+v", w)
	}
	if got := u.seqs(0); !slices.Equal(got, []int64{3}) {
		t.Errorf("left: %v", got)
	}
	if w := u.plain(acked(bobWeb, 2), nil); !w.Empty() {
		t.Errorf("nothing is new: %+v", w)
	}
	if !maps.Equal(u.s.Confirmed(), Acks{must(ParseID[DeviceID](bobPhone)): 3, must(ParseID[DeviceID](bobWeb)): 2}) {
		t.Errorf("confirmed %v", u.s.Confirmed())
	}
	_ = u.do(func(b *Batch) error { u.s.setDevice(b, bobWeb, removed); return nil })
	if w := u.plain(nil, nil); w.DeleteReceiptsTo != 3 {
		t.Errorf("only the phone is left: %+v", w)
	}
}

func TestANumberTooHighConfirmsNothingNew(t *testing.T) {
	u := newSplitUser(t)
	u.plain(nil, nil, tick(alice))
	if w := u.plain(acked(bobPhone, 900), nil); w.Confirmed[bobPhone] != 1 {
		t.Errorf("confirmed %v", w.Confirmed)
	}
	u.ack(bobPhone, 900)
	if n := u.s.Device(must(ParseID[DeviceID](bobPhone))).AckedSeq; n != 1 {
		t.Errorf("cursor %d", n)
	}
}

func TestAWebsiteGetsTheTicksThatComeNext(t *testing.T) {
	u := newSplitUser(t)
	u.plain(nil, nil, tick(alice), tick(alice))
	u.register(bobWeb, web, "") // its batch has set numbers aside above the next ones
	u.plain(nil, nil, tick(alice))
	if got := u.seqs(u.s.Device(must(ParseID[DeviceID](bobWeb))).AckedSeq); !slices.Contains(got, 3) {
		t.Errorf("the website gets %v: not the tick that came next", got)
	}
}

func TestLoadingBothTables(t *testing.T) {
	t.Parallel()
	message := func(seq int64) Message {
		return Message{&chatv1.LogEntry{Seq: seq, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{}}}, time.Hour}
	}
	receipt := func(seq int64) Message { return Message{&chatv1.LogEntry{Seq: seq, Body: tick(alice).Body}, time.Hour} }
	for _, tt := range []struct {
		name         string
		cursor       int64
		messagesFrom int64
		messages     []int64
		ticksFrom    int64
		ticks        []int64
		confirmed    int64 // by a plain write
		want         []int64
		tailFrom     int64
		deletes      int64 // with the next plain write
	}{
		{"both", 0, 0, []int64{2, 4}, 0, []int64{1, 3, 5}, 0, []int64{1, 2, 3, 4, 5}, 0, 0},
		{"more messages than are loaded", 0, 3, []int64{4, 6}, 0, []int64{1, 2, 5}, 0, []int64{4, 5, 6}, 3, 0},
		{"more ticks than are loaded", 0, 0, []int64{1, 4, 6}, 4, []int64{5, 7}, 0, []int64{5, 6, 7}, 4, 0},
		{"confirmed ticks that were not deleted", 3, 3, []int64{5}, 0, []int64{2, 3, 4}, 0, []int64{4, 5}, 3, 3},
		{"confirmed by a plain write", 1, 1, []int64{6}, 0, []int64{3, 4, 5}, 4, []int64{5, 6}, 1, 4},
	} {
		l := Loaded{Devices: map[string]*chatv1.DeviceRow{bobPhone: {Kind: phone, State: active, AckedSeq: tt.cursor}}, MessagesFrom: tt.messagesFrom}
		for _, seq := range tt.messages {
			l.Messages = append(l.Messages, message(seq))
		}
		rows := PlainRows{ReceiptsFrom: tt.ticksFrom}
		for _, seq := range tt.ticks {
			rows.Receipts = append(rows.Receipts, receipt(seq))
		}
		if tt.confirmed > 0 {
			rows.Confirmed = map[string]int64{bobPhone: tt.confirmed}
		}
		u := &user{t: t, now: start}
		u.s = NewState(must(ParseID[UserID](bob)), Limits{Split: allSplit}, Static{LogSeq: 1000}, l, start)
		u.s.AddPlain(rows, start)
		if got := u.seqs(0); !slices.Equal(got, tt.want) || u.s.TailFrom() != tt.tailFrom {
			t.Errorf("%s: %v from %d, want %v from %d", tt.name, got, u.s.TailFrom(), tt.want, tt.tailFrom)
		}
		if w := u.s.PlanPlain(nil, nil, nil); w.DeleteReceiptsTo != tt.deletes {
			t.Errorf("%s: deletes up to %d, want %d", tt.name, w.DeleteReceiptsTo, tt.deletes)
		}
		size := 0
		for _, it := range u.s.tail {
			size += it.size
		}
		if size != u.s.tailBytes {
			t.Errorf("%s: %d bytes are counted, %d are there", tt.name, u.s.tailBytes, size)
		}
	}
}

func TestSwitchedOffNothingChanges(t *testing.T) {
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	u.send(fromAlice(newID(), "", text("x")))
	if u.s.LogSeq != 1 || u.s.LastSeq() != 1 || u.s.Room() != 0 {
		t.Errorf("%d numbers saved, %d used", u.s.LogSeq, u.s.LastSeq())
	}
	for _, r := range u.last.Puts {
		if r.Kind == KindTask && r.TTL != 0 {
			t.Error("tasks have an end")
		}
	}
	done := map[string]bool{u.s.Tasks()[0].Key: true}
	if w := u.s.PlanPlain(nil, acked(bobPhone, 1), done); !w.Empty() || u.s.Unsaved(acked(bobPhone, 1)) {
		t.Errorf("a plain write: %+v", w)
	}
}

func TestATaskWithoutANumberIsNeverFinished(t *testing.T) {
	u := newSplitUser(t)
	u.send(fromAlice(newID(), "", text("x")))
	var copied *chatv1.TaskRow
	for _, task := range u.s.Tasks() {
		if workOf(task.TaskRow) == WorkCopy {
			copied = task.TaskRow
		}
	}
	tasks := map[string]*chatv1.TaskRow{"no number": copied}
	s := NewState(u.s.owner, u.s.limits, u.s.Static, Loaded{Devices: u.s.devices, Tasks: tasks}, u.now)
	s.AddPlain(PlainRows{Finished: map[Work]int64{WorkCopy: 100}}, u.now)
	if s.TaskCount() != 1 {
		t.Error("a task was lost")
	}
}
