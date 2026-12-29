package userlog

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

func tickTask(id string) Task {
	return Task{Report: true, TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{
		Receipts: &chatv1.ReceiptBatch{Meta: &commonv1.EventMeta{EventId: id}, ToUserId: alice},
	}}}
}

func TestRoundsOfTicks(t *testing.T) {
	r := newTickRounds(10)
	check := func(when string, made, told int64, ids ...string) {
		t.Helper()
		var open []string
		size := 0
		for _, task := range r.open() {
			open = append(open, task.GetReceipts().Meta.EventId)
			size += proto.Size(task.TaskRow) + rowOverhead
		}
		if r.madeTo() != made || r.toldTo() != told || !slices.Equal(open, ids) || r.count() != len(ids) || r.bytes() != size {
			t.Errorf("%s: made to %d, told to %d, open %v, %d tasks, %d bytes; want %d, %d, %v, %d bytes",
				when, r.madeTo(), r.toldTo(), open, r.count(), r.bytes(), made, told, ids, size)
		}
	}
	key := func(id string) string {
		for _, task := range r.open() {
			if task.GetReceipts().Meta.EventId == id {
				return task.Key
			}
		}
		t.Fatalf("%s is not open", id)
		return ""
	}
	finish := func(id string) {
		t.Helper()
		k := key(id)
		if !r.finish(k) || r.finish(k) {
			t.Errorf("%s must end exactly once", id)
		}
	}

	check("new", 10, 10)
	r.add(15, nil)
	check("nobody needs a tick", 15, 15)
	r.add(15, []Task{tickTask("x")})
	r.add(12, []Task{tickTask("x")})
	check("nothing new", 15, 15)

	r.add(20, []Task{tickTask("b"), tickTask("a")})
	r.add(25, nil)
	r.add(300, []Task{tickTask("c")})
	r.add(301, nil)
	check("two rounds", 301, 15, "a", "b", "c")
	if !slices.IsSortedFunc(r.open(), func(a, b Task) int { return strings.Compare(a.Key, b.Key) }) || r.open()[0].Key <= taskKey(1<<62, 99) {
		t.Error("the keys are not in order after those of saved tasks")
	}
	if r.finish("") || r.finish(taskKey(20, 0)) || r.finish("~"+SeqKey(20)+":c") {
		t.Error("a task that is not open was finished")
	}
	finish("c")
	check("a later round is over", 301, 15, "a", "b")
	finish("a")
	check("half of the first one", 301, 15, "b")
	r.add(310, []Task{tickTask("d")})
	finish("b")
	check("told up to the round that is open", 310, 301, "d")
	finish("d")
	check("all", 310, 310)
}

func TestTooManyRoundsOfTicks(t *testing.T) {
	r := newTickRounds(0)
	for i := range int64(maxRounds) {
		if r.full() {
			t.Fatalf("full after %d rounds", i)
		}
		r.add(2*i+1, []Task{tickTask("a")})
		r.add(2*i+2, nil) // is over at once and takes no place
	}
	if !r.full() || r.toldTo() != 0 {
		t.Errorf("full: %v, told to %d", r.full(), r.toldTo())
	}
	r.finish(r.open()[5].Key) // any one makes room
	if r.full() || r.toldTo() != 0 {
		t.Errorf("full: %v, told to %d", r.full(), r.toldTo())
	}
}

// putReal adds a settled entry, as core does.
func (u *user) putReal(e *chatv1.LogEntry) {
	u.s.appendTail(newTailItem(e, u.now.Add(messageTTL), u.now))
}

func messageFrom(sender string, chat *commonv1.ChatRef, seq, at int64, c *chatv1.Content) *chatv1.LogEntry {
	id := newID()
	return &chatv1.LogEntry{Seq: seq, EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: id, SenderId: sender, Chat: chat, SavedAtMs: at, Content: c,
	}}}
}

func TestWhichTicksAreDue(t *testing.T) {
	for name, tt := range map[string]struct {
		told, tailFrom, delivered int64
		deleted, full             bool
		after, upTo, readUpTo     int64
	}{
		"nothing":             {told: 5, delivered: 5, after: 5, upTo: 5, readUpTo: 5},
		"told more than that": {told: 9, delivered: 5, after: 9, upTo: 9, readUpTo: 9},
		"from memory":         {told: 5, tailFrom: 3, delivered: 8, after: 5, upTo: 8, readUpTo: 5},
		"the older ones":      {told: 5, tailFrom: 7, delivered: 8, after: 5, upTo: 8, readUpTo: 7},
		"all are read":        {told: 5, tailFrom: 20, delivered: 8, after: 5, upTo: 8, readUpTo: 8},
		"account deleted":     {told: 5, delivered: 8, deleted: true, after: 5, upTo: 5, readUpTo: 5},
		"too many rounds":     {told: 5, delivered: 1000, full: true, after: 5 + maxRounds, upTo: 5 + maxRounds, readUpTo: 5 + maxRounds},
	} {
		t.Run(name, func(t *testing.T) {
			u := newUser(t, bob)
			u.s.Deleted, u.s.tailFrom, u.s.journal.rounds = tt.deleted, tt.tailFrom, newTickRounds(tt.told)
			for i := range int64(maxRounds) {
				if tt.full {
					u.s.journal.rounds.add(tt.told+i+1, []Task{tickTask("a")})
				}
			}
			after, upTo, readUpTo := u.s.ticksDue(tt.delivered)
			if after != tt.after || upTo != tt.upTo || readUpTo != tt.readUpTo {
				t.Errorf("(%d, %d], read up to %d; want (%d, %d], %d", after, upTo, readUpTo, tt.after, tt.upTo, tt.readUpTo)
			}
		})
	}
}

// The ticks are those that an ack in a batch makes, also for a blocked sender.
func TestTicksAreTheSameAsInABatch(t *testing.T) {
	st := newStory(t, Fixes{BlockedTicks: true}, Split{})
	st.write(alicePhone, text("one"), false)
	st.write(alicePhone, text("two"), true)
	st.write(alicePhone, text("three"), true)
	st.write(alicePhone, text("four"), false)
	st.sendNew(carol, "")
	if resp := st.send(toTeam(newID(), "", text("team"))); resp.Result != saved {
		t.Fatal(resp)
	}
	st.write(alicePhone, text("later"), false)

	upTo := st.highest - 1
	st.s.journal.rounds = newTickRounds(0)
	if !st.s.MakeTicks(upTo, 0, nil, st.now) {
		t.Fatal("no ticks were made")
	}
	made := st.s.journal.rounds.open()
	st.ack(bobPhone, upTo)
	want := map[string]*chatv1.ReceiptBatch{}
	for _, task := range st.s.Tasks() {
		if r := task.GetReceipts(); r != nil {
			want[r.ToUserId] = r
		}
	}
	if len(made) != 2 || len(want) != 2 {
		t.Fatalf("%d tasks, and %d in a batch; want one for each sender", len(made), len(want))
	}
	blocked := false
	for _, task := range made {
		got := task.GetReceipts()
		if !task.Report || got.Meta.OccurredAtMs != st.now.UnixMilli() {
			t.Errorf("task %+v", task)
		}
		if !slices.EqualFunc(got.Receipts, want[got.ToUserId].GetReceipts(), func(a, b *chatv1.Receipt) bool { return proto.Equal(a, b) }) {
			t.Errorf("to %s: %v, want %v", got.ToUserId, got.Receipts, want[got.ToUserId])
		}
		for _, r := range got.Receipts {
			blocked = blocked || len(r.Except) > 0
		}
	}
	if !blocked {
		t.Error("no tick names the messages that he never gets")
	}
}

func TestTheIDOfTicksIsWhatTheySay(t *testing.T) {
	owner, other := must(ParseID[UserID](bob)), must(ParseID[UserID](carol))
	const delivered, read = chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED, chatv1.ReceiptKind_RECEIPT_KIND_READ
	receipt := func(chat *commonv1.ChatRef, at int64, id string, except ...*chatv1.TimeRange) *chatv1.Receipt {
		return &chatv1.Receipt{Chat: chat, FromUserId: bob, Kind: delivered, UpTo: &commonv1.Position{SavedAtMs: at, MessageId: id}, Except: except}
	}
	one := func(r ...*chatv1.Receipt) []*chatv1.Receipt { return r }
	first, second := &chatv1.TimeRange{FirstMs: 1, LastMs: 2}, &chatv1.TimeRange{FirstMs: 3, LastMs: 4}
	ids := map[string]string{
		"first":           tickID(owner, alice, delivered, one(receipt(Direct(bob), 5, "m"))),
		"owner":           tickID(other, alice, delivered, one(receipt(Direct(bob), 5, "m"))),
		"receiver":        tickID(owner, carol, delivered, one(receipt(Direct(bob), 5, "m"))),
		"kind":            tickID(owner, alice, read, one(receipt(Direct(bob), 5, "m"))),
		"kind of chat":    tickID(owner, alice, delivered, one(receipt(Group(bob), 5, "m"))),
		"chat":            tickID(owner, alice, delivered, one(receipt(Group(team), 5, "m"))),
		"time":            tickID(owner, alice, delivered, one(receipt(Direct(bob), 6, "m"))),
		"message":         tickID(owner, alice, delivered, one(receipt(Direct(bob), 5, "n"))),
		"exception":       tickID(owner, alice, delivered, one(receipt(Direct(bob), 5, "m", first))),
		"two exceptions":  tickID(owner, alice, delivered, one(receipt(Direct(bob), 5, "m", first, second))),
		"other exception": tickID(owner, alice, delivered, one(receipt(Direct(bob), 5, "m", second))),
		"two chats":       tickID(owner, alice, delivered, one(receipt(Direct(bob), 5, "m"), receipt(Group(team), 5, "m"))),
	}
	seen := map[string]string{}
	for name, id := range ids {
		if seen[id] != "" {
			t.Errorf("%q and %q have the same id", name, seen[id])
		}
		seen[id] = name
	}
	if tickID(owner, alice, delivered, one(receipt(Direct(bob), 5, "m"))) != ids["first"] {
		t.Error("the same ticks have another id")
	}
}

// While older entries are read, a long write can push others out of the memory.
func TestTicksOfEntriesThatLeaveTheMemory(t *testing.T) {
	u := newUser(t, bob)
	u.s.tailFrom = 1
	for seq, sender := range []string{2: alice, 3: carol} {
		if sender != "" {
			u.putReal(messageFrom(sender, Direct(sender), int64(seq), int64(seq), text("t")))
		}
	}
	_, upTo, readUpTo := u.s.ticksDue(3)
	if upTo != 3 || readUpTo != 1 {
		t.Fatalf("up to %d, read up to %d", upTo, readUpTo)
	}
	older := Ticks{}
	lost := u.s.tail[0].entry
	u.s.dropTail(1, 2)
	if u.s.MakeTicks(upTo, readUpTo, older, u.now) || u.s.journal.rounds.madeTo() != 0 {
		t.Fatal("alice's tick is lost")
	}
	if _, upTo, readUpTo = u.s.ticksDue(3); upTo != 3 || readUpTo != 2 {
		t.Fatalf("up to %d, read up to %d", upTo, readUpTo)
	}
	older.Add(u.s.owner, lost)
	if !u.s.MakeTicks(upTo, readUpTo, older, u.now) || u.s.journal.rounds.count() != 2 {
		t.Errorf("%d ticks, want 2", u.s.journal.rounds.count())
	}
	if u.s.MakeTicks(upTo, readUpTo, older, u.now) {
		t.Error("the same round was made twice")
	}
}

// ticksWorld is bob's log with what is saved, and what the senders were told.
type ticksWorld struct {
	t    *testing.T
	seed uint64
	rnd  *rand.Rand
	s    *State
	now  time.Time
	rows []*chatv1.LogEntry // without the rest of failed writes: the callers of MakeTicks leave that out
	seqs map[string]int64   // of all messages
	last int64

	delivered int64 // the highest saved cursor
	told      int64 // the saved number
	shown     map[tickKey]*commonv1.Position
	sent      []Task // on their way, also those of an actor that is gone

	fulls, again, restarts int // how often it happened
}

func (w *ticksWorld) write() {
	senders := []string{alice, carol, bob, alicePhone, aliceWeb}
	sender := senders[w.rnd.IntN(len(senders))]
	chat, at := Direct(sender), w.now.UnixMilli()
	if w.rnd.IntN(3) == 0 { // a copy can come late
		chat, at = Group(team), at-w.rnd.Int64N(5000)
	}
	c := text("t")
	if w.rnd.IntN(5) == 0 {
		c = react(newID())
	}
	if w.rnd.IntN(4) == 0 { // seqs that have no entry
		w.last += w.rnd.Int64N(4)
	}
	w.last++
	e := messageFrom(sender, chat, w.last, at, c)
	w.seqs[e.GetMessage().MessageId] = w.last
	w.rows = append(w.rows, e)
	w.s.appendTail(newTailItem(e, w.now.Add(messageTTL), w.now))
}

// restart loads what is saved. The memory gets only the newest entries.
func (w *ticksWorld) restart() {
	from := int64(0)
	if w.last > 0 && w.rnd.IntN(3) > 0 {
		from = w.rnd.Int64N(w.last + 1)
	}
	l := Loaded{MessagesFrom: from}
	for _, e := range w.rows {
		if e.Seq > from {
			l.Messages = append(l.Messages, Message{Entry: e, TTL: messageTTL})
		}
	}
	w.s = NewState(must(ParseID[UserID](bob)), Limits{MaxTasks: 1000}, Static{LogSeq: w.last}, l, w.now)
	w.s.journal.rounds = newTickRounds(w.told)
}

func (w *ticksWorld) ticksUpTo(after, upTo int64) Ticks {
	list := Ticks{}
	for _, e := range w.rows {
		if e.Seq > after && e.Seq <= upTo {
			list.Add(w.s.owner, e)
		}
	}
	return list
}

func (w *ticksWorld) round() {
	after, upTo, readUpTo := w.s.ticksDue(w.delivered)
	if after >= upTo {
		w.fulls += btoi(w.s.journal.rounds.full())
		return
	}
	older := w.ticksUpTo(after, readUpTo)
	for range w.rnd.IntN(3) { // meanwhile
		w.write()
	}
	if n := len(w.s.tail); n > 0 && w.rnd.IntN(4) == 0 {
		n = 1 + w.rnd.IntN(n)
		w.s.dropTail(n, w.s.tail[n-1].entry.Seq)
	}
	if !w.s.MakeTicks(upTo, readUpTo, older, w.now) {
		w.again++
	}
}

// tell brings a task to its sender and then its result to the actor.
func (w *ticksWorld) tell(task Task) {
	batch := task.GetReceipts()
	for _, r := range batch.Receipts {
		seq, known := w.seqs[r.UpTo.MessageId]
		if !known || seq > w.delivered {
			w.t.Fatalf("seed %d: a tick for %d, but devices have only %d", w.seed, seq, w.delivered)
		}
		key := tickKey{batch.ToUserId, r.Chat.Kind, r.Chat.Id}
		if key.kind == commonv1.ChatKind_CHAT_KIND_DIRECT {
			key.chat = batch.ToUserId
		}
		if old := w.shown[key]; old == nil || Later(r.UpTo, old) {
			w.shown[key] = r.UpTo
		}
	}
	w.s.journal.rounds.finish(task.Key)
}

// check compares what the senders were told with everything up to a seq.
func (w *ticksWorld) check(upTo int64) {
	for key, p := range w.ticksUpTo(0, upTo) {
		if shown := w.shown[key]; shown == nil || Later(p, shown) {
			w.t.Fatalf("seed %d: all are told up to %d, but %v was told %v and not %v", w.seed, upTo, key, shown, p)
		}
	}
}

func (w *ticksWorld) step() {
	w.now = w.now.Add(time.Duration(w.rnd.IntN(1000)) * time.Millisecond)
	switch n := w.rnd.IntN(20); {
	case n < 6:
		w.write()
	case n < 9: // the acks of any device are saved
		w.delivered += w.rnd.Int64N(min(10, w.last-w.delivered) + 1)
	case n < 14:
		w.round()
	case n < 16: // open tasks go out, also some that are on their way already
		w.sent = append(w.sent, w.s.journal.rounds.open()...)
		w.rnd.Shuffle(len(w.sent), func(i, j int) { w.sent[i], w.sent[j] = w.sent[j], w.sent[i] })
		if len(w.sent) > 200 {
			w.sent = w.sent[:200]
		}
	case n < 18:
		for range min(len(w.sent), w.rnd.IntN(4)) {
			task := w.sent[0]
			w.sent = w.sent[1:]
			if w.seed%4 > 0 || task.GetReceipts().ToUserId != alice { // sometimes she cannot be reached
				w.tell(task)
			}
		}
	case n < 19:
		w.told = w.s.journal.rounds.toldTo()
	default:
		if w.seed%4 > 0 || w.rnd.IntN(60) == 0 { // rarely, so that rounds can pile up
			w.restarts += btoi(w.told < w.delivered)
			w.restart()
		}
	}
	r := &w.s.journal.rounds
	if r.toldTo() < w.told || r.toldTo() > r.madeTo() || r.madeTo() > w.delivered {
		w.t.Fatalf("seed %d: saved %d, told %d, made %d, delivered %d", w.seed, w.told, r.toldTo(), r.madeTo(), w.delivered)
	}
	w.check(r.toldTo())
}

// A crash at any point tells every sender everything, and never more than what a
// device has.
func TestACrashTellsEverySenderEverything(t *testing.T) {
	t.Parallel()
	var fulls, again, restarts int
	for seed := range uint64(50) {
		w := &ticksWorld{t: t, seed: seed, rnd: rand.New(rand.NewPCG(seed, 5)), now: start,
			seqs: map[string]int64{}, shown: map[tickKey]*commonv1.Position{}}
		w.restart()
		steps := 600
		if seed%4 == 0 { // enough for too many rounds
			steps = 2500
		}
		for range steps {
			w.step()
		}
		w.restart() // the last crash; what is on its way is lost
		for range 1000 {
			w.round()
			for _, task := range w.s.journal.rounds.open() {
				w.tell(task)
			}
			if w.s.journal.rounds.toldTo() == w.delivered {
				break
			}
		}
		if told := w.s.journal.rounds.toldTo(); told != w.delivered {
			t.Fatalf("seed %d: told up to %d, want %d", seed, told, w.delivered)
		}
		want := w.ticksUpTo(0, w.delivered)
		if len(want) != len(w.shown) {
			t.Fatalf("seed %d: %d chats have ticks, want %d", seed, len(w.shown), len(want))
		}
		for key, p := range want {
			if !proto.Equal(p, w.shown[key]) {
				t.Fatalf("seed %d: %v was told %v, want %v", seed, key, w.shown[key], p)
			}
		}
		fulls, again, restarts = fulls+w.fulls, again+w.again, restarts+w.restarts
	}
	if fulls == 0 || again == 0 || restarts == 0 {
		t.Errorf("not everything happened: %d times too many rounds, %d times read again, %d crashes with ticks to tell", fulls, again, restarts)
	}
	t.Logf("%d times too many rounds, %d times read again, %d crashes with ticks to tell", fulls, again, restarts)
}

// After a new load in the same actor, the result of an old task ends only a task
// that says the same.
func TestALateResultOfATick(t *testing.T) {
	before, after := newTickRounds(0), newTickRounds(0)
	before.add(20, []Task{tickTask("a"), tickTask("b")})
	after.add(20, []Task{tickTask("b"), tickTask("c")})
	if after.finish(before.open()[0].Key) {
		t.Error("the result of a has ended another task")
	}
	if !after.finish(before.open()[1].Key) || after.count() != 1 {
		t.Error("b was told, but is still open")
	}
}
