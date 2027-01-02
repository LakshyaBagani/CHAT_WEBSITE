package userlog_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// TestJournalWorlds plays one user whose masters are replaced while they write.
// Writes fail, or land long after a new master has loaded the log. Whatever
// happens: each confirmed message comes to each device once and in order, a tick
// says nothing about a message that no device has, and in the end every message has
// its tick and no text is left in the database.
func TestJournalWorlds(t *testing.T) {
	t.Parallel()
	seeds := uint64(500)
	if testing.Short() {
		seeds = 200
	}
	seen := map[string]int{}
	for seed := range seeds {
		w := newWorld(t, seed)
		for range 200 {
			w.step()
		}
		w.end()
		for what, n := range w.seen {
			seen[what] += n
		}
	}
	for _, what := range []string{"settled", "burnt", "taken along", "late plain write", "late batch", "new master", "same master again",
		"slave's copy", "stray read", "old master writes", "repeat", "out of order", "deleted", "tick", "unsure", "facts at the end", "on one replica"} {
		if seen[what] == 0 {
			t.Errorf("never happened: %s", what)
		}
	}
	t.Log(seen)
}

// source is where messages come from: someone's messages in one chat, in order.
type source struct {
	name    string // sender
	device  string
	chat    *commonv1.ChatRef
	heavy   bool // sent to this log first
	sent    []*chatv1.Message
	saved   int // so many are confirmed
	ticked  int // the position of the last double tick
	expects int // so many were confirmed when the last tick came
}

// screen is a device with what it has.
type screen struct {
	id     userlog.DeviceID
	cursor int64
	got    []string
	conn   *master
}

type master struct {
	epoch int64
	s     *userlog.State
	acks  userlog.Acks
	open  *openWrite
	fresh bool // the next change must be a batch: an earlier one had no answer
}

type openWrite struct {
	b    *userlog.Batch
	w    userlog.PlainWrite
	jobs []job
	at   time.Time
	err  error
}

type job struct {
	from  *source // nil: ticks for this user, or a read
	index int
	read  *userlog.Read
}

type world struct {
	t    *testing.T
	seed uint64
	rnd  *rand.Rand
	now  time.Time
	// Two replicas. A write without an answer can be on the first one only. Then some
	// reads find it, and others do not. half has these writes.
	stores  [2]*storetest.Memory
	half    []userlog.PlainWrite
	owner   userlog.UserID
	limits  userlog.Limits
	epoch   int64
	masters []*master // the last one is the newest
	slave   *userlog.State
	sources []*source
	screens []*screen
	late    []func()
	fate    string // of the next write
	seen    map[string]int
	story   []string
	calm    bool
}

func newWorld(t *testing.T, seed uint64) *world {
	w := &world{t: t, seed: seed, rnd: rand.New(rand.NewPCG(seed, 7)), now: time.UnixMilli(1_800_000_000_000), seen: map[string]int{},
		owner: userlog.UserID(uuid.New()), limits: userlog.Limits{MaxTasks: 40, PushWait: 5 * time.Second,
			Split: userlog.Split{Read: true, Receipts: true, Tasks: true, Progress: true, Journal: true},
			Fixes: userlog.Fixes{TickIDs: true, LinkedWebsite: true, CopyOrder: true, ConfirmSkips: true}}}
	for i := range w.stores {
		w.stores[i] = storetest.NewMemory(func() time.Time { return w.now })
		w.stores[i].Around = func(operation string, do func() error) error { return w.around(i, operation, do) }
	}
	group := userlog.Group(uuid.NewString())
	for i, kind := range []string{"direct", "copy", "copy", "own"} {
		s := &source{name: uuid.NewString(), device: uuid.NewString(), chat: group, heavy: kind == "direct"}
		if kind == "direct" {
			s.chat = userlog.Direct(s.name)
		}
		if kind == "own" {
			s.name, s.chat = w.owner.String(), userlog.Direct(uuid.NewString())
		}
		_ = i
		w.sources = append(w.sources, s)
	}
	w.screens = []*screen{{id: userlog.DeviceID(uuid.New())}, {id: userlog.DeviceID(uuid.New())}}
	w.sources[3].device = uuid.NewString()
	m := w.load(1)
	b := m.s.NewBatch(w.now)
	for i, d := range w.screens {
		if err := m.s.PlanRegister(b, d.id.String(), commonv1.DeviceKind(1+i), ""); err != nil {
			t.Fatal(err)
		}
	}
	b.Seal()
	w.batch(m, b, "")
	return w
}

func (w *world) around(replica int, operation string, do func() error) error {
	if operation != "write" && operation != "write_plain" {
		return do()
	}
	switch w.fate {
	case "lost":
		return actor.ErrUnknown
	case "late":
		if replica == 0 {
			w.late = append(w.late, func() { _ = do(); w.see("late " + operation) })
		} else {
			first := w.late[len(w.late)-1]
			w.late[len(w.late)-1] = func() { first(); _ = do() }
		}
		return actor.ErrUnknown
	case "one replica":
		if replica == 0 {
			_ = do()
		}
		return actor.ErrUnknown
	case "no answer":
		_ = do()
		return actor.ErrUnknown
	}
	return do()
}

// writePlain and write save on both replicas, as w.fate says.
func (w *world) writePlain(p userlog.PlainWrite) error {
	if w.fate == "one replica" {
		w.half = append(w.half, p)
		w.see("on one replica")
	}
	return errors.Join(w.stores[0].WritePlain(context.Background(), w.owner, p), w.stores[1].WritePlain(context.Background(), w.owner, p))
}

func (w *world) write(epoch int64, b *userlog.Batch) error {
	return errors.Join(w.stores[0].Write(context.Background(), w.owner, epoch, b), w.stores[1].Write(context.Background(), w.owner, epoch, b))
}

func (w *world) claim(epoch int64) userlog.Claimed {
	o := actor.ClaimOptions{Reserve: 1000}
	_, err := w.stores[1].Claim(context.Background(), w.owner, epoch, o)
	w.must(err)
	c, err := w.stores[0].Claim(context.Background(), w.owner, epoch, o)
	w.must(err)
	return c
}

// read returns the replica that answers a read. What a read finds on the first one
// only, the store copies to the other one before it answers. So whoever reads the same
// again finds it too. part returns what the read has looked at.
func (w *world) read(part func(userlog.PlainWrite) userlog.PlainWrite) *storetest.Memory {
	if w.rnd.IntN(2) == 1 {
		return w.stores[1]
	}
	for _, p := range w.half {
		w.fate = ""
		w.must(w.stores[1].WritePlain(context.Background(), w.owner, part(p)))
	}
	return w.stores[0]
}

func entriesOf(p userlog.PlainWrite) userlog.PlainWrite {
	return userlog.PlainWrite{Entries: p.Entries, Burnt: p.Burnt, DeleteEntriesTo: p.DeleteEntriesTo}
}

func logOf(p userlog.PlainWrite) userlog.PlainWrite {
	return userlog.PlainWrite{DeleteMessagesTo: p.DeleteMessagesTo, DeleteLogTasksTo: p.DeleteLogTasksTo}
}

func idsOf(ids []string) func(userlog.PlainWrite) userlog.PlainWrite {
	return func(p userlog.PlainWrite) userlog.PlainWrite {
		return userlog.PlainWrite{IDs: slices.DeleteFunc(slices.Clone(p.IDs), func(r userlog.IDRow) bool { return !slices.Contains(ids, r.ID) })}
	}
}

// loadPlain reads each table for itself, the numbers first.
func (w *world) loadPlain() (rows userlog.PlainRows) {
	get := func(part func(userlog.PlainWrite) userlog.PlainWrite) userlog.PlainRows {
		rows, err := w.read(part).LoadPlain(context.Background(), w.owner)
		w.must(err)
		return rows
	}
	rows.Finished = get(func(p userlog.PlainWrite) userlog.PlainWrite { return userlog.PlainWrite{Finished: p.Finished} }).Finished
	entries := get(entriesOf)
	rows.Entries, rows.EntriesFrom = entries.Entries, entries.EntriesFrom
	rows.Tasks = get(func(p userlog.PlainWrite) userlog.PlainWrite {
		return userlog.PlainWrite{Tasks: p.Tasks, DeleteTasksTo: p.DeleteTasksTo}
	}).Tasks
	rows.Confirmed = get(func(p userlog.PlainWrite) userlog.PlainWrite { return userlog.PlainWrite{Confirmed: p.Confirmed} }).Confirmed
	return rows
}

func (w *world) see(what string) {
	what = strings.ReplaceAll(what, "late write_plain", "late plain write")
	what = strings.ReplaceAll(what, "late write", "late batch")
	w.seen[what]++
	w.story = append(w.story, what)
}

func (w *world) note(format string, a ...any) { w.story = append(w.story, fmt.Sprintf(format, a...)) }

func (w *world) fail(format string, a ...any) {
	w.t.Helper()
	w.t.Fatalf("seed %d: %s\n%s", w.seed, fmt.Sprintf(format, a...), strings.Join(w.story[max(0, len(w.story)-140):], "\n"))
}

func (w *world) must(err error) {
	w.t.Helper()
	if err != nil {
		w.fail("%v", err)
	}
}

// load makes a master with this number, or gives the newest one its state again.
func (w *world) load(epoch int64) *master {
	ctx := context.Background()
	since := w.now
	c := w.claim(epoch)
	var s *userlog.State
	if w.slave != nil && w.slave.Rev == c.Rev && w.rnd.IntN(2) == 0 {
		s = applyUpdate(w.t, nil, w.slave.Snapshot(w.now), w.owner, w.limits, w.now)
		s.Static = c.Static
		w.see("slave's copy")
	} else {
		l, err := w.read(logOf).Load(ctx, w.owner)
		w.must(err)
		s = userlog.NewState(w.owner, w.limits, c.Static, l, w.now)
	}
	rows := w.loadPlain()
	var missing []*chatv1.LogEntry
	if after, upTo := s.MissingRows(rows); after < upTo {
		var err error
		missing, err = w.read(logOf).Messages(ctx, w.owner, after, upTo, 10000)
		w.must(err)
	}
	s.AddJournal(rows, c.LastSeq, missing, since, w.now)
	for _, e := range rows.Entries {
		if s.InGap(e.Entry.Seq) {
			w.see("stray read")
		}
		w.note("  row %v, stray %v", w.names([]*chatv1.LogEntry{e.Entry}), s.InGap(e.Entry.Seq))
	}
	m := &master{epoch: epoch, s: s, acks: userlog.Acks{}, fresh: s.Unsure()}
	if m.fresh {
		w.see("unsure")
	}
	w.note("load %d: settled %d, last %d", epoch, s.Settled(), c.LastSeq)
	w.slave = applyUpdate(w.t, nil, s.Snapshot(w.now), w.owner, w.limits, w.now)
	if n := len(w.masters); n > 0 && w.masters[n-1].epoch == epoch {
		w.masters[n-1] = m
	} else {
		w.masters = append(w.masters, m)
	}
	return m
}

func (w *world) newest() *master { return w.masters[len(w.masters)-1] }

func (w *world) step() {
	w.now = w.now.Add(time.Duration(w.rnd.IntN(4000)) * time.Millisecond)
	if w.rnd.IntN(40) == 0 {
		w.now = w.now.Add(2 * time.Minute)
	}
	m := w.newest()
	if w.rnd.IntN(6) == 0 {
		m = w.masters[w.rnd.IntN(len(w.masters))]
	}
	switch w.rnd.IntN(12) {
	case 0:
		s := w.sources[w.rnd.IntN(len(w.sources))]
		w.compose(s)
	case 1, 2, 3:
		w.plain(m)
	case 4, 5:
		w.finishPlain(m)
	case 6:
		w.send(m)
	case 7, 8:
		w.show(m)
	case 9:
		w.work(m)
	case 10:
		if len(w.late) > 0 {
			i := w.rnd.IntN(len(w.late))
			do := w.late[i]
			w.late = slices.Delete(w.late, i, i+1)
			do()
		}
	case 11:
		switch w.rnd.IntN(12) {
		case 0:
			w.epoch = w.newest().epoch + 1
			w.load(w.epoch)
			w.see("new master")
		case 1:
			w.again(w.newest())
		case 2, 3:
			w.stop(m)
		}
	}
}

// stop ends the actor of a master, perhaps of an old one, which saves what is true
// whoever writes it.
func (w *world) stop(m *master) {
	if m.open != nil {
		if m.open.err == nil {
			m.s.FactsSaved(m.open.w)
		}
		m.s.Burn(m.open.w)
		m.open = nil
	}
	w.fate = []string{"", "lost", "late", "one replica"}[w.rnd.IntN(4)]
	facts := m.s.FactsWrite(m.acks)
	w.note("%d stops: %+v", m.epoch, facts)
	_ = w.writePlain(facts)
	w.fate = ""
	w.see("facts at the end")
	if m == w.newest() {
		w.load(m.epoch) // the same server needs him again
	} else {
		w.masters = slices.DeleteFunc(w.masters, func(x *master) bool { return x == m })
	}
}

// again is a new actor of the same server.
func (w *world) again(m *master) *master {
	n := w.load(m.epoch)
	n.fresh = true
	w.see("same master again")
	return n
}

// compose makes a message, which nobody has saved yet if it is a direct one.
func (w *world) compose(s *source) {
	prev := ""
	if n := len(s.sent); n > 0 {
		if prev = s.sent[n-1].MessageId; s.heavy && s.saved < n {
			return // the phone waits
		}
	}
	m := &chatv1.Message{MessageId: uuid.NewString(), Chat: s.chat, SenderId: s.name, SenderDeviceId: s.device, PrevId: prev,
		SavedAtMs: w.now.UnixMilli() + int64(len(s.sent)), Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "t"}}}}
	s.sent = append(s.sent, m)
}

// waiting returns copies that this log must get. Some are repeated although they
// were confirmed: the answer can get lost.
func (w *world) waiting() (jobs []job) {
	for _, s := range w.sources {
		if s.heavy {
			continue
		}
		from := s.saved
		if from > 0 && w.rnd.IntN(4) == 0 {
			from = w.rnd.IntN(from)
			w.see("repeat")
		}
		if w.rnd.IntN(8) == 0 {
			from++ // too early
		}
		for i := from; i < len(s.sent) && i < from+1+w.rnd.IntN(3); i++ {
			jobs = append(jobs, job{from: s, index: i})
		}
	}
	if w.rnd.IntN(5) == 0 {
		jobs = append(jobs, job{})
	}
	if s := w.sources[1]; w.rnd.IntN(6) == 0 && w.has(0, s) > 0 {
		last := s.sent[w.has(0, s)-1]
		jobs = append(jobs, job{read: &userlog.Read{Device: w.screens[0].id.String(), Chat: s.chat,
			UpTo: []*chatv1.ReadUpTo{{SenderId: s.name, UpTo: &commonv1.Position{SavedAtMs: last.SavedAtMs, MessageId: last.MessageId}}}}})
	}
	return jobs
}

// has returns how many messages of a source a device has.
func (w *world) has(device int, s *source) (n int) {
	for n < len(s.sent) && slices.Contains(w.screens[device].got, s.sent[n].MessageId) {
		n++
	}
	return n
}

func (j job) entry() (*chatv1.LogEntry, string) {
	if j.from == nil {
		return ticks(), ""
	}
	m, after := j.from.sent[j.index], ""
	if j.index > 0 {
		after = j.from.sent[j.index-1].MessageId
	}
	return &chatv1.LogEntry{EntryId: m.MessageId, Body: &chatv1.LogEntry_Message{Message: m}}, after
}

// plan returns the jobs that need the write.
func (w *world) plan(m *master, b *userlog.Batch, jobs []job) (wait []job) {
	for _, j := range jobs {
		if j.read != nil {
			w.must(m.s.PlanRead(b, *j.read))
			wait = append(wait, j)
			continue
		}
		e, after := j.entry()
		if ids := m.s.UnknownIDs(e, after); len(ids) > 0 {
			found, err := w.read(idsOf(ids)).IDs(context.Background(), w.owner, ids)
			w.must(err)
			m.s.RememberIDs(ids, found)
		}
		switch err := m.s.PlanAfter(b, e, after, nil); {
		case errors.Is(err, userlog.ErrOutOfOrder):
			w.see("out of order")
			w.note("%d: %s after %s is out of order", m.epoch, e.EntryId[:4], after)
		case errors.Is(err, userlog.ErrBusy):
		case err != nil:
			w.fail("%v", err)
		default:
			wait = append(wait, j)
			if j.from != nil {
				w.note("%d: %v is planned or known", m.epoch, w.names([]*chatv1.LogEntry{e}))
			}
		}
	}
	return wait
}

func (w *world) plain(m *master) {
	if m.open != nil || m.fresh {
		return
	}
	jobs := w.waiting()
	if w.calm {
		jobs = slices.DeleteFunc(jobs, func(j job) bool { return j.from == nil })
	}
	b := m.s.NewPlain(w.now)
	jobs = w.plan(m, b, jobs)
	if !b.Fits() {
		w.fail("no seqs left")
	}
	acks := maps.Clone(m.acks)
	write := m.s.JournalWrite(b, acks)
	m.open = &openWrite{b: b, w: write, jobs: jobs, at: w.now}
	if !w.calm {
		w.fate = []string{"", "", "", "", "", "lost", "late", "no answer", "one replica"}[w.rnd.IntN(9)]
	}
	fate := w.fate
	if !write.Empty() {
		m.open.err = w.writePlain(write)
		if m != w.newest() {
			w.see("old master writes")
		}
	}
	w.fate = ""
	w.note("%d: plain write of %v, %d jobs, ids %d, finished %v, burnt %v, deletes %d %d %q %q: %q", m.epoch, w.names(write.Entries), len(jobs),
		len(write.IDs), write.Finished, write.Burnt, write.DeleteEntriesTo, write.DeleteMessagesTo, write.DeleteTasksTo, write.DeleteLogTasksTo, fate)
}

// names tells which entries these are: seq<prev:source.index.
func (w *world) names(entries []*chatv1.LogEntry) (list []string) {
	for _, e := range entries {
		text := fmt.Sprintf("%d<%d", e.Seq, e.GetPrevSeq())
		for n, s := range w.sources {
			if i := slices.IndexFunc(s.sent, func(m *chatv1.Message) bool { return m.MessageId == e.EntryId }); i >= 0 {
				text += fmt.Sprintf(":%d.%d", n, i)
			}
		}
		list = append(list, text)
	}
	return list
}

// finishPlain brings the result of a plain write, and that of the look that follows.
func (w *world) finishPlain(m *master) {
	o := m.open
	if o == nil {
		return
	}
	m.open = nil
	if o.err != nil {
		m.s.Burn(o.w)
		w.see("burnt")
		return
	}
	m.s.FactsSaved(o.w)
	w.ticks(m)
	switch {
	case m != w.newest(): // the look says that there is another master
		m.s.Burn(o.w)
		w.masters = slices.DeleteFunc(w.masters, func(x *master) bool { return x == m })
		w.note("%d has seen that it was replaced", m.epoch)
	case !w.calm && w.rnd.IntN(8) == 0:
		m.s.Burn(o.w)
		w.see("burnt")
	default:
		m.s.Settle(o.b, o.w, o.at)
		m.s.Prove()
		if o.w.DeleteEntriesTo > 0 || o.w.DeleteMessagesTo > 0 {
			w.see("deleted")
		}
		w.answer(o.jobs)
		w.see("settled")
	}
}

func (w *world) answer(jobs []job) {
	for _, j := range jobs {
		if j.from != nil {
			j.from.saved = max(j.from.saved, j.index+1)
		}
	}
}

// send saves a direct message with a batch, which takes an open plain write along.
func (w *world) send(m *master) {
	s := w.sources[0]
	if !m.fresh && (s.saved == len(s.sent) && w.rnd.IntN(3) > 0) {
		return
	}
	b := m.s.NewBatch(w.now)
	b.Need()
	var saved bool
	if s.saved < len(s.sent) {
		id, prev := s.sent[s.saved].MessageId, s.sent[s.saved].PrevId
		for {
			resp, err := m.s.PlanSend(b, userlog.Send{Chat: s.chat, SendRequest: &chatv1.SendRequest{
				Sender: &chatv1.Sender{UserId: s.name, DeviceId: s.device}, MessageId: id, PrevId: prev, Content: s.sent[s.saved].Content}})
			var need *userlog.NeedError
			if errors.As(err, &need) {
				row, err := w.read(logOf).Row(context.Background(), w.owner, need.Key)
				w.must(err)
				m.s.Remember(need.Key, row)
				continue
			}
			if errors.Is(err, userlog.ErrBusy) {
				break
			}
			w.must(err)
			if saved = resp.SavedAtMs > 0; !saved {
				if m == w.newest() && !m.fresh {
					w.fail("a message was refused: %v", resp)
				}
				return
			}
			s.sent[s.saved].SavedAtMs = resp.SavedAtMs
			break
		}
	}
	var jobs []job
	if m.open != nil {
		jobs = w.plan(m, b, m.open.jobs)
	}
	b.Seal()
	fate := ""
	if !w.calm {
		fate = []string{"", "", "", "", "", "lost", "late", "no answer"}[w.rnd.IntN(8)]
	}
	if !w.batch(m, b, fate) {
		return
	}
	if saved {
		s.saved++
	}
	w.answer(jobs)
	if m.open != nil {
		w.see("taken along")
		o := m.open
		m.open = nil
		if o.err == nil && w.rnd.IntN(2) == 0 {
			m.s.FactsSaved(o.w)
			w.ticks(m)
		}
		m.s.Burn(o.w)
	}
}

func (w *world) batch(m *master, b *userlog.Batch, fate string) bool {
	w.fate = fate
	err := w.write(m.epoch, b)
	w.fate = ""
	w.note("%d: batch up to %d, deletes %d: %q %v", m.epoch, b.Static.LogSeq, b.DeleteMessagesUpTo, fate, err)
	switch {
	case err == nil:
		m.s.Apply(b)
		m.fresh = false
		w.slave = applyUpdate(w.t, w.slave, b, w.owner, w.limits, w.now)
		return true
	case m != w.newest():
		w.masters = slices.DeleteFunc(w.masters, func(x *master) bool { return x == m })
	default:
		w.again(m)
	}
	return false
}

// show lets a device get entries from a master and confirm them.
func (w *world) show(m *master) {
	d := w.screens[w.rnd.IntN(len(w.screens))]
	entries := m.s.Entries(d.cursor, 1+w.rnd.IntN(8), 1<<20, w.now)
	for _, e := range entries {
		if e.PrevSeq != nil {
			w.fail("a device gets prev_seq")
		}
		d.cursor = e.Seq
		if e.GetMessage() == nil {
			continue
		}
		if slices.Contains(d.got, e.EntryId) {
			w.fail("a device gets %s twice, now as %d", e.EntryId, e.Seq)
		}
		d.got = append(d.got, e.EntryId)
	}
	m.acks[d.id] = d.cursor // also what it got from another master
	w.note("%d: device has %d", m.epoch, d.cursor)
	for _, s := range w.sources {
		last := -1
		for _, id := range d.got {
			i := slices.IndexFunc(s.sent, func(m *chatv1.Message) bool { return m.MessageId == id })
			if i >= 0 && i != last+1 {
				w.fail("message %d came after %d", i, last)
			}
			last = max(last, i)
		}
	}
}

// ticks makes double ticks for what is confirmed.
func (w *world) ticks(m *master) {
	if after, upTo, readUpTo := m.s.TicksDue(); after < upTo {
		if !m.s.MakeTicks(upTo, readUpTo, w.page(m, after, readUpTo), w.now) {
			w.fail("ticks for (%d, %d] were not made", after, upTo)
		}
	}
}

func (w *world) page(m *master, after, upTo int64) userlog.Ticks {
	older := userlog.Ticks{}
	if after >= upTo {
		return older
	}
	page, err := w.read(logOf).Messages(context.Background(), w.owner, after, upTo, 10000)
	w.must(err)
	more, err := w.read(entriesOf).Entries(context.Background(), w.owner, after, upTo, 10000)
	w.must(err)
	for _, e := range append(page, more...) {
		if !m.s.InGap(e.Seq) {
			older.Add(w.owner, e)
		}
	}
	return older
}

// work finishes some tasks.
func (w *world) work(m *master) {
	for _, task := range m.s.Tasks() {
		if w.calm || w.rnd.IntN(3) == 0 {
			w.tell(task)
			m.s.Finish(task.Key)
			if m.s.HasTask(task.Key) {
				w.fail("a task is not finished")
			}
		}
	}
}

// tell checks a tick that its sender gets.
func (w *world) tell(task userlog.Task) {
	for _, r := range task.GetReceipts().GetReceipts() {
		if r.Kind != chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED {
			continue
		}
		w.see("tick")
		for _, s := range w.sources {
			i := slices.IndexFunc(s.sent, func(m *chatv1.Message) bool { return m.MessageId == r.UpTo.MessageId })
			if i < 0 {
				continue
			}
			if had := max(w.has(0, s), w.has(1, s)); had <= i {
				w.fail("a tick says that message %d was delivered, but devices have %d", i, had)
			}
			s.ticked = max(s.ticked, i+1)
		}
	}
}

// end lets everything come to rest and looks at what is left.
func (w *world) end() {
	w.calm = true
	for _, do := range w.late {
		do()
	}
	w.late = nil
	m := w.load(w.newest().epoch + 1)
	for _, s := range w.sources[1:] {
		w.compose(s)
	}
	for range 400 {
		w.now = w.now.Add(time.Second)
		w.plain(m)
		w.finishPlain(m)
		w.send(m)
		m = w.newest()
		w.show(m)
		w.work(m)
		w.ticks(m)
		if m.s.WantsProof() {
			m.s.Prove()
		}
	}
	for i := range w.screens {
		for _, s := range w.sources {
			if n := w.has(i, s); n != len(s.sent) || s.saved != n {
				w.fail("device %d has %d messages of %d, %d confirmed", i, n, len(s.sent), s.saved)
			}
			if s.name != w.owner.String() && s.ticked != len(s.sent) {
				w.fail("ticks for %d messages of %d", s.ticked, len(s.sent))
			}
		}
	}
	if !m.s.AtRest(m.acks) {
		w.fail("no rest: %d tasks, due %+v", m.s.TaskCount(), m.s.JournalWrite(nil, m.acks))
	}
	for i, store := range w.stores {
		log, err := store.Load(context.Background(), w.owner)
		w.must(err)
		rows, err := store.LoadPlain(context.Background(), w.owner)
		w.must(err)
		if n := len(log.Messages) + len(log.Tasks) + len(rows.Entries) + len(rows.Tasks); n > 0 {
			w.fail("left on replica %d: %d messages, %d tasks, %d entries, %d plain tasks", i, len(log.Messages), len(log.Tasks), len(rows.Entries), len(rows.Tasks))
		}
	}
}
