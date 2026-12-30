package userlog

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

const room = "0192aaaa-0000-7000-8000-00000000000a" // a group

func TestStayedAt(t *testing.T) {
	t.Parallel()
	twice := []Stay{{JoinedVersion: 2, JoinedMs: 20_000, LeftVersion: 5, LeftMs: 50_000}, {JoinedVersion: 8, JoinedMs: 80_000}}
	for _, tt := range []struct {
		name        string
		stays       []Stay
		version, at int64
		want        bool
	}{
		{"before he joined", twice, 1, 19_000, false},
		{"as soon as he had joined, whatever the clock says", twice, 2, 1, true},
		{"he joined while it was saved", twice, 1, 20_000, true},
		{"the last one before he left, saved later", twice, 4, 51_000, true},
		{"after he left", twice, 5, 49_000, false},
		{"between two stays", twice, 7, 79_000, false},
		{"in the second one", twice, 9, 90_000, true},
		{"no version, before he left", twice, 0, 49_999, true},
		{"no version, after he left", twice, 0, 50_000, false},
		{"never a member", nil, 3, 30_000, false},
	} {
		if got := StayedAt(tt.stays, tt.version, tt.at); got != tt.want {
			t.Errorf("%s: %t", tt.name, got)
		}
	}
}

func TestExpired(t *testing.T) {
	t.Parallel()
	row := func(seq, prev int64) GroupRow {
		return GroupRow{Entry: &chatv1.LogEntry{Seq: seq, PrevSeq: proto.Int64(prev)}}
	}
	for _, tt := range []struct {
		after int64
		rows  []GroupRow
		want  bool
	}{
		{0, nil, false},
		{0, []GroupRow{row(1, 0), row(2, 1), row(1_005, 2)}, false}, // seqs were left out
		{4, []GroupRow{row(9, 6)}, true},
		{0, []GroupRow{row(1, 0), row(9, 6)}, true},
	} {
		if got := Expired(tt.after, tt.rows); got != tt.want {
			t.Errorf("after %d, %v: %t", tt.after, tt.rows, got)
		}
	}
}

// member is a user whose groups are read from their own logs.
type member struct {
	*user
	devices map[DeviceID]bool
	log     []GroupRow // of the group
}

func newMember(t *testing.T, devices ...string) *member {
	m := &member{user: newJournalUser(t, devices...), devices: map[DeviceID]bool{}}
	m.s.limits.Shared, m.s.limits.Fixes.ExpiredTicks = true, true
	for _, d := range append(devices, bobPhone) {
		m.devices[must(ParseID[DeviceID](d))] = true
	}
	m.s.StartGroup(room, 0)
	m.keep()
	return m
}

// post adds a message to the log of the group, without telling the member.
func (m *member) post(id, sender string) *chatv1.LogEntry {
	e := m.message(id, sender, "")
	e.GetMessage().Chat = Group(room)
	prev := int64(0)
	if n := len(m.log); n > 0 {
		prev = m.log[n-1].Entry.Seq
	}
	e.Seq, e.PrevSeq = prev+1, proto.Int64(prev)
	m.log = append(m.log, GroupRow{Entry: e, TTL: messageTTL})
	return e
}

func (m *member) offer(e *chatv1.LogEntry) {
	m.s.OfferGroup(room, e, &chatv1.LogPlace{Seq: e.Seq, PrevSeq: e.PrevSeq}, nil, m.now)
}

// keep saves the numbers that are due.
func (m *member) keep() map[string]int64 {
	w := m.s.FactsWrite(nil)
	m.s.FactsSaved(w)
	return w.Groups
}

// give returns the ids that a device gets, and the seq of the last one.
func (m *member) give(device string) (ids string, last int64) {
	m.t.Helper()
	if !m.s.GroupsReady() {
		m.t.Fatal("no seqs for messages of groups")
	}
	for _, e := range m.s.GiveGroups(must(ParseID[DeviceID](device)), 100, 1<<20, m.now) {
		if e.Seq <= last || e.Seq <= m.s.Settled() || e.PrevSeq != nil || e.GroupVersion != 0 {
			m.t.Errorf("entry %v after seq %d", e.LogEntry, last)
		}
		ids, last = ids+e.EntryId[len(e.EntryId)-1:], e.Seq
	}
	return ids, last
}

// read reads the pages that are due.
func (m *member) read() (pages int) {
	for range 10 {
		list, _ := m.s.GroupReads(m.devices, func(string) bool { return false }, m.now)
		if len(list) == 0 {
			return pages
		}
		p := list[room]
		pages++
		p.UpTo = p.After
		for _, r := range m.log {
			if r.Entry.Seq > p.After {
				p.Rows, p.UpTo = append(p.Rows, r), r.Entry.Seq
				p.Links = append(p.Links, GroupLink{r.Entry.Seq, r.Entry.GetPrevSeq()})
			}
		}
		p.Gone = Expired(p.After, p.Rows)
		m.s.GroupRead(room, p, m.now)
	}
	m.t.Fatal("it reads again and again")
	return 0
}

// again loads the user from what is saved.
func (m *member) again(numbers map[string]int64) {
	old := m.s
	m.s = NewState(old.owner, old.limits, Static{LogSeq: old.LogSeq + reserve}, Loaded{Devices: old.devices}, m.now)
	m.s.AddJournal(PlainRows{Groups: numbers}, old.LogSeq, nil, m.now, m.now)
	if m.s.GroupsReady() {
		m.t.Error("nobody knows what is below the next seq")
	}
	b := m.s.NewBatch(m.now)
	m.s.PlanFiller(b)
	b.Seal()
	m.s.Apply(b)
}

func msg(n string) string { return "0192bbbb-0000-7000-8000-00000000000" + n }

func (m *member) numbers() map[string]int64 { return maps.Clone(m.s.groups.lines[room].saved) }

// rows are the numbers as the table has them.
func (m *member) rows() map[string]int64 {
	saved := map[string]int64{}
	for name, n := range m.numbers() {
		saved[groupKey(name, room)] = n
	}
	return saved
}

func (m *member) ticks() (n int) {
	for _, task := range m.s.groups.tasks {
		if task.GetReceipts() != nil {
			n++
		}
	}
	return n
}

func TestAMessageOfAGroup(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	id := must(ParseID[DeviceID](bobPhone))
	m.offer(m.post(msg("1"), alice))
	m.offer(m.post(msg("2"), bob)) // his own one is in his own log
	m.offer(m.post(msg("3"), alice))
	if n := m.s.TaskCount(); n != 2 {
		t.Fatalf("%d notifications wait, want 2", n)
	}
	ids, last := m.give(bobPhone)
	if ids != "13" || m.read() != 0 {
		t.Fatalf("the phone gets %q", ids)
	}
	if again, _ := m.give(bobPhone); again != "" {
		t.Errorf("the phone gets %q twice", again)
	}
	if m.s.AckGroups(id, last-1, false); m.s.MakeGroupTicks(m.now) {
		t.Error("ticks before the ack is saved")
	}
	if got := m.keep()[groupKey(bobPhone, room)]; got != 1 {
		t.Errorf("the phone has the group up to %d, want 1: his own message counts with the next one", got)
	}
	if !m.s.MakeGroupTicks(m.now) || m.ticks() != 1 || m.s.TaskCount() != 2 {
		t.Errorf("%d ticks, %d tasks; want one of each kind", m.ticks(), m.s.TaskCount())
	}
	m.s.AckGroups(id, last, false)
	m.keep()
	m.s.MakeGroupTicks(m.now)
	for _, task := range m.s.Tasks() {
		m.s.Finish(task.Key)
	}
	m.keep()
	m.s.RestGroups(m.devices)
	if want := map[string]int64{groupStart: 0, bobPhone: 3, groupTold: 3, groupPushed: 3}; !maps.Equal(m.numbers(), want) || !m.s.groupsAtRest() || len(m.s.groups.active) > 0 {
		t.Errorf("saved %v, want %v; at rest %t", m.numbers(), want, m.s.groupsAtRest())
	}
}

// Whoever takes over sends everything again that nobody has confirmed, and nothing else.
func TestAGroupAfterALoad(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	id := must(ParseID[DeviceID](bobPhone))
	m.offer(m.post(msg("1"), alice))
	_, last := m.give(bobPhone)
	m.s.AckGroups(id, last, false)
	m.keep()
	m.offer(m.post(msg("2"), alice))
	m.give(bobPhone)
	m.again(m.rows())
	if n := m.read(); n != 1 { // the notification of the first one is not saved as done
		t.Errorf("%d pages, want 1", n)
	}
	m.s.OpenGroups()
	m.read()
	if ids, _ := m.give(bobPhone); ids != "2" {
		t.Errorf("the phone gets %q, want 2", ids)
	}
	if m.s.AckGroups(id, last, false) { // of the state before
		t.Error("an old seq confirms something")
	}
}

// The senders of a group tell its members at the same time.
func TestOffersOfAGroupOutOfOrder(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	one, two, three := m.post(msg("1"), alice), m.post(msg("2"), alice), m.post(msg("3"), alice)
	m.offer(two)
	m.offer(two)
	if ids, _ := m.give(bobPhone); ids != "" || m.read() != 0 {
		t.Fatalf("the phone gets %q before the first one", ids)
	}
	m.offer(one)
	if ids, _ := m.give(bobPhone); ids != "12" || m.s.groups.lines[room].open {
		t.Errorf("the phone gets %q, want 12", ids)
	}
	four := m.post(msg("4"), alice)
	m.offer(four) // nobody tells him of the third one
	m.now = m.now.Add(holeWait)
	if m.read() != 1 {
		t.Error("it does not look for the one that is missing")
	}
	if ids, _ := m.give(bobPhone); ids != "34" {
		t.Errorf("the phone gets %q, want 34", ids)
	}
	m.offer(three)
	if ids, _ := m.give(bobPhone); ids != "" {
		t.Errorf("the phone gets %q again", ids)
	}
}

func TestNewDevicesInAGroup(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	id := must(ParseID[DeviceID](bobPhone))
	m.offer(m.post(msg("1"), alice))
	_, last := m.give(bobPhone)
	m.s.AckGroups(id, last, false)
	m.keep()
	m.offer(m.post(msg("2"), alice))
	b := m.s.NewBatch(m.now)
	website := "0192cccc-0000-7000-8000-000000000001"
	if err := m.s.PlanRegister(b, website, web, ""); err != nil {
		t.Fatal(err)
	}
	if want := map[string]int64{groupKey(website, room): 1}; !maps.Equal(b.GroupNumbers(), want) {
		t.Errorf("a website begins at %v, want %v: the phone gives it the rest", b.GroupNumbers(), want)
	}
	b.Seal()
	m.s.Apply(b)
	if ids, _ := m.give(website); ids != "2" {
		t.Errorf("the website gets %q, want 2", ids)
	}
}

func TestReadingInAGroupEndsNotifications(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	one := m.post(msg("1"), alice)
	m.offer(one)
	m.now = m.now.Add(time.Second)
	m.offer(m.post(msg("2"), alice))
	b := m.s.NewPlain(m.now)
	at := &commonv1.Position{SavedAtMs: one.GetMessage().SavedAtMs, MessageId: one.EntryId}
	if err := m.s.PlanRead(b, Read{Chat: Group(room), UpTo: []*chatv1.ReadUpTo{{SenderId: alice, UpTo: at}}}); err != nil {
		t.Fatal(err)
	}
	w := m.s.JournalWrite(b, nil)
	m.s.FactsSaved(w)
	m.s.Settle(b, w, m.now)
	if pushes := m.s.groups.lines[room].pushes; len(pushes) != 1 || pushes[0].message != msg("2") {
		t.Errorf("%d notifications wait, want only that of the second message", len(pushes))
	}
}

// Nobody had it, and it is gone: the ticks must not say so.
func TestExpiredMessagesOfAGroup(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.post(msg("1"), alice)
	m.post(msg("2"), alice)
	m.log = slices.Delete(m.log, 0, 1)
	m.s.OpenGroups()
	m.read()
	if !m.s.GroupsGone() || m.s.MakeGroupTicks(m.now) {
		t.Fatal("nobody notices that a message has expired")
	}
	b := m.s.NewBatch(m.now)
	m.s.PlanGroupsGone(b)
	r := b.hidden(everyone).GetRanges()
	if want := m.now.Add(-messageTTL).UnixMilli(); len(r) != 1 || r[0].FirstMs != 1 || r[0].LastMs < want {
		t.Errorf("exceptions %v, want one up to %d", r, want)
	}
	b.Seal()
	if m.s.Apply(b); m.s.GroupsGone() {
		t.Error("it is not over after the batch")
	}
}

// Below a seq of a group nothing may be open: see GroupsReady.
func TestGroupsWaitForAnEntryAfterAGap(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.save(nil, m.copyOf(msg("1")))
	_, w := m.begin(nil, m.copyOf(msg("2")))
	m.s.Burn(w)
	if m.s.GroupsReady() {
		t.Fatal("ready, and the entry of the failed write can still appear")
	}
	b := m.s.NewPlain(m.now)
	m.s.PlanFiller(b)
	w = m.s.JournalWrite(b, nil)
	m.s.FactsSaved(w)
	m.s.Settle(b, w, m.now)
	if !m.s.GroupsReady() {
		t.Error("not ready after an entry")
	}
}

func TestLinesAreNamedByOneGroup(t *testing.T) {
	t.Parallel()
	if name, group, _ := strings.Cut(groupKey(bobPhone, room), "/"); name != bobPhone || group != room || !isDevice(name) {
		t.Errorf("%q, %q", name, group)
	}
}

// A slow phone has more to get than fits into memory, and the website is far ahead.
func TestMoreOfAGroupThanFitsIntoMemory(t *testing.T) {
	t.Parallel()
	website := "0192cccc-0000-7000-8000-000000000001"
	for _, big := range []bool{false, true} {
		m := newMember(t, bobPhone, website)
		const n = 3 * maxLineItems
		for i := range n {
			e := m.post(uuid.NewString(), alice)
			if big {
				e.GetMessage().Content = &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: strings.Repeat("a", 60_000)}}}
			}
			m.offer(e)
			if i%50 == 0 {
				m.give2(website, 100)
			}
		}
		got := map[string]int{}
		for i := range 20 * n {
			// Only one of them can take something. The other one must not make it read again.
			device := []string{bobPhone, website}[i%2]
			ready := map[DeviceID]bool{must(ParseID[DeviceID](bobPhone)): device == bobPhone, must(ParseID[DeviceID](website)): device == website}
			pages, _ := m.s.GroupReads(ready, func(string) bool { return false }, m.now)
			if p, ok := pages[room]; ok {
				m.page(p, 200)
			}
			got[device] += m.give2(device, 7)
			m.s.RestGroups(ready)
			if l := m.s.groups.lines[room]; l.tooMany() {
				t.Fatalf("%d messages, %d bytes in memory", len(l.items), l.bytes)
			}
			if m.s.groups.lines[room].givenTo(bobPhone) == n && m.s.groups.lines[room].givenTo(website) == n {
				break
			}
		}
		if l := m.s.groups.lines[room]; l.givenTo(bobPhone) != n || l.givenTo(website) != n || got[bobPhone] != n {
			t.Errorf("big %t: the phone is at %d and the website at %d, want %d; the phone got %d", big, l.givenTo(bobPhone), l.givenTo(website), n, got[bobPhone])
		}
	}
}

// give2 gives a device up to so many messages, and new seqs if it needs some.
func (m *member) give2(device string, limit int) int {
	if m.s.Room() < limit {
		b := m.s.NewBatch(m.now)
		m.s.PlanFiller(b)
		b.Seal()
		m.s.Apply(b)
	}
	return len(m.s.GiveGroups(must(ParseID[DeviceID](device)), limit, 1<<20, m.now))
}

// page reads one page.
func (m *member) page(p GroupPage, size int) {
	p.UpTo = p.After
	for _, r := range m.log {
		if r.Entry.Seq <= p.After {
			continue
		}
		if p.More = len(p.Rows) == size; p.More {
			break
		}
		p.Rows, p.UpTo = append(p.Rows, r), r.Entry.Seq
		p.Links = append(p.Links, GroupLink{r.Entry.Seq, r.Entry.GetPrevSeq()})
	}
	m.s.GroupRead(room, p, m.now)
}

// leave adds a row that a failed write of the group's log left, or leaves later.
func (m *member) leave(e *chatv1.LogEntry, seq, prev int64) *chatv1.LogEntry {
	e = proto.CloneOf(e)
	e.Seq, e.PrevSeq = seq, proto.Int64(prev)
	at := len(m.log)
	for at > 0 && m.log[at-1].Entry.Seq > seq {
		at--
	}
	m.log = slices.Insert(m.log, at, GroupRow{Entry: e, TTL: messageTTL})
	return e
}

// row makes a message of the group for leave.
func (m *member) row(n string) *chatv1.LogEntry {
	e := m.message(msg(n), alice, "")
	e.GetMessage().Chat = Group(room)
	return e
}

func TestALeftoverHasNoTick(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.offer(m.leave(m.row("1"), 1, 0))
	m.offer(m.leave(m.row("3"), 3, 1))
	_, last := m.give(bobPhone)
	m.s.AckGroups(must(ParseID[DeviceID](bobPhone)), last, false)
	m.keep()

	// Before there are ticks, a new master loads the user, and the row 2 turns up.
	m.leave(m.row("2"), 2, 1)
	m.again(m.rows())
	m.read()
	var got []int64
	list, _ := m.s.groups.lines[room].countable(0)
	for _, it := range list {
		got = append(got, it.seq)
	}
	if !slices.Equal(got, []int64{1, 3}) {
		t.Errorf("ticks for %v", got)
	}
}

// One of the rows 2 and 3 is of a failed write, and a phone gets both.
func TestNumbersStopWhereNobodyCanTell(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.leave(m.row("1"), 1, 0)
	m.leave(m.row("2"), 2, 1)
	m.leave(m.row("3"), 3, 1)
	m.again(m.rows())
	m.s.OpenGroups()
	m.read()
	ids, last := m.give(bobPhone)
	if ids != "123" {
		t.Fatalf("the phone gets %q", ids)
	}
	m.s.AckGroups(must(ParseID[DeviceID](bobPhone)), last, false)
	m.keep()
	if n := m.numbers()[bobPhone]; n != 2 {
		t.Fatalf("its number is %d, want 2", n)
	}
	if m.s.GroupStopsOver() {
		t.Error("the number goes on before the ticks are told")
	}
	m.s.MakeGroupTicks(m.now)
	for key, task := range maps.Clone(m.s.groups.tasks) {
		if task.GetReceipts() != nil {
			m.s.Finish(key)
		}
	}
	if !m.s.GroupStopsOver() {
		t.Error("the ticks are told, and the number does not go on")
	}
	m.keep()
	if n := m.numbers()[bobPhone]; n != 3 {
		t.Errorf("then its number is %d, want 3", n)
	}
}

// Another master can have given the same number to a real entry, and the phone has that.
func TestAnAckForAnotherMasterSaysNothingAboutAGroup(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	phone := must(ParseID[DeviceID](bobPhone))
	m.offer(m.leave(m.row("1"), 1, 0))
	_, last := m.give(bobPhone)
	if m.s.AckGroups(phone, last+1, false) {
		t.Error("a number that this master has not sent confirms a message")
	}
	if !m.s.AckGroups(phone, last+1, true) {
		t.Error("a later number on the same connection confirms nothing")
	}
}

func TestALeftoverKeepsTheOrderOfASender(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	first, second := m.row("1"), m.row("2")
	m.leave(first, 1, 0) // both were saved, but there was no answer
	m.leave(second, 2, 1)
	m.leave(first, 3, 0) // and again
	m.again(m.rows())
	m.s.OpenGroups()
	m.read()
	if ids, _ := m.give(bobPhone); !strings.HasPrefix(ids, "12") {
		t.Errorf("got %q", ids)
	}
}

// The first message was sent and is not in memory any more, but the phone has not
// confirmed it. If it was lost on the way, the app must know that the second one waits.
func TestAMessageNamesTheOneOnItsWay(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.offer(m.post(msg("1"), alice))
	_, last := m.give(bobPhone)
	m.s.groups.lines[room].drop(1)
	next := func(id string) string {
		e := m.post(id, alice)
		e.GetMessage().PrevId = msg("1")
		m.offer(e)
		list := m.s.GiveGroups(must(ParseID[DeviceID](bobPhone)), 100, 1<<20, m.now)
		if len(list) != 1 {
			t.Fatalf("%d messages", len(list))
		}
		return list[0].GetMessage().PrevId
	}
	if got := next(msg("2")); got != msg("1") {
		t.Errorf("it names %q before it", got)
	}
	m.s.AckGroups(must(ParseID[DeviceID](bobPhone)), last+1, true)
	m.s.groups.lines[room].drop(2)
	if got := next(msg("3")); got != "" {
		t.Errorf("it names %q, which the phone has", got)
	}
}

// The number of a new device is saved before the batch with the device, and stays if the
// batch is refused. So it must not come from an ack that only this server knows.
func TestANewDeviceStartsFromSavedNumbers(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	id := must(ParseID[DeviceID](bobPhone))
	m.offer(m.post(msg("1"), alice))
	_, last := m.give(bobPhone)
	m.s.AckGroups(id, last, false)
	m.keep()
	m.offer(m.post(msg("2"), alice))
	_, last = m.give(bobPhone)
	m.s.AckGroups(id, last, false) // and it is not saved
	for _, kind := range []commonv1.DeviceKind{web, phone} {
		b := m.s.NewBatch(m.now)
		device := "0192cccc-0000-7000-8000-000000000001"
		if err := m.s.PlanRegister(b, device, kind, ""); err != nil {
			t.Fatal(err)
		}
		if want := map[string]int64{groupKey(device, room): 1}; !maps.Equal(b.GroupNumbers(), want) {
			t.Errorf("%v begins at %v, want %v", kind, b.GroupNumbers(), want)
		}
	}
}

// A replaced master can still save an entry with a task where nobody looks for it. The
// next one deletes both, as soon as it has an entry above them.
func TestLateTasksAreDeleted(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.again(m.rows())
	if w := m.s.JournalWrite(nil, nil); len(w.Burnt) == 0 || w.DeleteTasksTo < SeqKey(w.Burnt[len(w.Burnt)-1].Before-1) {
		t.Errorf("gaps %v, tasks up to %q", w.Burnt, w.DeleteTasksTo)
	}
}

// The master of the group does not know what comes before a message. Those that come next
// must not make it look as if nothing were missing.
func TestAnUnknownPlaceIsRead(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	var rows []*chatv1.LogEntry
	for i := range 6 {
		rows = append(rows, m.post(msg(string(rune('1'+i))), alice))
	}
	m.s.OfferGroup(room, rows[5], &chatv1.LogPlace{Seq: 6}, nil, m.now)
	m.offer(rows[0])
	m.offer(rows[1])
	if ids, _ := m.give(bobPhone); ids != "12" {
		t.Fatalf("the phone gets %q before anybody has read", ids)
	}
	m.now = m.now.Add(holeWait)
	m.read()
	if ids, _ := m.give(bobPhone); ids != "3456" {
		t.Errorf("then it gets %q", ids)
	}
}
