package userlog

import (
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// With Limits.Shared a member's log has no copies of group messages. They are in the log
// of the group, and the member has a line for each group: how far he and his devices are
// there. A line in memory has the messages that somebody here still needs; all others are
// read again. These rules hold:
//
//   - A message gets a seq of the member's log only when it is sent to a device, and each
//     time another one. Nothing is saved for it, so nothing may be open below it: see
//     GroupsReady.
//   - What a device has confirmed is found with the marks of these seqs. Without a mark
//     the message is sent again. The app knows its id.
//   - The saved numbers are positions in the log of the group and only grow. After a load,
//     everything above them is read again.

// Names of the numbers of a line, beside the ids of devices. The migration explains them.
const (
	groupStart   = "start"
	groupTold    = "told"
	groupPushed  = "pushed"
	groupCleared = "cleared"
)

const (
	maxLineItems = 256 // messages of one group in memory
	maxLineBytes = 1 << 20
	maxAhead     = 64
	// holeWait is how long a line waits for the message before one that came, because the
	// senders of a group tell its members at the same time.
	holeWait = 300 * time.Millisecond
	maxFound = 64
)

func groupKey(name, group string) string { return name + "/" + group }

// Stay is a time in which a user was a member. Versions are those of the group; 0: not
// known. LeftVersion and LeftMs are 0 while it lasts.
type Stay struct {
	JoinedVersion, JoinedMs int64
	LeftVersion, LeftMs     int64
}

// clockSlack is how much the clocks of the Group and the Chat servers can differ. It
// counts only where the version is not known.
const clockSlack = 10_000 // ms

// StayedAt reports whether a message was sent to a group while somebody was a member.
// version is that of the member list that allowed it. See access.GroupAcl.Receivers.
func StayedAt(stays []Stay, version, savedAtMs int64) bool {
	return slices.ContainsFunc(stays, func(s Stay) bool {
		joined := s.JoinedMs <= savedAtMs
		if s.JoinedVersion == 0 || version == 0 {
			joined = s.JoinedMs <= savedAtMs+clockSlack
		} else if s.JoinedVersion <= version {
			joined = true
		}
		switch {
		case !joined:
			return false
		case s.LeftVersion == 0:
			return true
		case version == 0:
			return savedAtMs < s.LeftMs
		}
		return version < s.LeftVersion
	})
}

// GroupRow is a row of the log of a group. Those without a message are only numbers.
type GroupRow struct {
	Entry     *chatv1.LogEntry
	TTL       time.Duration
	WrittenAt time.Time
}

// GroupPage is a part of the log of a group: everything in (After, UpTo] that is for the
// member.
type GroupPage struct {
	After, UpTo int64
	Rows        []GroupRow  // the messages for this member
	Links       []GroupLink // of all rows
	More        bool        // there is something above UpTo
	// Gone: messages in this range have expired.
	Gone bool

	known int64 // Have of the line when the read began
	holes int
}

// Expired reports whether something between these rows, or between after and the first
// one, is not there any more. Each entry names the real one before it, and that was saved
// before. rows are all there are above after, in order.
func Expired(after int64, rows []GroupRow) bool {
	for _, r := range rows {
		if r.Entry.GetPrevSeq() > after {
			return true
		}
		after = r.Entry.Seq
	}
	return false
}

type groupItem struct {
	seq     int64 // in the log of the group
	prev    int64
	entry   *chatv1.LogEntry
	size    int
	own     bool // sent by the member: his devices get it from his own log
	expires time.Time
	savedAt time.Time // zero if it was read
	trace   map[string]string
}

// groupPush is a notification that waits for the phone.
type groupPush struct {
	seq     int64
	key     string // of its task
	message string
	sender  string
	at      *commonv1.Position
}

// groupLine is what a member's log knows about one group.
type groupLine struct {
	id    string
	start int64
	// have: everything up to here is known. What is not in items is in the table.
	have int64
	// open: there can be more above have. Then the table is read, not before openAt.
	open   bool
	openAt time.Time
	holes  int // how often a message was missing

	items    []groupItem // all messages in (from, to]; to <= have
	links    []GroupLink // all entries there, also those that are not in items
	from, to int64
	bytes    int
	ahead    []groupItem // by seq: one before them is missing

	saved        map[string]int64 // by name, as the table has it
	acked, given map[string]int64 // by device
	noted        int64            // up to here, whoever needs a notification has a task
	pushes       []groupPush      // by seq
	rounds       tickRounds       // with seqs of the group
	offered      int64            // the highest seq that the master of the group has named
	stops        []groupStop      // see noteStops
}

type groupStop struct {
	device string
	seq    int64
}

// GroupLink says which entry an entry of a group names as the one before it.
type GroupLink struct{ Seq, Prev int64 }

// groupMark says which message of a group a device got with a seq.
type groupMark struct {
	seq  int64
	line *groupLine
	upTo int64  // in the log of the group: what comes before was sent too, or skipped
	id   string // of the message
}

type groupTask struct {
	Task
	line *groupLine
}

// groupLines are the lines of a member.
type groupLines struct {
	lines  map[string]*groupLine
	active map[*groupLine]bool    // somebody may need something of these
	marks  map[string][]groupMark // by device, in order
	tasks  map[string]groupTask   // open ones, by key: only in memory
	fresh  []string               // keys that NewTasks has not returned
	gone   bool                   // messages have expired, and no row says so yet
	found  map[string]*chatv1.IdRow
}

func (g *groupLines) clear() {
	*g = groupLines{lines: map[string]*groupLine{}, active: map[*groupLine]bool{}, marks: map[string][]groupMark{},
		tasks: map[string]groupTask{}, found: map[string]*chatv1.IdRow{}}
}

func isDevice(name string) bool {
	return name != groupStart && name != groupTold && name != groupPushed && name != groupCleared
}

func newGroupLine(id string, start int64) *groupLine {
	return &groupLine{id: id, start: start, have: start, from: start, to: start, noted: start,
		saved: map[string]int64{}, acked: map[string]int64{}, given: map[string]int64{}, rounds: newTickRounds(start)}
}

// loadGroups makes the lines from the saved numbers.
func (s *State) loadGroups(numbers map[string]int64) {
	s.groups.clear()
	for key, n := range numbers {
		if name, id, _ := strings.Cut(key, "/"); name == groupStart {
			s.groups.lines[id] = newGroupLine(id, n)
		}
	}
	for key, n := range numbers {
		name, id, _ := strings.Cut(key, "/")
		if l := s.groups.lines[id]; l != nil {
			l.saved[name] = n
			if name != groupCleared {
				l.have = max(l.have, n)
			}
		}
	}
	for _, l := range s.groups.lines {
		l.from, l.to = l.have, l.have
		l.noted = max(l.start, l.saved[groupPushed])
		l.rounds = newTickRounds(max(l.start, l.saved[groupTold]))
		if l.noted < l.have {
			l.open = true
		}
		s.groups.active[l] = true
	}
}

// OpenGroups is called after a load if an earlier actor may have taken messages of groups
// without a trace in the numbers.
func (s *State) OpenGroups() {
	for _, l := range s.groups.lines {
		l.open = true
		s.groups.active[l] = true
	}
}

// HasGroup reports whether there is a line for a group.
func (s *State) HasGroup(group string) bool { return s.groups.lines[group] != nil }

// StartGroup makes a line. Nothing up to start is for the member. The number must be saved
// before anybody hears that a message was taken: see GroupStartsDue.
func (s *State) StartGroup(group string, start int64) {
	if s.groups.lines[group] == nil && !s.Deleted {
		s.groups.lines[group] = newGroupLine(group, start)
	}
}

// GroupStartsDue reports whether there is a line whose start is not saved.
func (s *State) GroupStartsDue() bool {
	for _, l := range s.groups.lines {
		if _, saved := l.saved[groupStart]; !saved {
			return true
		}
	}
	return false
}

func (l *groupLine) savedTo(device string) int64 { return max(l.start, l.saved[device]) }
func (l *groupLine) ackedTo(device string) int64 { return max(l.savedTo(device), l.acked[device]) }
func (l *groupLine) givenTo(device string) int64 { return max(l.given[device], l.ackedTo(device)) }

// delivered is what any device has confirmed, as far as it is saved.
func (l *groupLine) delivered() int64 {
	to := l.start
	for name, n := range l.saved {
		if isDevice(name) {
			to = max(to, n)
		}
	}
	return to
}

// pushedTo is the seq up to which nobody needs a notification any more.
func (l *groupLine) pushedTo() int64 {
	if len(l.pushes) > 0 {
		return min(l.noted, l.pushes[0].seq-1)
	}
	return l.noted
}

// OfferGroup notes a message that the log of its group has. The caller has made sure that
// this server is still the master, and that a line with a saved start exists.
func (s *State) OfferGroup(group string, e *chatv1.LogEntry, place *chatv1.LogPlace, trace map[string]string, now time.Time) {
	l := s.groups.lines[group]
	if l != nil {
		l.offered = max(l.offered, place.GetSeq())
	}
	if l == nil || place.GetSeq() <= l.have || slices.ContainsFunc(l.ahead, func(it groupItem) bool { return it.seq == place.Seq }) {
		return
	}
	s.groups.active[l] = true
	it := s.groupItem(e, now.Add(EntryTTL(e, now)))
	it.seq, it.savedAt, it.trace = place.Seq, now, trace
	if it.prev = it.seq; place.PrevSeq != nil { // not known: only a read tells what is missing
		it.prev = place.GetPrevSeq()
	}
	at, _ := slices.BinarySearchFunc(l.ahead, it.seq, func(it groupItem, seq int64) int { return cmp.Compare(it.seq, seq) })
	l.ahead = slices.Insert(l.ahead, at, it)
	s.connect(l, now)
	l.limit()
	if len(l.ahead) > 0 && !l.open {
		l.open, l.openAt = true, now.Add(holeWait)
	}
	if len(l.ahead) > 0 {
		l.holes++
	}
	if len(l.ahead) > maxAhead { // the read finds it
		l.ahead = l.ahead[:maxAhead]
	}
}

func (s *State) groupItem(e *chatv1.LogEntry, expires time.Time) groupItem {
	return groupItem{seq: e.Seq, prev: e.GetPrevSeq(), entry: e, size: proto.Size(e) + rowOverhead,
		own: e.GetMessage().GetSenderId() == s.owner.String(), expires: expires}
}

// connect takes what waited for a message that is there now.
func (s *State) connect(l *groupLine, now time.Time) {
	for len(l.ahead) > 0 {
		it := l.ahead[0]
		if it.seq > l.have && it.prev > l.have {
			break
		}
		l.ahead = slices.Delete(l.ahead, 0, 1)
		if it.seq <= l.have {
			continue
		}
		if l.to == l.have {
			l.add(it)
			l.links = append(l.links, GroupLink{it.seq, it.prev})
			l.to = it.seq
		}
		l.have = it.seq
	}
	if len(l.ahead) == 0 && !l.openAt.IsZero() {
		l.open, l.openAt = false, time.Time{} // nothing was missing after all
	}
	s.notePushes(l, now)
}

// add puts a message behind the others. The same one can be there already: a write of the
// group's log that had no answer can leave its rows, and the message comes again with
// another seq. Nobody can tell from a page which of the two counts, so both stay. Without
// the first one, a device would get a later message of the same sender before it. Without
// the second one, a device that had passed the place of the first one before that was there
// would never get it. At worst a device gets the message twice, and knows its id.
func (l *groupLine) add(it groupItem) {
	l.items = append(l.items, it)
	l.bytes += it.size
}

func (l *groupLine) tooMany() bool {
	return len(l.items) > maxLineItems || l.bytes > maxLineBytes && len(l.items) > 1
}

// limit forgets the oldest messages if there are too many. They are read again.
func (l *groupLine) limit() {
	for l.tooMany() {
		l.drop(l.items[0].seq)
	}
}

// limitNewest is for after a read: somebody waits for the oldest ones. If these were
// forgotten, it would read them again and again.
func (l *groupLine) limitNewest() {
	for l.tooMany() {
		last := l.items[len(l.items)-1]
		l.items, l.bytes, l.to = l.items[:len(l.items)-1], l.bytes-last.size, last.seq-1
		l.links = l.links[:l.linksTo(l.to)]
	}
}

// drop forgets the messages up to a seq.
func (l *groupLine) drop(upTo int64) {
	if upTo = min(upTo, l.to); upTo <= l.from {
		return
	}
	n := l.after(upTo)
	for _, it := range l.items[:n] {
		l.bytes -= it.size
	}
	l.items, l.from = slices.Delete(l.items, 0, n), upTo
	l.links = slices.Delete(l.links, 0, l.linksTo(upTo))
}

// linksTo counts the links up to a seq.
func (l *groupLine) linksTo(seq int64) int {
	i, _ := slices.BinarySearchFunc(l.links, seq+1, func(k GroupLink, seq int64) int { return cmp.Compare(k.Seq, seq) })
	return i
}

// after is the index of the first message above a seq.
func (l *groupLine) after(seq int64) int {
	i, _ := slices.BinarySearchFunc(l.items, seq+1, func(it groupItem, seq int64) int { return cmp.Compare(it.seq, seq) })
	return i
}

// chain says which rows an entry leads to, from name to name, with itself.
func (l *groupLine) chain(from int64) map[int64]bool {
	rows := map[int64]bool{}
	for _, k := range slices.Backward(l.links) {
		if k.Seq <= from { // or the one that was named is deleted
			rows[k.Seq] = true
			from = k.Prev
		}
	}
	return rows
}

// leftover reports whether a row is surely of a failed write: the master of the group has
// named a later entry, and that does not lead to it. Its message is in the log again.
func (l *groupLine) leftover() func(seq int64) bool {
	i, there := slices.BinarySearchFunc(l.links, l.offered, func(k GroupLink, seq int64) int { return cmp.Compare(k.Seq, seq) })
	if !there || !slices.ContainsFunc(l.links[:i+1], func(k GroupLink) bool { return k.Prev < k.Seq-1 }) {
		return func(int64) bool { return false }
	}
	real := l.chain(l.offered)
	return func(seq int64) bool { return seq < l.offered && !real[seq] }
}

// countable returns the messages above after that get a tick now, and how far they go. The
// row of a failed write can turn up later, between two that a device got, and it has not
// got that one. So only what the number of a device leads to counts. Where the numbers had
// to stop, a device has both: see noteStops.
func (l *groupLine) countable(after int64) (list []groupItem, upTo int64) {
	upTo = l.delivered()
	from := []int64{upTo}
	for _, stop := range l.stops {
		if acked := l.ackedTo(stop.device); acked >= stop.seq {
			from = append(from, stop.seq, acked)
			upTo = max(upTo, acked)
		}
	}
	if upTo = min(upTo, l.to); upTo <= after || !l.inMemory(after) {
		return nil, after
	}
	counts := map[int64]bool{}
	for _, n := range from {
		maps.Copy(counts, l.chain(min(n, upTo)))
	}
	for _, it := range l.items[l.after(after):l.after(upTo)] {
		if counts[it.seq] {
			list = append(list, it)
		}
	}
	return list, upTo
}

// noteStops looks at what a device is given. If a row does not name the one before it, one
// of the two is of a failed write, and later nobody can tell which one. The device gets
// both. Its number must then stop at the first one until the ticks for both are told.
func (l *groupLine) noteStops(device string, given, to int64) {
	leftover := l.leftover()
	for _, k := range l.links[l.linksTo(given):l.linksTo(to)] {
		if leftover(k.Seq) {
			continue
		}
		if k.Prev < given && given > l.rounds.toldTo() {
			l.stops = append(l.stops, groupStop{device, given})
		}
		given = k.Seq
	}
}

// stopped is how far the number of a device may be saved now.
func (l *groupLine) stopped(device string, n int64) int64 {
	for _, stop := range l.stops {
		if stop.device == device && stop.seq > l.rounds.toldTo() {
			n = min(n, stop.seq)
		}
	}
	return n
}

// GroupStopsOver reports whether numbers can be saved that had to stop.
func (s *State) GroupStopsOver() (over bool) {
	for l := range s.groups.active {
		if len(l.stops) == 0 {
			continue
		}
		told := l.rounds.toldTo()
		l.stops = slices.DeleteFunc(l.stops, func(stop groupStop) bool {
			over = over || stop.seq <= told
			return stop.seq <= told
		})
	}
	return over
}

// inMemory reports whether what comes after a seq is in items.
func (l *groupLine) inMemory(seq int64) bool { return l.from <= seq && seq < l.to }

// waits reports whether somebody who is at this seq needs something.
func (l *groupLine) waits(seq int64) bool { return seq < l.have || l.open }

// needs calls f with the position of everybody who needs something from the line; with
// atOnce, only of those who can go on now.
func (s *State) needs(l *groupLine, attached map[DeviceID]bool, atOnce bool, f func(seq int64)) {
	if l.waits(l.noted) {
		f(l.noted)
	}
	if made := l.rounds.madeTo(); made < l.delivered() && !l.rounds.full() && !(atOnce && s.groups.gone) {
		f(made)
	}
	for device, ready := range attached {
		if d := s.devices[device.String()]; atOnce && !ready || d == nil || d.State != active {
			continue
		}
		if given := l.givenTo(device.String()); l.waits(given) {
			f(given)
		}
	}
}

// GroupReads returns which pages have to be read now, without those of the groups in
// skip. attached says which devices can take something now. next is when to ask again;
// zero: when something has changed.
//
// A line has only one page in memory. So it is read only for somebody who goes on at
// once with it, and not while another one still does that with the page before.
// Otherwise two who wait would take it from each other for ever.
func (s *State) GroupReads(attached map[DeviceID]bool, skip func(group string) bool, now time.Time) (pages map[string]GroupPage, next time.Time) {
	pages = map[string]GroupPage{}
	for l := range s.groups.active {
		after, wanted, inUse := int64(0), false, false
		s.needs(l, attached, true, func(seq int64) {
			if l.inMemory(seq) || seq >= l.have && now.Before(l.openAt) {
				return
			}
			if !wanted || seq < after {
				after, wanted = seq, true
			}
		})
		for device, ready := range attached {
			d := s.devices[device.String()]
			inUse = inUse || ready && d != nil && d.State == active && l.inMemory(l.givenTo(device.String()))
		}
		switch {
		case inUse || skip(l.id):
		case wanted:
			pages[l.id] = GroupPage{After: after, known: l.have, holes: l.holes}
		case l.open && !l.openAt.IsZero() && (next.IsZero() || l.openAt.Before(next)):
			next = l.openAt
		}
	}
	return pages, next
}

// GroupRead takes a page. p must come from GroupReads of the same State.
func (s *State) GroupRead(group string, p GroupPage, now time.Time) {
	l := s.groups.lines[group]
	if l == nil {
		return
	}
	s.groups.active[l] = true
	s.groups.gone = s.groups.gone || p.Gone && s.limits.Fixes.ExpiredTicks
	if !p.More {
		p.UpTo = max(p.UpTo, p.known) // there is nothing between
		if l.holes == p.holes {
			l.open, l.openAt = false, time.Time{}
		}
	}
	newer, links, to := []groupItem(nil), []GroupLink(nil), p.UpTo
	if l.from <= p.UpTo && l.to > p.UpTo { // these came while it was read
		newer, links, to = slices.Clone(l.items[l.after(p.UpTo):]), l.links[l.linksTo(p.UpTo):], l.to
	}
	l.items, l.bytes, l.from, l.to = nil, 0, p.After, to
	l.links = slices.Concat(p.Links, links)
	for _, r := range p.Rows {
		if r.Entry.GetMessage() != nil {
			l.add(s.groupItem(r.Entry, now.Add(r.TTL)))
		}
	}
	for _, it := range newer {
		l.add(it)
	}
	l.have = max(l.have, p.UpTo)
	s.connect(l, now)
	l.limitNewest()
	if len(l.ahead) > 0 && !l.open {
		l.open = true // the read did not find what is missing: again, a little later
		l.openAt = now.Add(holeWait)
	}
}

// notePushes makes the notifications for what is new in memory.
func (s *State) notePushes(l *groupLine, now time.Time) {
	if !l.inMemory(l.noted) {
		return
	}
	for _, it := range l.items[l.after(l.noted):] {
		if it.own || s.groupHidden(l, it) {
			continue
		}
		m := it.entry.GetMessage()
		if target := m.Content.GetDelete().GetTargetId(); target != "" {
			for _, p := range slices.Clone(l.pushes) {
				if p.message == target {
					s.Finish(p.key)
				}
			}
		}
		command := s.pushFor(m)
		if command == nil || slices.ContainsFunc(l.pushes, func(p groupPush) bool { return p.message == it.entry.EntryId }) {
			continue
		}
		command.UserId = s.owner.String()
		command.Meta = &commonv1.EventMeta{EventId: uuid.NewSHA1(uuid.UUID(s.owner), []byte("push:"+l.id+":"+it.entry.EntryId)).String(),
			OccurredAtMs: now.UnixMilli()}
		key := "~push:" + l.id + ":" + SeqKey(it.seq)
		// It has no seq of this log: the line knows when nobody needs it any more.
		push := &chatv1.PushTask{NotBeforeMs: now.Add(s.limits.PushWait).UnixMilli(), Command: command}
		s.addGroupTask(l, Task{Key: key, TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Push{Push: push}, Trace: it.trace}})
		s.journal.open.forKafka++
		l.pushes = append(l.pushes, groupPush{seq: it.seq, key: key, message: it.entry.EntryId, sender: m.SenderId,
			at: &commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId}})
	}
	l.noted = l.to
}

func (s *State) addGroupTask(l *groupLine, t Task) {
	s.groups.tasks[t.Key] = groupTask{t, l}
	s.groups.fresh = append(s.groups.fresh, t.Key)
}

// groupHidden reports whether the member has deleted the chat with this message. One that
// no device had until then is not hidden: its sender would see a tick for it.
func (s *State) groupHidden(l *groupLine, it groupItem) bool {
	return it.entry.GetMessage().GetSavedAtMs() <= l.saved[groupCleared] && it.seq <= l.delivered()
}

// GroupsWait reports whether a device can get something from memory.
func (s *State) GroupsWait(device DeviceID) bool {
	for l := range s.groups.active {
		if l.inMemory(l.givenTo(device.String())) {
			return true
		}
	}
	return false
}

// GroupsReady reports whether messages of groups can get seqs now. Below them nothing may
// be open: a device that confirms one also confirms everything before it, and a later
// master could still find an entry there that nobody has. If it is false, an entry that is
// saved now, and a batch that sets seqs aside, change that. The caller knows of a write
// that is on its way.
func (s *State) GroupsReady() bool {
	n := len(s.journal.gaps)
	return !s.journal.unsure && s.Room() > 0 && (n == 0 || s.journal.gaps[n-1].After < s.journal.top)
}

// GiveGroups gives a device the next messages of its groups. It must have been given
// everything else, and GroupsReady must be true.
func (s *State) GiveGroups(device DeviceID, limit, bytes int, now time.Time) (list []Entry) {
	name := device.String()
	for _, l := range s.activeLines() {
		given := l.givenTo(name)
		if !l.inMemory(given) {
			continue
		}
		before := given
		full, leftover := false, l.leftover()
		for _, it := range l.items[l.after(given):] {
			if leftover(it.seq) {
				// skipped
			} else if !it.own && !s.groupHidden(l, it) && it.expires.After(now) {
				if full = len(list) == limit || len(list) > 0 && bytes < it.size || s.Room() <= 0; full {
					break
				}
				s.lastSeq++
				bytes -= it.size
				list = append(list, Entry{s.groupEntry(l, it, name), it.size, it.savedAt})
				s.groups.marks[name] = append(s.groups.marks[name], groupMark{seq: s.lastSeq, line: l, upTo: it.seq, id: it.entry.EntryId})
			} else if !it.own && !it.expires.After(now) && s.limits.Fixes.ExpiredTicks {
				s.groups.gone = true
			}
			given = it.seq
		}
		if !full {
			given = l.to
		}
		l.given[name] = given
		l.noteStops(name, before, given)
		s.passed(name, l)
		if full {
			break
		}
	}
	return list
}

// passed notes that what was skipped after the last message counts with it, or at once if
// nothing is on its way.
func (s *State) passed(device string, l *groupLine) {
	marks := s.groups.marks[device]
	for i := range slices.Backward(marks) {
		if marks[i].line == l {
			marks[i].upTo = l.given[device]
			return
		}
	}
	l.acked[device] = max(l.acked[device], l.given[device])
}

// groupEntry is what a device gets. It names the message before it, so that the app can
// wait for that one, only if the device surely gets it or has it.
func (s *State) groupEntry(l *groupLine, it groupItem, device string) *chatv1.LogEntry {
	m := it.entry.GetMessage()
	if m.PrevId != "" && !slices.ContainsFunc(l.items, func(old groupItem) bool { return old.entry.EntryId == m.PrevId }) &&
		// It was sent and is not in memory any more. If it was lost on the way, it comes again.
		!slices.ContainsFunc(s.groups.marks[device], func(k groupMark) bool { return k.id == m.PrevId }) {
		m = proto.CloneOf(m)
		m.PrevId = ""
	}
	return &chatv1.LogEntry{Seq: s.lastSeq, EntryId: it.entry.EntryId, Body: &chatv1.LogEntry_Message{Message: m}}
}

func (s *State) activeLines() []*groupLine {
	return slices.SortedFunc(maps.Keys(s.groups.active), func(a, b *groupLine) int { return strings.Compare(a.id, b.id) })
}

// AckGroups notes that a device has everything up to a seq. It reports whether that says
// something new about a group. sent: this master has sent the seq on the connection that
// the device has now. Otherwise it counts only if it is the seq of a message of a group,
// which no other master gives.
func (s *State) AckGroups(device DeviceID, seq int64, sent bool) bool {
	name, n := device.String(), 0
	marks := s.groups.marks[name]
	if !sent && !slices.ContainsFunc(marks, func(m groupMark) bool { return m.seq == seq }) {
		return false
	}
	for ; n < len(marks) && marks[n].seq <= seq; n++ {
		l := marks[n].line
		l.acked[name] = max(l.acked[name], marks[n].upTo)
		s.groups.active[l] = true
	}
	s.groups.marks[name] = marks[n:]
	return n > 0
}

// GroupsSent reports whether a device got a message of a group with a seq up to this one,
// and has not confirmed it.
func (s *State) GroupsSent(device DeviceID, seq int64) bool {
	marks := s.groups.marks[device.String()]
	return len(marks) > 0 && marks[0].seq <= seq
}

// ResetGroups makes a device get again what it has not confirmed.
func (s *State) ResetGroups(device DeviceID) {
	name := device.String()
	delete(s.groups.marks, name)
	for _, l := range s.groups.lines {
		delete(l.given, name)
		acked := l.ackedTo(name)
		l.stops = slices.DeleteFunc(l.stops, func(stop groupStop) bool { return stop.device == name && stop.seq > acked })
		if l.waits(l.ackedTo(name)) {
			s.groups.active[l] = true
		}
	}
}

// MakeGroupTicks makes the double ticks for what devices have newly confirmed, as far as
// it is in memory. It reports whether there are new tasks.
func (s *State) MakeGroupTicks(now time.Time) (made bool) {
	if s.groups.gone { // the ticks must name what they do not count for
		return false
	}
	for _, l := range s.activeLines() {
		after := l.rounds.madeTo()
		if l.rounds.full() {
			continue
		}
		list, upTo := l.countable(after)
		if upTo <= after {
			continue
		}
		ticks := Ticks{}
		for _, it := range list {
			ticks.Add(s.owner, it.entry)
		}
		tasks := s.deliveredTasks(ticks, now)
		l.rounds.add(upTo, tasks)
		if len(tasks) > 0 {
			for _, t := range l.rounds.rounds[len(l.rounds.rounds)-1].open {
				s.addGroupTask(l, t)
			}
			made = true
		}
	}
	return made
}

// finishGroupTask ends a tick or a notification of a group.
func (s *State) finishGroupTask(key string) bool {
	t, ok := s.groups.tasks[key]
	if !ok {
		return false
	}
	delete(s.groups.tasks, key)
	s.groups.active[t.line] = true
	if t.GetPush() == nil {
		return t.line.rounds.finish(key)
	}
	s.journal.open.forKafka--
	t.line.pushes = slices.DeleteFunc(t.line.pushes, func(p groupPush) bool { return p.key == key })
	return true
}

// RestGroups forgets what nobody needs in memory any more.
func (s *State) RestGroups(attached map[DeviceID]bool) {
	for l := range s.groups.active {
		lowest, busy := l.to, false
		s.needs(l, attached, false, func(seq int64) { lowest, busy = min(lowest, seq), true })
		if len(attached) > 0 { // their acks need them for the ticks
			lowest = min(lowest, l.rounds.madeTo())
		}
		l.drop(lowest)
		if !busy && len(l.ahead) == 0 {
			delete(s.groups.active, l)
		}
	}
}

// groupsAtRest reports whether nobody has to look at the lines when the actor has left.
func (s *State) groupsAtRest() bool {
	if s.groups.gone {
		return false
	}
	for _, l := range s.groups.lines {
		if l.open || l.noted < l.have || l.rounds.toldTo() < l.delivered() {
			return false
		}
	}
	return true
}

// addGroupNumbers adds the numbers that have grown.
func (s *State) addGroupNumbers(w *PlainWrite) {
	add := func(l *groupLine, name string, n int64) {
		if isDevice(name) {
			n = l.stopped(name, n)
		}
		if old, saved := l.saved[name]; saved && n <= old || !saved && n <= l.start && name != groupStart {
			return
		}
		if w.Groups == nil {
			w.Groups = map[string]int64{}
		}
		w.Groups[groupKey(name, l.id)] = n
	}
	for _, l := range s.groups.lines {
		add(l, groupStart, l.start)
		for device, n := range l.acked {
			add(l, device, n)
		}
		add(l, groupTold, l.rounds.toldTo())
		add(l, groupPushed, l.pushedTo())
	}
}

// groupNumbersSaved notes what the table has now.
func (s *State) groupNumbersSaved(numbers map[string]int64) {
	for key, n := range numbers {
		name, id, _ := strings.Cut(key, "/")
		l := s.groups.lines[id]
		if l == nil {
			continue
		}
		if old, saved := l.saved[name]; !saved || n > old {
			l.saved[name] = n
		}
		s.groups.active[l] = true
		if isDevice(name) && isPhone(s.devices[name]) {
			for _, p := range slices.Clone(l.pushes) {
				if p.seq <= n {
					s.Finish(p.key)
				}
			}
		}
	}
}

func (s *State) groupBytes() int {
	size := 0
	for _, l := range s.groups.lines {
		size += 2*rowOverhead + l.bytes + 16*len(l.links) + l.rounds.bytes() + len(l.pushes)*4*rowOverhead
		for _, it := range l.ahead {
			size += it.size
		}
	}
	return size
}

// GroupNumbers are rows that must be saved before the batch is. If the batch is not saved
// then, they do no harm.
func (b *Batch) GroupNumbers() map[string]int64 { return b.groupNumbers }

func (b *Batch) groupNumber(key string, n int64) {
	if b.groupNumbers == nil {
		b.groupNumbers = map[string]int64{}
	}
	b.groupNumbers[key] = n
}

// startDevice notes where a new device begins in each group: where the one before it was,
// or, for a phone, where any device is. A website gets the old chats from the phone, so it
// needs what the phone does not have. See PlanRegister. Only saved numbers count: the rows
// stay if the batch is refused, because there is a newer master. That one has loaded the
// same numbers, so it does not start the device below them. An ack that is only here would
// hide messages from the device.
func (b *Batch) startDevice(id string, web bool, inheritFrom string) {
	for _, l := range b.s.groups.lines {
		highest, lowestPhone := l.start, int64(-1)
		for name := range l.saved {
			if isDevice(name) {
				highest = max(highest, l.savedTo(name))
			}
		}
		for name, d := range b.devices() {
			if at := l.savedTo(name); d.State != removed && isPhone(d) && (lowestPhone < 0 || at < lowestPhone) {
				lowestPhone = at
			}
		}
		at := highest
		switch {
		case !web && b.s.limits.KeepHistory:
			at = l.start
		case web && lowestPhone >= 0:
			at = min(highest, lowestPhone)
		case !web && inheritFrom != "":
			at = l.savedTo(inheritFrom)
		}
		if at > l.start {
			b.groupNumber(groupKey(id, l.id), at)
		}
	}
}

// readGroup ends the notifications of a group that were read, once b is saved.
func (b *Batch) readGroup(r Read) {
	l := b.s.groups.lines[r.Chat.GetId()]
	if l == nil || r.Chat.GetKind() != commonv1.ChatKind_CHAT_KIND_GROUP {
		return
	}
	for _, p := range l.pushes {
		if slices.ContainsFunc(r.UpTo, func(u *chatv1.ReadUpTo) bool { return u.SenderId == p.sender && !Later(p.at, u.UpTo) }) {
			b.groupDone = append(b.groupDone, p.key)
		}
	}
}

// groupMessage finds a message in the memory of a line.
func (s *State) groupMessage(chat *commonv1.ChatRef, id string) (row *chatv1.IdRow, isLine bool) {
	if chat.GetKind() != commonv1.ChatKind_CHAT_KIND_GROUP {
		return nil, false
	}
	l := s.groups.lines[chat.GetId()]
	if l == nil {
		return nil, false
	}
	for _, it := range slices.Concat(l.items, l.ahead) {
		if it.entry.EntryId == id {
			return groupIDRow(it.entry), true
		}
	}
	return s.groups.found[id], true
}

func groupIDRow(e *chatv1.LogEntry) *chatv1.IdRow {
	m := e.GetMessage()
	return &chatv1.IdRow{SenderId: m.SenderId, SenderDeviceId: m.SenderDeviceId, Chat: m.Chat, SavedAtMs: m.SavedAtMs}
}

// NeedGroupError says that the log of a group must be searched for a message. Give the
// result to RememberGroupMessage and plan again.
type NeedGroupError struct {
	Group, ID string
	Since     time.Time // older ones make no difference
	Above     int64     // what is up to here is not for the member
}

func (e *NeedGroupError) Error() string { return "the log of the group must be read" }

// needGroup returns the error if it is not known whether a group has a message.
func (b *Batch) needGroup(chat *commonv1.ChatRef, id string, within time.Duration) (*chatv1.IdRow, error) {
	row, isLine := b.s.groupMessage(chat, id)
	if row != nil || !isLine {
		return row, nil
	}
	if _, known := b.s.groups.found[id]; known {
		return nil, nil
	}
	return nil, &NeedGroupError{Group: chat.Id, ID: id, Since: b.At.Add(-within - clockError), Above: b.s.groups.lines[chat.Id].start}
}

// RememberGroupMessage notes what the search found; nil: there is no such message.
func (s *State) RememberGroupMessage(id string, e *chatv1.LogEntry) {
	if len(s.groups.found) >= maxFound {
		clear(s.groups.found)
	}
	if s.groups.found[id] = nil; e != nil {
		s.groups.found[id] = groupIDRow(e)
	}
}

// GroupsGone reports whether messages of groups have expired before a device had them,
// and no row says so yet. Then no ticks are made before a batch with PlanGroupsGone.
func (s *State) GroupsGone() bool { return s.groups.gone }

// PlanGroupsGone notes that ticks say nothing about what is that old. Everything that a
// device has from that time was told long ago.
func (s *State) PlanGroupsGone(b *Batch) {
	if b.gone() || !s.groups.gone {
		return
	}
	last := b.At.Add(-messageTTL + expiryMargin).UnixMilli()
	row := &chatv1.HiddenRow{Ranges: []*chatv1.TimeRange{{FirstMs: 1, LastMs: last}}}
	for _, r := range b.hidden(everyone).GetRanges() {
		if r.LastMs > last {
			row.Ranges = append(row.Ranges, &chatv1.TimeRange{FirstMs: max(r.FirstMs, last+1), LastMs: r.LastMs})
		}
	}
	b.add(Row{RowKey: RowKey{KindHidden, everyone}, Body: row})
	b.groupsGone = true
}

// PlanOffer takes the news that the log of a group has a message. Nothing is saved for
// it, so somebody else must know that this server is still the master: it counts as a
// skip. Then OfferGroup follows. The only error is ErrBusy, also if there is no line.
func (s *State) PlanOffer(b *Batch, group string) error {
	if b.gone() {
		return nil
	}
	if s.groups.lines[group] == nil || b.busyForOthers() {
		return ErrBusy
	}
	b.skip()
	return nil
}

// PlanFiller adds an entry that says nothing. See GroupsReady.
func (s *State) PlanFiller(b *Batch) {
	if !b.gone() {
		b.putEntry(&chatv1.LogEntry{EntryId: uuid.NewString(), Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{}}})
	}
}
