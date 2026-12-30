package userlog

import (
	"container/list"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

const (
	maxTail      = 1000    // messages in memory; older ones are read when a device needs them
	maxTailBytes = 1 << 20 //
	maxIDs       = 1000
	maxLasts     = 256
	rowOverhead  = 128 // memory of a row beside its body, roughly
)

// State is one user's log as far as it is in memory. It is owned by one
// goroutine.
type State struct {
	Static
	owner  UserID
	limits Limits
	// lastSeq is the highest seq that was given out. LogSeq, the saved one, can
	// be higher: the numbers in between are set aside for ticks.
	lastSeq int64
	// open is the seq of the first tick whose plain write has no result yet; 0:
	// there is none.
	open int64

	devices map[string]*chatv1.DeviceRow
	hidden  map[string]*chatv1.HiddenRow // by sender
	// tail has every message with a seq above tailFrom.
	tail      []tailItem
	tailFrom  int64
	tailBytes int
	deletedTo int64 // no message up to here exists any more

	tasks     map[string]*chatv1.TaskRow
	taskKeys  []string // in order
	taskBytes int
	finished  map[string]bool // tasks that Kafka has; their rows go with the next batch

	// What the tables of plain writes have.
	finishedTo   map[Work]int64
	confirmed    map[string]int64 // by device
	ticksDeleted int64            // none is left up to here
	ticksLeft    int64            // up to here there can be some that tail does not have

	ids   *recent // *chatv1.IdRow, or nil: known not to exist
	lasts *recent // *chatv1.LastRow, or nil

	journal journal
	groups  groupLines // only with Limits.Shared
}

type tailItem struct {
	entry   *chatv1.LogEntry
	size    int
	expires time.Time
	savedAt time.Time // zero when it was read from the database
	plain   bool      // saved by a plain write, in a table of its own
}

func newTailItem(e *chatv1.LogEntry, expires, savedAt time.Time) tailItem {
	return tailItem{entry: e, size: proto.Size(e) + rowOverhead, expires: expires, savedAt: savedAt}
}

// Limits are settings of the service.
type Limits struct {
	MaxTasks int // unfinished tasks of one user; then new messages are refused
	// PushWait is how long a connected phone has to confirm a message before a
	// push is sent.
	PushWait time.Duration
	Split    Split
	Fixes    Fixes
	// Group: the owner of the log is a group. It has no devices, notifications or
	// ticks, and its messages stay until they expire. Only with Split.Journal.
	Group bool
	// Shared: messages of groups are only in the logs of the groups. Only with
	// Split.Journal, and not with Group.
	Shared bool
	// KeepHistory: what all devices have stays in the tables until it expires, and a new
	// phone gets it. Only with Split.Journal.
	KeepHistory bool
}

// Fixes correct ticks that the first rules get wrong. The zero value is the
// first rules, byte for byte.
type Fixes struct {
	// TickIDs: an entry with ticks of several events gets an id made of all of them.
	TickIDs bool
	// LinkedWebsite: a new website starts at what some device has confirmed, and
	// not at the end of the log.
	LinkedWebsite bool
	// CopyOrder: a member's log takes a group message only after the one that the
	// sender had sent before it. The same goes for a copy of a direct message in
	// the sender's own log.
	CopyOrder bool
	// ConfirmSkips: an answer that saves nothing, because something is not there,
	// waits until ZooKeeper has confirmed that this server is still the master.
	ConfirmSkips bool
	// BlockedTicks: a tick names the messages that its reader never gets because
	// he had blocked the sender. All servers must know the kind of row first.
	BlockedTicks bool
	// ExpiredTicks: a tick also names the times of messages that have expired
	// before any device had them. It uses the same rows as BlockedTicks.
	ExpiredTicks bool
}

// Loaded is what was read for a State. Messages holds the newest ones in order,
// and all of those above MessagesFrom.
type Loaded struct {
	Devices      map[string]*chatv1.DeviceRow
	Hidden       map[string]*chatv1.HiddenRow // may be nil
	Tasks        map[string]*chatv1.TaskRow
	Messages     []Message
	MessagesFrom int64
}

// Message is an entry with the time that it has left.
type Message struct {
	Entry *chatv1.LogEntry
	TTL   time.Duration
}

// NewState makes the state of a user. Loaded is empty for a new one.
func NewState(owner UserID, limits Limits, st Static, l Loaded, now time.Time) *State {
	s := &State{Static: st, owner: owner, limits: limits, lastSeq: st.LogSeq}
	s.clear()
	for id, d := range l.Devices {
		s.devices[id] = d
	}
	for sender, h := range l.Hidden {
		s.hidden[sender] = h
	}
	s.tailFrom = l.MessagesFrom
	for _, m := range l.Messages {
		s.appendTail(newTailItem(m.Entry, now.Add(m.TTL), time.Time{}))
	}
	for key, t := range l.Tasks {
		s.putTask(key, t)
	}
	// Each batch that raised a cursor also deleted, so nothing is left below
	// the lowest one.
	if lowest, ok := lowestCursor(s.devices); ok {
		s.deletedTo = lowest
	}
	return s
}

func (s *State) clear() {
	s.devices, s.hidden = map[string]*chatv1.DeviceRow{}, map[string]*chatv1.HiddenRow{}
	s.tail, s.tailBytes = nil, 0
	s.tasks, s.taskKeys, s.taskBytes = map[string]*chatv1.TaskRow{}, nil, 0
	s.finished, s.finishedTo, s.confirmed = map[string]bool{}, map[Work]int64{}, map[string]int64{}
	s.ticksDeleted, s.ticksLeft, s.open = 0, 0, 0
	s.ids, s.lasts = newRecent(maxIDs), newRecent(maxLasts)
	if s.journaled() {
		s.startJournal(s.journal.since)
	}
	s.groups.clear()
}

// Bytes is roughly the memory that the state takes.
func (s *State) Bytes() int {
	j := &s.journal
	return 1024 + s.groupBytes() + j.rounds.bytes() + (len(j.gaps)+len(j.oldGaps)+2*len(j.dueIDs)+len(j.done)+len(j.untold))*rowOverhead + s.tailBytes + s.taskBytes + (s.ids.len()+s.lasts.len())*2*rowOverhead + (len(s.devices)+2*len(s.hidden))*rowOverhead
}

// Apply changes the state after the batch was saved. It must be given each batch
// exactly once, in the order of the revisions.
func (s *State) Apply(b *Batch) {
	if s.journaled() {
		s.Prove() // a batch is refused if there is another master
	}
	s.Static, s.lastSeq = b.Static, b.lastSeq
	if b.Static.Deleted {
		s.clear()
		s.tailFrom, s.deletedTo, s.journal.top = b.Static.LogSeq, b.Static.LogSeq, b.lastSeq
		return
	}
	for _, r := range b.Puts {
		switch body := r.Body.(type) {
		case *chatv1.DeviceRow:
			s.devices[r.Sort] = body
		case *chatv1.HiddenRow:
			s.hidden[r.Sort] = body
		case *chatv1.IdRow:
			s.putID(r.Sort, body, b.At)
		case *chatv1.LastRow:
			s.lasts.put(r.Sort, body)
		case *chatv1.LogEntry:
			s.appendTail(newTailItem(body, b.At.Add(messageTTL), b.At))
			s.journal.top, s.journal.batchTop, s.journal.unsure = max(s.journal.top, body.Seq), body.Seq, false
			if s.limits.Group {
				s.journal.links = append(s.journal.links, body)
			}
		case *chatv1.TaskRow:
			s.putTask(r.Sort, body)
		}
	}
	s.groupNumbersSaved(b.groupNumbers)
	s.groups.gone = s.groups.gone && !b.groupsGone
	for _, key := range b.groupDone {
		s.Finish(key)
	}
	for _, key := range b.Deletes {
		if s.journaled() {
			s.taskDeleted(key.Sort)
		} else {
			s.deleteTask(key.Sort)
		}
	}
	if b.DeleteMessagesUpTo > 0 && s.journaled() {
		s.journal.toldDeleted = b.DeleteMessagesUpTo
		s.rowsDeleted(PlainWrite{DeleteMessagesTo: b.DeleteMessagesUpTo})
	} else if b.DeleteMessagesUpTo > 0 {
		s.deletedTo = max(s.deletedTo, b.DeleteMessagesUpTo)
		n, _ := s.find(b.DeleteMessagesUpTo + 1)
		s.dropTail(n, b.DeleteMessagesUpTo)
	}
}

// find returns the index of the first message in memory with this seq or higher.
func (s *State) find(seq int64) (int, bool) {
	return slices.BinarySearchFunc(s.tail, seq, func(it tailItem, seq int64) int {
		switch {
		case it.entry.Seq < seq:
			return -1
		case it.entry.Seq > seq:
			return 1
		}
		return 0
	})
}

func (s *State) appendTail(it tailItem) { s.insertTail(len(s.tail), it) }

func (s *State) insertTail(at int, it tailItem) {
	s.tail = slices.Insert(s.tail, at, it)
	s.tailBytes += it.size
	s.limitTail()
}

// limitTail forgets the oldest messages if there are too many.
func (s *State) limitTail() {
	n, bytes := 0, s.tailBytes
	for len(s.tail)-n > maxTail || bytes > maxTailBytes && len(s.tail)-n > 1 {
		bytes -= s.tail[n].size
		n++
	}
	if n > 0 {
		s.dropTail(n, s.tail[n-1].entry.Seq)
	}
}

// dropTail forgets the first n messages, which are those up to a seq.
func (s *State) dropTail(n int, upTo int64) {
	for _, it := range s.tail[:n] {
		s.tailBytes -= it.size
		if it.plain {
			s.ticksLeft = max(s.ticksLeft, it.entry.Seq)
		} else {
			s.journal.messageLeft = max(s.journal.messageLeft, it.entry.Seq)
		}
	}
	s.tail = slices.Delete(s.tail, 0, n)
	s.tailFrom = max(s.tailFrom, upTo)
}

func (s *State) putTask(key string, t *chatv1.TaskRow) {
	i, exists := slices.BinarySearch(s.taskKeys, key)
	if exists {
		s.taskBytes -= proto.Size(s.tasks[key]) + rowOverhead
		s.journal.open.add(s.tasks[key], -1)
	} else {
		s.taskKeys = slices.Insert(s.taskKeys, i, key)
	}
	s.tasks[key] = t
	s.journal.open.add(t, 1)
	s.taskBytes += proto.Size(t) + rowOverhead
}

func (s *State) deleteTask(key string) {
	if i, exists := slices.BinarySearch(s.taskKeys, key); exists {
		s.taskBytes -= proto.Size(s.tasks[key]) + rowOverhead
		s.journal.open.add(s.tasks[key], -1)
		s.taskKeys = slices.Delete(s.taskKeys, i, i+1)
		delete(s.tasks, key)
		delete(s.finished, key)
	}
}

// Remember stores a row that a plan asked for. row is nil if it does not exist.
func (s *State) Remember(key RowKey, row proto.Message) {
	switch key.Kind {
	case KindID:
		found, _ := row.(*chatv1.IdRow)
		if known, _ := s.id(key.Sort); known == nil || found != nil { // it can have come while it was read
			s.putID(key.Sort, found, time.Time{})
		}
	case KindLast:
		s.lasts.put(key.Sort, row)
	}
}

// Owner is the user of this log.
func (s *State) Owner() UserID { return s.owner }

// Device returns a device's row, or nil.
func (s *State) Device(id DeviceID) *chatv1.DeviceRow { return s.devices[id.String()] }

// ActiveDevices returns the devices that can connect.
func (s *State) ActiveDevices() map[DeviceID]*chatv1.DeviceRow {
	active := map[DeviceID]*chatv1.DeviceRow{}
	for text, row := range s.devices {
		if id, err := ParseID[DeviceID](text); err == nil && row.State == chatv1.DeviceRowState_DEVICE_ROW_STATE_ACTIVE {
			active[id] = row
		}
	}
	return active
}

// DevicesNow returns the ids of all devices that are not removed.
func (s *State) DevicesNow() []string {
	var ids []string
	for id, row := range s.devices {
		if row.State != chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED {
			ids = append(ids, id)
		}
	}
	return ids
}

// TailFrom is the seq up to which messages may exist only in the database.
func (s *State) TailFrom() int64 { return s.tailFrom }

// Entry is a message for a device.
type Entry struct {
	*chatv1.LogEntry
	Size    int
	SavedAt time.Time // zero if another server saved it, or this one long ago
}

// Entries returns messages after a seq and up to Settled, from memory. The caller
// must first read those up to TailFrom from the database.
func (s *State) Entries(after int64, limit, bytes int, now time.Time) []Entry {
	first, _ := s.find(after + 1)
	settled := s.Settled()
	var list []Entry
	for _, it := range s.tail[first:] {
		if it.entry.Seq > settled || len(list) == limit || len(list) > 0 && bytes < it.size {
			break
		}
		if it.expires.After(now) {
			list = append(list, Entry{WithoutPrev(it.entry), it.size, it.savedAt})
			bytes -= it.size
		}
	}
	return list
}

// Task is saved work that is not finished.
type Task struct {
	Key string
	*chatv1.TaskRow

	// Only with the journal.
	Report bool     // copies and ticks: the workers tell this server who is left
	After  string   // a copy goes only to logs that have this message; empty: to all
	Left   []string // only these users; nil: everybody
}

// Tasks returns the unfinished tasks in order.
func (s *State) Tasks() []Task {
	list := make([]Task, 0, s.TaskCount())
	for _, key := range s.taskKeys {
		if !s.finished[key] {
			t := Task{Key: key, TaskRow: s.tasks[key]}
			t.Report = s.journaled() && (t.GetCopy() != nil || t.GetReceipts() != nil)
			list = append(list, t)
		}
	}
	if s.journaled() {
		list = append(list, s.journal.rounds.open()...)
		for _, key := range sortedKeys(s.groups.tasks) {
			list = append(list, s.groups.tasks[key].Task)
		}
	}
	return list
}

// Oldest returns the first unfinished task, or nil.
func (s *State) Oldest() *chatv1.TaskRow {
	for _, key := range s.taskKeys {
		if !s.finished[key] {
			return s.tasks[key]
		}
	}
	if rounds := s.journal.rounds.rounds; len(rounds) > 0 {
		return rounds[0].open[0].TaskRow
	}
	for _, key := range sortedKeys(s.groups.tasks) {
		return s.groups.tasks[key].TaskRow
	}
	return nil
}

// TaskCount is the number of unfinished tasks.
func (s *State) TaskCount() int {
	n := len(s.taskKeys) - len(s.finished)
	if s.journaled() {
		n += s.journal.rounds.count() + len(s.groups.tasks)
	}
	return n
}

// FinishedRows is the number of finished tasks that still have a row.
func (s *State) FinishedRows() int { return len(s.finished) }

// HasTask reports whether a task is still unfinished.
func (s *State) HasTask(key string) bool {
	if _, open := s.groups.tasks[key]; open {
		return true
	}
	if s.journaled() && s.tasks[key] == nil {
		return slices.ContainsFunc(s.journal.rounds.open(), func(t Task) bool { return t.Key == key })
	}
	return s.tasks[key] != nil && !s.finished[key]
}

// lowestCursor is the seq that all devices have confirmed. Without a device it
// is false: then messages wait for the next one.
func lowestCursor(devices map[string]*chatv1.DeviceRow) (lowest int64, ok bool) {
	for _, d := range devices {
		if d.State == chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED {
			continue
		}
		if !ok || d.AckedSeq < lowest {
			lowest, ok = d.AckedSeq, true
		}
	}
	return lowest, ok
}

func isPhone(d *chatv1.DeviceRow) bool { return d.GetKind() == commonv1.DeviceKind_DEVICE_KIND_PHONE }

// recent is a map that forgets what was not used for the longest time.
type recent struct {
	max   int
	order *list.List // of *recentItem, the last used first
	items map[string]*list.Element
}

type recentItem struct {
	key string
	row proto.Message
	at  time.Time // when it came; only with the journal
}

func newRecent(limit int) *recent {
	return &recent{max: limit, order: list.New(), items: map[string]*list.Element{}}
}

func (r *recent) len() int { return len(r.items) }

func (r *recent) get(key string) (row proto.Message, known bool) {
	e := r.items[key]
	if e == nil {
		return nil, false
	}
	r.order.MoveToFront(e)
	return e.Value.(*recentItem).row, true
}

func (r *recent) put(key string, row proto.Message) { r.putAt(key, row, time.Time{}) }

// putAt also notes when the row came. If it has to forget a row that exists, it
// returns the time at which that one came.
func (r *recent) putAt(key string, row proto.Message, at time.Time) (forgotten time.Time, ok bool) {
	if e := r.items[key]; e != nil {
		it := e.Value.(*recentItem)
		it.row, it.at = row, at
		r.order.MoveToFront(e)
		return forgotten, false
	}
	r.items[key] = r.order.PushFront(&recentItem{key, row, at})
	if len(r.items) <= r.max {
		return forgotten, false
	}
	oldest := r.order.Back()
	r.order.Remove(oldest)
	it := oldest.Value.(*recentItem)
	delete(r.items, it.key)
	return it.at, it.row != nil
}

// rows returns what exists, the least recently used first.
func (r *recent) rows(kind Kind) []Row {
	var rows []Row
	for e := r.order.Back(); e != nil; e = e.Prev() {
		if it := e.Value.(*recentItem); it.row != nil {
			rows = append(rows, Row{RowKey: RowKey{kind, it.key}, Body: it.row})
		}
	}
	return rows
}

// Snapshot returns the whole state as one batch from revision 0. What plain
// writes have saved is not in it: a new master reads that itself.
func (s *State) Snapshot(now time.Time) *Batch {
	b := &Batch{ToRev: s.Rev, Static: s.Static, At: now, DeleteMessagesUpTo: s.tailFrom, lastSeq: s.LogSeq}
	for _, id := range sortedKeys(s.devices) {
		b.Puts = append(b.Puts, Row{RowKey: RowKey{KindDevice, id}, Body: s.devices[id]})
	}
	for _, sender := range sortedKeys(s.hidden) {
		b.Puts = append(b.Puts, Row{RowKey: RowKey{KindHidden, sender}, Body: s.hidden[sender]})
	}
	for _, r := range s.ids.rows(KindID) {
		if !s.journal.unsure || r.Body.(*chatv1.IdRow).Seq <= s.journal.sureTo {
			b.Puts = append(b.Puts, r)
		}
	}
	b.Puts = append(b.Puts, s.lasts.rows(KindLast)...)
	for _, it := range s.tail {
		if !it.plain {
			b.Puts = append(b.Puts, Row{RowKey: RowKey{KindMessage, SeqKey(it.entry.Seq)}, Body: it.entry})
		}
	}
	for _, key := range s.taskKeys {
		if !s.journal.plainTasks[key] {
			b.Puts = append(b.Puts, Row{RowKey: RowKey{KindTask, key}, Body: s.tasks[key]})
		}
	}
	for _, key := range sortedKeys(s.journal.untold) { // finished, but the row can exist
		b.Puts = append(b.Puts, Row{RowKey: RowKey{KindTask, key}, Body: &chatv1.TaskRow{}})
	}
	return b
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, strings.Compare)
	return keys
}
