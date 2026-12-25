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

	devices map[string]*chatv1.DeviceRow
	// tail has every message with a seq above tailFrom.
	tail      []tailItem
	tailFrom  int64
	tailBytes int
	deletedTo int64 // no message up to here exists any more

	tasks     map[string]*chatv1.TaskRow
	taskKeys  []string // in order
	taskBytes int

	ids   *recent // *chatv1.IdRow, or nil: known not to exist
	lasts *recent // *chatv1.LastRow, or nil
}

type tailItem struct {
	entry   *chatv1.LogEntry
	size    int
	expires time.Time
	savedAt time.Time // zero when it was read from the database
}

// Limits are settings of the service.
type Limits struct {
	MaxTasks int // unfinished tasks of one user; then new messages are refused
	// PushWait is how long a connected phone has to confirm a message before a
	// push is sent.
	PushWait time.Duration
}

// Loaded is what was read for a State. Messages holds the newest ones in order,
// and all of those above MessagesFrom.
type Loaded struct {
	Devices      map[string]*chatv1.DeviceRow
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
	s := &State{Static: st, owner: owner, limits: limits}
	s.clear()
	for id, d := range l.Devices {
		s.devices[id] = d
	}
	s.tailFrom = l.MessagesFrom
	for _, m := range l.Messages {
		s.appendTail(m.Entry, now.Add(m.TTL), time.Time{})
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
	s.devices = map[string]*chatv1.DeviceRow{}
	s.tail, s.tailBytes = nil, 0
	s.tasks, s.taskKeys, s.taskBytes = map[string]*chatv1.TaskRow{}, nil, 0
	s.ids, s.lasts = newRecent(maxIDs), newRecent(maxLasts)
}

// Bytes is roughly the memory that the state takes.
func (s *State) Bytes() int {
	return 1024 + s.tailBytes + s.taskBytes + (s.ids.len()+s.lasts.len())*2*rowOverhead + len(s.devices)*rowOverhead
}

// Apply changes the state after the batch was saved. It must be given each batch
// exactly once, in the order of the revisions.
func (s *State) Apply(b *Batch) {
	s.Static = b.Static
	if b.Static.Deleted {
		s.clear()
		s.tailFrom, s.deletedTo = b.Static.LogSeq, b.Static.LogSeq
		return
	}
	for _, r := range b.Puts {
		switch body := r.Body.(type) {
		case *chatv1.DeviceRow:
			s.devices[r.Sort] = body
		case *chatv1.IdRow:
			s.ids.put(r.Sort, body)
		case *chatv1.LastRow:
			s.lasts.put(r.Sort, body)
		case *chatv1.LogEntry:
			s.appendTail(body, b.At.Add(messageTTL), b.At)
		case *chatv1.TaskRow:
			s.putTask(r.Sort, body)
		}
	}
	for _, key := range b.Deletes {
		s.deleteTask(key.Sort)
	}
	if b.DeleteMessagesUpTo > 0 {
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

func (s *State) appendTail(e *chatv1.LogEntry, expires, savedAt time.Time) {
	it := tailItem{e, proto.Size(e) + rowOverhead, expires, savedAt}
	s.tail = append(s.tail, it)
	s.tailBytes += it.size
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
	}
	s.tail = slices.Delete(s.tail, 0, n)
	s.tailFrom = max(s.tailFrom, upTo)
}

func (s *State) putTask(key string, t *chatv1.TaskRow) {
	i, exists := slices.BinarySearch(s.taskKeys, key)
	if exists {
		s.taskBytes -= proto.Size(s.tasks[key]) + rowOverhead
	} else {
		s.taskKeys = slices.Insert(s.taskKeys, i, key)
	}
	s.tasks[key] = t
	s.taskBytes += proto.Size(t) + rowOverhead
}

func (s *State) deleteTask(key string) {
	if i, exists := slices.BinarySearch(s.taskKeys, key); exists {
		s.taskBytes -= proto.Size(s.tasks[key]) + rowOverhead
		s.taskKeys = slices.Delete(s.taskKeys, i, i+1)
		delete(s.tasks, key)
	}
}

// Remember stores a row that a plan asked for. row is nil if it does not exist.
func (s *State) Remember(key RowKey, row proto.Message) {
	switch key.Kind {
	case KindID:
		s.ids.put(key.Sort, row)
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

// Entries returns messages after a seq, from memory. The caller must first read
// those up to TailFrom from the database.
func (s *State) Entries(after int64, limit, bytes int, now time.Time) []Entry {
	first, _ := s.find(after + 1)
	var list []Entry
	for _, it := range s.tail[first:] {
		if len(list) == limit || len(list) > 0 && bytes < it.size {
			break
		}
		if it.expires.After(now) {
			list = append(list, Entry{it.entry, it.size, it.savedAt})
			bytes -= it.size
		}
	}
	return list
}

// Task is saved work that was not sent yet.
type Task struct {
	Key string
	*chatv1.TaskRow
}

// Tasks returns the unfinished tasks in order.
func (s *State) Tasks() []Task {
	list := make([]Task, len(s.taskKeys))
	for i, key := range s.taskKeys {
		list[i] = Task{key, s.tasks[key]}
	}
	return list
}

// TaskCount is the number of unfinished tasks.
func (s *State) TaskCount() int { return len(s.taskKeys) }

// HasTask reports whether a task is still there.
func (s *State) HasTask(key string) bool { return s.tasks[key] != nil }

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
	order *list.List // of *recentItem, the newest first
	items map[string]*list.Element
}

type recentItem struct {
	key string
	row proto.Message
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

func (r *recent) put(key string, row proto.Message) {
	if e := r.items[key]; e != nil {
		e.Value.(*recentItem).row = row
		r.order.MoveToFront(e)
		return
	}
	r.items[key] = r.order.PushFront(&recentItem{key, row})
	if len(r.items) > r.max {
		oldest := r.order.Back()
		r.order.Remove(oldest)
		delete(r.items, oldest.Value.(*recentItem).key)
	}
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

// Snapshot returns the whole state as one batch from revision 0.
func (s *State) Snapshot(now time.Time) *Batch {
	b := &Batch{ToRev: s.Rev, Static: s.Static, At: now, DeleteMessagesUpTo: s.tailFrom}
	for _, id := range sortedKeys(s.devices) {
		b.Puts = append(b.Puts, Row{RowKey: RowKey{KindDevice, id}, Body: s.devices[id]})
	}
	b.Puts = append(b.Puts, s.ids.rows(KindID)...)
	b.Puts = append(b.Puts, s.lasts.rows(KindLast)...)
	for _, it := range s.tail {
		b.Puts = append(b.Puts, Row{RowKey: RowKey{KindMessage, SeqKey(it.entry.Seq)}, Body: it.entry})
	}
	for _, t := range s.Tasks() {
		b.Puts = append(b.Puts, Row{RowKey: RowKey{KindTask, t.Key}, Body: t.TaskRow})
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
