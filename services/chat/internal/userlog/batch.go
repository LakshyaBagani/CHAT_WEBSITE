package userlog

import (
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// Batch is one atomic change. The same value goes to the database, to
// State.Apply and to the slaves. When Static.Deleted is set, the batch removes
// all rows of the user.
type Batch struct {
	FromRev, ToRev     int64
	Static             Static
	At                 time.Time
	Puts               []Row
	Deletes            []RowKey // only tasks
	DeleteMessagesUpTo int64    // 0: none

	s         *State
	put       map[RowKey]proto.Message // the rows of Puts, for the plans that follow
	taskSeq   int64                    // seq that the last task got
	taskCount int                      // tasks with this seq
	deleted   map[string]bool          // tasks in Deletes
}

// NewBatch starts an empty batch on top of the state. now is the time of
// everything in it.
func (s *State) NewBatch(now time.Time) *Batch {
	b := &Batch{FromRev: s.Rev, ToRev: s.Rev + 1, Static: s.Static, At: now, s: s,
		put: map[RowKey]proto.Message{}, deleted: map[string]bool{}}
	b.Static.Rev = b.ToRev
	return b
}

// Empty reports whether there is nothing to save.
func (b *Batch) Empty() bool {
	unchanged := b.s.Static
	unchanged.Rev = b.ToRev
	return len(b.Puts) == 0 && len(b.Deletes) == 0 && b.DeleteMessagesUpTo == 0 && b.Static == unchanged
}

// AddsTasks reports whether the batch has new tasks.
func (b *Batch) AddsTasks() bool {
	return slices.ContainsFunc(b.Puts, func(r Row) bool { return r.Kind == KindTask })
}

// NewIDs returns the ids that must not exist yet.
func (b *Batch) NewIDs() []string {
	var ids []string
	for _, r := range b.Puts {
		if r.OnlyIfNew {
			ids = append(ids, r.Sort)
		}
	}
	return ids
}

// gone reports whether the account is deleted, perhaps by this very batch.
func (b *Batch) gone() bool { return b.s.Deleted || b.Static.Deleted }

// Seal completes the batch after the last plan: it deletes the messages that no
// device waits for any more.
func (b *Batch) Seal() {
	if b.Static.Deleted {
		return
	}
	if lowest, ok := lowestCursor(b.devices()); ok && lowest > b.s.deletedTo {
		b.DeleteMessagesUpTo = lowest
	}
}

func (b *Batch) add(r Row) {
	known := b.put[r.RowKey] != nil
	b.put[r.RowKey] = r.Body
	if known {
		i := slices.IndexFunc(b.Puts, func(old Row) bool { return old.RowKey == r.RowKey })
		b.Puts[i] = r
		return
	}
	b.Puts = append(b.Puts, r)
}

// id returns the record of a message id. NeedError: it is not in memory.
func (b *Batch) id(id string) (*chatv1.IdRow, error) {
	row, err := b.lookup(RowKey{KindID, id}, b.s.ids)
	found, _ := row.(*chatv1.IdRow)
	return found, err
}

func (b *Batch) last(key string) (*chatv1.LastRow, error) {
	row, err := b.lookup(RowKey{KindLast, key}, b.s.lasts)
	found, _ := row.(*chatv1.LastRow)
	return found, err
}

func (b *Batch) lookup(key RowKey, cache *recent) (proto.Message, error) {
	if row := b.put[key]; row != nil {
		return row, nil
	}
	if row, known := cache.get(key.Sort); known {
		return row, nil
	}
	return nil, &NeedError{key}
}

func (b *Batch) devices() map[string]*chatv1.DeviceRow {
	all := maps.Clone(b.s.devices)
	for key, row := range b.put {
		if d, ok := row.(*chatv1.DeviceRow); ok {
			all[key.Sort] = d
		}
	}
	return all
}

func (b *Batch) device(id string) *chatv1.DeviceRow {
	if row, ok := b.put[RowKey{KindDevice, id}].(*chatv1.DeviceRow); ok {
		return row
	}
	return b.s.devices[id]
}

func (b *Batch) putDevice(id string, d *chatv1.DeviceRow) {
	r := Row{RowKey: RowKey{KindDevice, id}, Body: d}
	if d.State == chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED {
		r.TTL = removedDeviceTTL
	}
	b.add(r)
}

// otherDevice reports whether the user has a device besides this one.
func (b *Batch) otherDevice(than string, phoneOnly bool) bool {
	for id, d := range b.devices() {
		if id != than && d.State != chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED && (!phoneOnly || isPhone(d)) {
			return true
		}
	}
	return false
}

func (b *Batch) nextSeq() int64 {
	b.Static.LogSeq++
	return b.Static.LogSeq
}

// nextSave gives out the save time. It always grows within this log.
func (b *Batch) nextSave() int64 {
	b.Static.LastSavedAtMs = max(b.At.UnixMilli(), b.Static.LastSavedAtMs+1)
	return b.Static.LastSavedAtMs
}

func (b *Batch) putID(id string, row *chatv1.IdRow) {
	b.add(Row{RowKey: RowKey{KindID, id}, Body: row, TTL: idTTL, OnlyIfNew: true})
}

// putEntry gives the entry its seq and adds it.
func (b *Batch) putEntry(e *chatv1.LogEntry) int64 {
	e.Seq = b.nextSeq()
	b.add(Row{RowKey: RowKey{KindMessage, SeqKey(e.Seq)}, Body: e, TTL: messageTTL})
	return e.Seq
}

// tasksWaiting counts the tasks as they will be after this batch.
func (b *Batch) tasksWaiting() int {
	n := len(b.s.taskKeys) - len(b.Deletes)
	for key := range b.put {
		if key.Kind == KindTask {
			n++
		}
	}
	return n
}

func (b *Batch) busy() bool { return b.tasksWaiting() >= b.s.limits.MaxTasks }

// addTask adds work. build gets the metadata of the event, whose id is always
// the same for one task.
func (b *Batch) addTask(trace map[string]string, build func(*commonv1.EventMeta) *chatv1.TaskRow) {
	const perSeq = 100 // the key has 2 digits
	if b.taskCount == perSeq || b.Static.LogSeq == b.s.LogSeq {
		b.nextSeq()
	}
	if b.taskSeq != b.Static.LogSeq {
		b.taskSeq, b.taskCount = b.Static.LogSeq, 0
	}
	key := taskKey(b.taskSeq, b.taskCount)
	b.taskCount++
	t := build(&commonv1.EventMeta{
		EventId:      uuid.NewSHA1(uuid.UUID(b.s.owner), []byte(key)).String(),
		OccurredAtMs: b.At.UnixMilli(),
	})
	t.Trace = trace
	b.add(Row{RowKey: RowKey{KindTask, key}, Body: t})
}

// tasks calls f for each unfinished task, also for those of this batch.
func (b *Batch) tasks(f func(key string, t *chatv1.TaskRow)) {
	for _, key := range b.s.taskKeys {
		if !b.deleted[key] {
			f(key, b.s.tasks[key])
		}
	}
	for _, r := range slices.Clone(b.Puts) {
		if t, ok := r.Body.(*chatv1.TaskRow); ok {
			f(r.Sort, t)
		}
	}
}

func (b *Batch) dropTask(key string) {
	row := RowKey{KindTask, key}
	if b.put[row] != nil {
		delete(b.put, row)
		b.Puts = slices.DeleteFunc(b.Puts, func(r Row) bool { return r.RowKey == row })
		return
	}
	if b.s.tasks[key] != nil && !b.deleted[key] {
		b.deleted[key] = true
		b.Deletes = append(b.Deletes, row)
	}
}
