package onelog

import (
	"cmp"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// books are what the test knows by itself. They are guarded by world.mu.
type books struct {
	ids      map[int64]string // the entry of each seq that a write had
	landed   map[int64]bool
	items    []*item // in the order of the first try
	byID     map[string]*item
	onDevice map[string]bool             // some device has had this entry
	told     map[line]*commonv1.Position // delivered ticks that have left the server
	asked    map[line]*commonv1.Position // reads that a device has told, before the answer
	pushed   map[string]bool             // messages with a notification
	read     []*readMark                 // reads that were confirmed
}

// line is the messages of one sender in a group, or in the direct chat if group is
// empty.
type line struct{ sender, group string }

// item is an entry that somebody gave to the log.
type item struct {
	id      string
	line    line
	at      *commonv1.Position // of a message
	ticked  bool               // its sender gets ticks
	ownCopy bool               // of a message that the owner sent to somebody
	device  string             // that sent it, if the owner did
	began   time.Time
	done    bool // the caller was told that it is saved
	alone   bool // a try of this own copy may have found no other device to save it for
	toGroup bool // the members need copies
	direct  bool // the sender needs a copy
}

type readMark struct {
	device *device
	line   line
	upTo   *commonv1.Position
	began  time.Time
}

func newBooks() books {
	return books{pushed: map[string]bool{}, ids: map[int64]string{}, landed: map[int64]bool{}, byID: map[string]*item{}, onDevice: map[string]bool{},
		told: map[line]*commonv1.Position{}, asked: map[line]*commonv1.Position{}}
}

func groupOf(c *commonv1.ChatRef) string {
	if c.GetKind() == commonv1.ChatKind_CHAT_KIND_GROUP {
		return c.Id
	}
	return ""
}

func raise(to map[line]*commonv1.Position, l line, p *commonv1.Position) {
	if old := to[l]; old == nil || userlog.Later(p, old) {
		to[l] = p
	}
}

// covers reports whether a tick up to p counts for a message.
func covers(p, message *commonv1.Position) bool { return p != nil && !userlog.Later(message, p) }

// add notes that somebody is about to give an entry to the log. w.mu is held.
func (w *world) add(it *item) *item {
	it.began, it.alone = time.Now(), w.nobodyElse(it)
	w.items = append(w.items, it)
	w.byID[it.id] = it
	return it
}

// accepted notes that the caller was told that the entry is saved. w.mu is held.
func (w *world) accepted(it *item, savedAtMs int64) {
	if savedAtMs > 0 {
		at := &commonv1.Position{SavedAtMs: savedAtMs, MessageId: it.id}
		if it.at != nil && it.at.SavedAtMs != savedAtMs {
			w.wrong("message %s was saved at two times", short(it.id))
		}
		it.at = at
	}
	if it.done {
		return
	}
	it.done, it.alone = true, it.alone || w.nobodyElse(it)
	w.n["entries confirmed"]++
	w.note("%s is confirmed", short(it.id))
	if it.ticked && covers(w.told[it.line], it.at) && !w.onDevice[it.id] {
		w.wrong("message %s had a double tick before any device had it", short(it.id))
	}
}

// nobodyElse reports whether it is a copy of an own message, and the owner has no
// device but the one that sent it. Then the log saves nothing and asks for no order.
// w.mu is held.
func (w *world) nobodyElse(it *item) bool {
	for _, d := range w.devices {
		if d.id.String() != it.device && !d.since.IsZero() && !d.removed {
			return false
		}
	}
	return it.ownCopy
}

// used notes that a write has an entry with this seq. w.mu is held.
func (w *world) used(e *chatv1.LogEntry) {
	if id, known := w.ids[e.Seq]; known && id != e.EntryId {
		w.wrong("seq %d is used for %s and %s", e.Seq, short(id), short(e.EntryId))
	}
	w.ids[e.Seq] = e.EntryId
}

// checkTick is called when ticks leave the server. w.mu is held.
func (w *world) checkTick(t userlog.Task) {
	for _, r := range t.GetReceipts().GetReceipts() {
		l := line{t.GetReceipts().ToUserId, groupOf(r.Chat)}
		if r.Kind == chatv1.ReceiptKind_RECEIPT_KIND_READ {
			if !covers(w.asked[l], r.UpTo) {
				w.wrong("a false read tick for %s", short(r.UpTo.MessageId))
			}
		}
		if it := w.byID[r.UpTo.MessageId]; it == nil || it.line != l {
			w.wrong("a tick names %s, which this sender did not send there", short(r.UpTo.MessageId))
		}
		if !w.onDevice[r.UpTo.MessageId] {
			w.wrong("a false tick for %s", short(r.UpTo.MessageId))
		}
		for _, it := range w.items {
			if it.line == l && it.done && it.ticked && covers(r.UpTo, it.at) && !w.onDevice[it.id] {
				w.wrong("the tick for %s also counts for %s, which no device has", short(r.UpTo.MessageId), short(it.id))
			}
		}
		raise(w.told, l, r.UpTo)
	}
}

// check compares the books with what happened, when everything is quiet.
func (w *world) check() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.checkDevices()
	w.checkOthers(func(*item) bool { return true })
}

// checkDevices checks what the user's devices have. w.mu is held.
func (w *world) checkDevices() {
	for _, d := range w.devices {
		if d.removed {
			continue
		}
		name := short(d.id.String())
		last := map[line]*commonv1.Position{}
		for _, e := range d.entries {
			m := e.GetMessage()
			if m == nil {
				continue
			}
			l := line{m.SenderId, groupOf(m.Chat)}
			if m.SenderId == w.owner.String() && l.group == "" {
				l.group = m.Chat.Id // the other person
			}
			at := &commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId}
			if w.byID[m.MessageId].alone {
				continue // it was not saved then, and came again when there was another device
			}
			if covers(last[l], at) {
				w.wrong("device %s got %s after %s, a later message of its sender", name, short(m.MessageId), short(last[l].MessageId))
			}
			last[l] = at
		}
		for _, it := range w.items {
			if !it.done || !it.began.After(d.since) && !d.owed[it.id] || it.ownCopy && it.device == d.id.String() {
				continue
			}
			if d.known[it.id] == 0 {
				w.wrong("device %s does not have %s, which was confirmed", name, short(it.id))
			}
		}
		for _, r := range w.read {
			if r.device != d && r.began.After(d.since) && !covers(d.readUpTo[r.line], r.upTo) {
				w.wrong("device %s does not know that %s was read", name, short(r.upTo.MessageId))
			}
		}
	}
}

// checkOthers checks that everybody else has the copies and ticks. confirmed says
// whether a device has confirmed the entry. w.mu is held.
func (w *world) checkOthers(confirmed func(*item) bool) {
	for _, it := range w.items {
		if !it.done {
			continue
		}
		if n := w.around[it.line.sender]; it.ticked && confirmed(it) && !covers(n.ticks[it.line], it.at) {
			w.wrong("the sender of %s never got its double tick", short(it.id))
		}
		if it.direct && !w.around[it.line.sender].has[it.id] {
			w.wrong("the other devices of the sender never got %s", short(it.id))
		}
		for _, member := range w.members {
			if it.toGroup && !w.around[member].has[it.id] {
				w.wrong("%s never got a copy of %s", short(member), short(it.id))
			}
		}
	}
	for _, r := range w.read {
		if !covers(w.around[r.line.sender].reads[r.line], r.upTo) {
			w.wrong("the sender of %s never got its read tick", short(r.upTo.MessageId))
		}
	}
}

// cursors is what the store knows about the devices.
func (w *world) cursors() map[string]int64 {
	cursors := map[string]int64{}
	w.db(time.Now(), func(m *storetest.Memory) {
		log, err := m.Load(w.ctx, w.owner)
		rows, err2 := m.LoadPlain(w.ctx, w.owner)
		if err := cmp.Or(err, err2); err != nil {
			w.t.Error(err)
		}
		for id, d := range log.Devices {
			cursors[id] = max(d.AckedSeq, rows.Confirmed[id])
		}
	})
	return cursors
}

// checkUntouched checks that all work was done of which the store knows, although no
// device and no caller came. cursors is what it knows about the devices.
func (w *world) checkUntouched(cursors map[string]int64) {
	now := w.cursors()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.checkOthers(func(it *item) bool {
		for _, d := range w.devices {
			if at := d.known[it.id]; at > 0 && at <= cursors[d.id.String()] {
				return true
			}
		}
		return false
	})
	for _, it := range w.items {
		at := w.phone.known[it.id]
		if it.done && it.ticked && (at == 0 || at > now[w.phone.id.String()]) && !w.pushed[it.id] && !covers(w.asked[it.line], it.at) {
			w.wrong("the phone, which is away, got no notification for %s", short(it.id))
		}
	}
}

// checkTables checks that a quiet user leaves nothing but ids and numbers.
func (w *world) checkTables() {
	var log, entries, tasks, plain, hints int
	w.db(time.Now(), func(m *storetest.Memory) {
		log, tasks, hints = len(m.InLog(w.owner)), m.Rows(w.owner, userlog.KindTask), m.Hints(w.owner)
		rows, err := m.LoadPlain(w.ctx, w.owner)
		if err != nil {
			w.t.Error(err)
		}
		entries, plain = len(rows.Entries), len(rows.Tasks)
	})
	w.mu.Lock()
	defer w.mu.Unlock()
	if cmp.Or(log, entries, tasks, plain, hints) != 0 {
		w.wrong("a quiet user still has %d messages, %d plain entries, %d tasks, %d plain tasks, %d hints", log, entries, tasks, plain, hints)
	}
}
