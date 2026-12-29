package userlog

import (
	"cmp"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
)

const (
	active    = chatv1.DeviceRowState_DEVICE_ROW_STATE_ACTIVE
	loggedOut = chatv1.DeviceRowState_DEVICE_ROW_STATE_LOGGED_OUT
	removed   = chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED

	checkDevicesEvery = 24 * time.Hour
)

// newID makes the id of an entry that nobody repeats.
func (s *State) newID(b *Batch) string {
	return uuid.NewSHA1(uuid.UUID(s.owner), []byte("entry:"+SeqKey(b.lastSeq+1))).String()
}

// Ticks are the highest positions for each sender and chat.
type Ticks map[tickKey]*commonv1.Position

type tickKey struct {
	sender string
	kind   commonv1.ChatKind
	chat   string // from the view of the reader
}

func (t Ticks) raise(key tickKey, p *commonv1.Position) {
	if old := t[key]; old == nil || Later(p, old) {
		t[key] = p
	}
}

// ticked reports whether the sender of a message sees ticks for it.
func ticked(c *chatv1.Content) bool {
	switch c.GetKind().(type) {
	case *chatv1.Content_Text, *chatv1.Content_Media, *chatv1.Content_Gif:
		return true
	}
	return false
}

// Add notes that the owner of a log received an entry. Edits, deletes, reactions
// and the owner's own messages cause no tick.
func (t Ticks) Add(owner UserID, e *chatv1.LogEntry) {
	m := e.GetMessage()
	if m == nil || m.SenderId == owner.String() {
		return
	}
	if ticked(m.Content) {
		t.raise(tickKey{m.SenderId, m.Chat.GetKind(), m.Chat.GetId()},
			&commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId})
	}
}

// addTicks adds one task for each sender.
func (s *State) addTicks(b *Batch, ticks Ticks, kind chatv1.ReceiptKind, trace map[string]string) {
	receipts := map[string][]*chatv1.Receipt{}
	keys := make([]tickKey, 0, len(ticks))
	for key := range ticks {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b tickKey) int {
		return cmp.Or(cmp.Compare(a.sender, b.sender), cmp.Compare(a.kind, b.kind), cmp.Compare(a.chat, b.chat))
	})
	for _, key := range keys {
		chat := Group(key.chat)
		if key.kind == commonv1.ChatKind_CHAT_KIND_DIRECT {
			chat = Direct(s.owner.String()) // as the sender sees it
		}
		receipts[key.sender] = append(receipts[key.sender], &chatv1.Receipt{
			Chat: chat, FromUserId: s.owner.String(), Kind: kind, UpTo: ticks[key], Except: b.exceptions(key, ticks[key]),
		})
	}
	for _, sender := range sortedKeys(receipts) {
		b.addTask(trace, func(meta *commonv1.EventMeta) *chatv1.TaskRow {
			return &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{
				Receipts: &chatv1.ReceiptBatch{Meta: meta, ToUserId: sender, Receipts: receipts[sender]},
			}}
		})
	}
}

// Acks are the highest seqs that devices have confirmed.
type Acks map[DeviceID]int64

// Unread returns the range of messages that PlanAcks needs but that are not in
// memory: those after from, up to to. It is empty if from >= to.
func (s *State) Unread(acks Acks) (from, to int64) {
	highest := int64(0)
	for id, seq := range acks {
		if d := s.devices[id.String()]; d != nil && d.State != removed {
			highest = max(highest, min(seq, s.Settled()))
		}
	}
	return s.DeliveredSeq, min(highest, s.tailFrom)
}

// PlanAcks raises cursors. When any device is the first to confirm a message,
// its sender is told. older has the ticks for the messages that Unread named.
func (s *State) PlanAcks(b *Batch, acks Acks, older Ticks) {
	if b.gone() {
		return
	}
	highest, first := s.DeliveredSeq, "" // and the device that has it
	phoneHas := int64(0)
	for id, seq := range acks {
		d := b.device(id.String())
		seq = min(seq, s.Settled()) // nobody has more than that
		if d == nil || d.State == removed || seq <= d.AckedSeq {
			continue
		}
		d = proto.CloneOf(d)
		d.AckedSeq = seq
		b.putDevice(id.String(), d)
		if seq > highest {
			highest, first = seq, id.String()
		}
		if isPhone(d) {
			phoneHas = max(phoneHas, seq)
		}
	}
	if highest > s.DeliveredSeq {
		ticks := Ticks{}
		for key, p := range older {
			ticks.raise(key, p)
		}
		from, _ := s.find(s.DeliveredSeq + 1)
		for _, it := range s.tail[from:] {
			if it.entry.Seq > highest {
				break
			}
			if s.limits.Fixes.ExpiredTicks && !it.expires.After(b.At) {
				continue // it was there for too long
			}
			ticks.Add(s.owner, it.entry)
		}
		b.Static.DeliveredSeq = highest
		if s.limits.Fixes.ExpiredTicks {
			b.noteComplete(first, highest)
		}
		s.addTicks(b, ticks, chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED, nil)
	}
	if phoneHas > 0 {
		b.tasks(func(key string, t *chatv1.TaskRow) {
			if seq := t.GetPush().GetSeq(); seq > 0 && seq <= phoneHas {
				b.dropTask(key)
			}
		})
	}
}

// PlanDone deletes tasks that Kafka has confirmed. If the batch is written
// anyway, it also deletes those that were noted as finished before.
func (s *State) PlanDone(b *Batch, keys map[string]bool) {
	for key := range keys {
		b.dropTask(key)
	}
	if !b.Empty() {
		for key := range s.finished {
			b.dropTask(key)
		}
	}
}

// PlanRegister makes the log keep messages for a device. A device that is known
// keeps its cursor. Its only error is ErrDeviceGone.
func (s *State) PlanRegister(b *Batch, id string, kind commonv1.DeviceKind, inheritFrom string) error {
	if b.gone() {
		return ErrDeviceGone
	}
	if d := b.device(id); d != nil {
		if d.State == removed {
			return ErrDeviceGone
		}
		return nil
	}
	d := &chatv1.DeviceRow{Kind: kind, State: active}
	if kind == commonv1.DeviceKind_DEVICE_KIND_WEB {
		d.AckedSeq = b.lastSeq // older chats come from the phone
		if s.limits.Fixes.LinkedWebsite {
			// It also gets what no device has yet: its first ack would otherwise count
			// as an ack for that too. And it gets what only the phone does not have
			// yet, because that can be missing in the copy of the chats.
			d.AckedSeq = min(b.Static.DeliveredSeq, b.phoneCursor())
		}
	} else if inheritFrom != "" {
		d.AckedSeq = b.device(inheritFrom).GetAckedSeq()
	}
	if s.limits.Fixes.ExpiredTicks {
		d.CompleteUntilMs = b.completeUntil()
	}
	b.putDevice(id, d)
	return nil
}

// setDevice moves a device forward to a state, never back.
func (s *State) setDevice(b *Batch, id string, to chatv1.DeviceRowState) {
	d := b.device(id)
	if d == nil {
		if to != removed {
			b.skip()
			return
		}
		d = &chatv1.DeviceRow{} // so that a late RegisterDevice cannot bring it back
	}
	if d.State >= to {
		return
	}
	d = proto.CloneOf(d)
	d.State = to
	b.putDevice(id, d)
}

// PlanUserEvent applies an event of the User service, except UserDeleted. Its
// errors are those of PlanAppend.
func (s *State) PlanUserEvent(b *Batch, e *userv1.UserEvent, trace map[string]string) error {
	if b.gone() {
		return nil
	}
	area := chatv1.AccountArea_ACCOUNT_AREA_DEVICES
	switch change := e.Change.(type) {
	case *userv1.UserEvent_DeviceLoggedOut:
		s.setDevice(b, change.DeviceLoggedOut.DeviceId, loggedOut)
		return nil
	case *userv1.UserEvent_DeviceRemoved:
		s.setDevice(b, change.DeviceRemoved.DeviceId, removed)
	case *userv1.UserEvent_DeviceLinked:
	case *userv1.UserEvent_ProfileChanged:
		area = chatv1.AccountArea_ACCOUNT_AREA_PROFILE
	case *userv1.UserEvent_BlocksChanged:
		area = chatv1.AccountArea_ACCOUNT_AREA_BLOCKS
	default:
		return nil // newer than this code
	}
	return s.PlanAppend(b, &chatv1.LogEntry{EntryId: e.Meta.GetEventId(), Body: &chatv1.LogEntry_AccountChanged{
		AccountChanged: &chatv1.AccountChanged{Area: area},
	}}, trace)
}

// PlanDeleteAccount removes everything but the static row, so that later copies
// are thrown away. It returns ErrBusy while messages, ticks or media links of
// others still wait to be sent: they were already confirmed to their senders.
func (s *State) PlanDeleteAccount(b *Batch) error {
	if b.gone() {
		return nil
	}
	if !b.Empty() {
		return ErrBusy // it must be alone in its batch
	}
	for _, t := range s.Tasks() {
		if t.GetPush() == nil {
			return ErrBusy
		}
	}
	b.Static.Deleted = true
	return nil
}

// Listed is a device as the User service knows it.
type Listed struct {
	ID     string
	Kind   commonv1.DeviceKind
	Active bool
}

// DevicesDue reports whether the devices must be compared with User again.
func (s *State) DevicesDue(now time.Time) bool {
	return !s.Deleted && now.UnixMilli()-s.DevicesCheckedAtMs > checkDevicesEvery.Milliseconds()
}

// PlanDevicesChecked repairs the devices. noted are the ones that this log had
// before User was asked: a newer one is not in the list yet, and must stay.
func (s *State) PlanDevicesChecked(b *Batch, noted []string, listed []Listed) {
	if b.gone() {
		return
	}
	inUse := map[string]bool{}
	for _, l := range listed {
		inUse[l.ID] = true
		if l.Active && b.device(l.ID) == nil {
			_ = s.PlanRegister(b, l.ID, l.Kind, "") // fails only for a known device
		}
	}
	for _, id := range noted {
		if !inUse[id] {
			s.setDevice(b, id, removed)
		}
	}
	b.Static.DevicesCheckedAtMs = b.At.UnixMilli()
}
