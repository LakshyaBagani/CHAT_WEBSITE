package userlog

import (
	"slices"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
)

// PlanAppend adds an entry that was made somewhere else: a copy, receipts, or
// an event. A nil error means that nothing more is to be done, also when the
// entry was there already or nobody needs it. Its errors are NeedError and
// ErrBusy.
func (s *State) PlanAppend(b *Batch, entry *chatv1.LogEntry, trace map[string]string) error {
	if b.gone() {
		return nil
	}
	if entry.GetReceipts() != nil { // a repeat is harmless
		b.putEntry(&chatv1.LogEntry{EntryId: entry.EntryId, Body: entry.Body})
		return nil
	}
	known, err := b.id(entry.EntryId)
	if known != nil {
		return nil
	}
	if s.journaled() {
		if s.ownForNobody(b.devices(), entry) {
			b.skip()
			return nil
		}
		if EntryTTL(entry, b.At) <= 0 {
			return nil // its time is over
		}
		if err != nil && !s.isNew(entry) {
			return err
		}
	} // otherwise the database refuses an id that is not in memory
	if entry.GetMessage() != nil {
		return s.planCopy(b, entry, trace)
	}
	call := entry.GetMissedCall()
	if call != nil && b.busy() {
		return ErrBusy
	}
	seq := b.putEntry(&chatv1.LogEntry{EntryId: entry.EntryId, Body: entry.Body})
	b.putID(entry.EntryId, &chatv1.IdRow{SavedAtMs: b.At.UnixMilli(), Seq: seq})
	if call != nil {
		b.addPushTask(seq, trace, &notificationv1.PushCommand{Command: &notificationv1.PushCommand_MissedCall{
			MissedCall: &notificationv1.MissedCallPush{Chat: call.Chat, CallId: call.CallId, CallerId: call.CallerId, Video: call.Video},
		}})
	}
	return nil
}

// CheckOrder says whether a copy of a message may be added now: the log must have the
// message that its sender had sent before. A tick counts for everything up to a
// message, so a later one must never come first. Its errors are ErrOutOfOrder
// and NeedError.
func (s *State) CheckOrder(b *Batch, entry *chatv1.LogEntry, after string) error {
	m := entry.GetMessage()
	if after == "" || b.gone() || m.GetSenderId() == s.owner.String() && !b.keepsOwn(m.SenderDeviceId) {
		return nil // also if nobody here needs it
	}
	if known, _ := b.id(entry.EntryId); known != nil {
		return nil // a repeat
	}
	switch before, err := b.id(after); {
	case err != nil:
		return err
	case before == nil:
		return ErrOutOfOrder
	}
	return nil
}

// keepsOwn reports whether the log takes a direct message that its owner has sent from a
// device: for another device, or for a phone that he gets later.
func (b *Batch) keepsOwn(device string) bool {
	return b.s.limits.KeepHistory || b.otherDevice(device, false)
}

func (s *State) planCopy(b *Batch, entry *chatv1.LogEntry, trace map[string]string) error {
	m := entry.GetMessage()
	own := m.SenderId == s.owner.String()
	if own && !b.keepsOwn(m.SenderDeviceId) {
		b.skip()
		return nil
	}
	if m.PrevId != "" {
		prev, err := b.id(m.PrevId)
		if err != nil {
			return err
		}
		if prev == nil || prev.Hidden {
			m = proto.CloneOf(m)
			m.PrevId = "" // this user cannot get it: do not wait for it
		}
	}
	if !own && b.busy() {
		return ErrBusy
	}
	seq := b.putEntry(&chatv1.LogEntry{EntryId: entry.EntryId, Body: &chatv1.LogEntry_Message{Message: m}, GroupVersion: entry.GroupVersion})
	b.putID(entry.EntryId, &chatv1.IdRow{
		SenderId: m.SenderId, SenderDeviceId: m.SenderDeviceId, Chat: m.Chat, SavedAtMs: m.SavedAtMs, Seq: seq,
	})
	if !own {
		s.addPush(b, m, seq, trace)
	}
	return nil
}

// Read is a chat that was read on one device.
type Read struct {
	Device string
	Chat   *commonv1.ChatRef
	UpTo   []*chatv1.ReadUpTo // one for each sender; the caller has checked them
	Trace  map[string]string
}

// possible leaves out positions that are later than now, unless this log has just
// that message: the clock of the server that saved it can be ahead. An app that
// names a time to come would otherwise have read everything until then. Its errors are
// NeedError and NeedGroupError.
func (b *Batch) possible(chat *commonv1.ChatRef, upTo []*chatv1.ReadUpTo) ([]*chatv1.ReadUpTo, error) {
	now, known := b.At.UnixMilli(), make([]*chatv1.ReadUpTo, 0, len(upTo))
	for _, u := range upTo {
		if u.UpTo.GetSavedAtMs() > now {
			row, err := b.id(u.UpTo.GetMessageId())
			if err != nil {
				return nil, err
			}
			if row == nil {
				if row, err = b.needGroup(chat, u.UpTo.GetMessageId(), 0); err != nil {
					return nil, err
				}
			}
			if row == nil || row.Hidden || row.SenderId != u.SenderId || row.SavedAtMs != u.UpTo.GetSavedAtMs() {
				continue
			}
		}
		known = append(known, u)
	}
	return known, nil
}

// PlanRead tells the user's other devices, and the senders. Its errors are ErrBusy,
// NeedError and NeedGroupError.
func (s *State) PlanRead(b *Batch, r Read) error {
	if b.gone() || len(r.UpTo) == 0 {
		return nil
	}
	upTo, err := b.possible(r.Chat, r.UpTo)
	if err != nil || len(upTo) == 0 {
		return err
	}
	r.UpTo = upTo
	if b.busyForOthers() {
		return ErrBusy
	}
	if b.otherDevice(r.Device, false) {
		b.putEntry(&chatv1.LogEntry{EntryId: s.newID(b), Body: &chatv1.LogEntry_ReadSync{
			ReadSync: &chatv1.ReadSync{Chat: r.Chat, Read: r.UpTo},
		}})
	}
	ticks := Ticks{}
	var newest int64
	for _, u := range r.UpTo {
		newest = max(newest, u.UpTo.GetSavedAtMs())
		if u.SenderId != s.owner.String() {
			ticks.raise(tickKey{u.SenderId, r.Chat.Kind, r.Chat.Id}, u.UpTo)
		}
	}
	s.addTicks(b, ticks, chatv1.ReceiptKind_RECEIPT_KIND_READ, r.Trace)
	if b.otherDevice(r.Device, true) {
		s.dropReadPushes(b, r)
		b.readGroup(r)
		b.addPushTask(0, r.Trace, &notificationv1.PushCommand{Command: &notificationv1.PushCommand_Dismiss{
			Dismiss: &notificationv1.DismissPush{Chat: r.Chat, UpToMs: newest},
		}})
	}
	return nil
}

// dropReadPushes removes waiting notifications of messages that were read. They
// would otherwise be shown after the one that takes notifications away.
func (s *State) dropReadPushes(b *Batch, r Read) {
	b.tasks(func(key string, t *chatv1.TaskRow) {
		push := t.GetPush().GetCommand().GetMessage()
		if push == nil || !sameChat(push.Chat, r.Chat) {
			return
		}
		row, _ := b.id(push.MessageId)
		if wasRead(push, row, r.Chat, r.UpTo) {
			b.dropTask(key)
		}
	})
}

// wasRead reports whether the message of a notification was read. row is that of
// its id, or nil.
func wasRead(push *notificationv1.MessagePush, row *chatv1.IdRow, chat *commonv1.ChatRef, upTo []*chatv1.ReadUpTo) bool {
	if row == nil || !sameChat(push.Chat, chat) {
		return false
	}
	at := &commonv1.Position{SavedAtMs: row.SavedAtMs, MessageId: push.MessageId}
	return slices.ContainsFunc(upTo, func(u *chatv1.ReadUpTo) bool { return u.SenderId == push.SenderId && !Later(at, u.UpTo) })
}

// PlanDeleteChat tells the user's other devices to drop a chat. op is the same
// on every retry.
func (s *State) PlanDeleteChat(b *Batch, op, device string, chat *commonv1.ChatRef, upToMs int64) {
	if b.gone() {
		return
	}
	if !b.otherDevice(device, false) {
		b.skip()
		return
	}
	if known, _ := b.id(op); known != nil {
		return
	}
	seq := b.putEntry(&chatv1.LogEntry{EntryId: op, Body: &chatv1.LogEntry_ChatDeleted{
		ChatDeleted: &chatv1.ChatDeleted{Chat: chat, UpToMs: upToMs},
	}})
	b.putID(op, &chatv1.IdRow{SavedAtMs: b.At.UnixMilli(), Seq: seq})
	if l := s.groups.lines[chat.GetId()]; l != nil && chat.Kind == commonv1.ChatKind_CHAT_KIND_GROUP && upToMs > l.saved[groupCleared] {
		b.groupNumber(groupKey(groupCleared, chat.Id), upToMs) // what still waits comes after this entry
	}
}
