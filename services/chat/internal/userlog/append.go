package userlog

import (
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
	if known, _ := b.id(entry.EntryId); known != nil {
		return nil
	} // an id that is not in memory is refused by the database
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

// CheckOrder says whether a group message may be added now: the log must have the
// message that its sender had sent before. A tick counts for everything up to a
// message, so a later one must never come first. Its errors are ErrOutOfOrder
// and NeedError.
func (s *State) CheckOrder(b *Batch, id, after string) error {
	if after == "" || b.gone() {
		return nil
	}
	if known, _ := b.id(id); known != nil {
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

func (s *State) planCopy(b *Batch, entry *chatv1.LogEntry, trace map[string]string) error {
	m := entry.GetMessage()
	own := m.SenderId == s.owner.String()
	if own && !b.otherDevice(m.SenderDeviceId, false) {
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
	seq := b.putEntry(&chatv1.LogEntry{EntryId: entry.EntryId, Body: &chatv1.LogEntry_Message{Message: m}})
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

// PlanRead tells the user's other devices, and the senders. Its only error is
// ErrBusy.
func (s *State) PlanRead(b *Batch, r Read) error {
	if b.gone() || len(r.UpTo) == 0 {
		return nil
	}
	if b.busy() {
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
		for _, u := range r.UpTo {
			at := &commonv1.Position{SavedAtMs: row.GetSavedAtMs(), MessageId: push.MessageId}
			if row != nil && u.SenderId == push.SenderId && !Later(at, u.UpTo) {
				b.dropTask(key)
				return
			}
		}
	})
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
}
