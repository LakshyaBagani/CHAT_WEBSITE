package userlog

import (
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	notificationv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/notification/v1"
)

const (
	editWithin   = 15 * time.Minute
	deleteWithin = 3 * time.Hour
	previewRunes = 200
)

// Send is a message, edit, delete or reaction that was not saved before. It is
// planned in the log where it is saved first: the receiver's for a direct chat,
// the sender's for a group.
type Send struct {
	*chatv1.SendRequest
	// Chat is the chat from the view of the log's owner.
	Chat *commonv1.ChatRef
	// Refusal is the result of the membership and block checks, or unspecified.
	// A message that was already saved is confirmed all the same.
	Refusal chatv1.SendResult
	// Hidden: the receiver blocked the sender.
	Hidden bool
	// Admin and AdminsOnly are about a group.
	Admin, AdminsOnly bool
	GroupVersion      int64 // the member list that allowed a group message
	Trace             map[string]string
}

func (r Send) group() bool { return r.Chat.GetKind() == commonv1.ChatKind_CHAT_KIND_GROUP }

func refuse(result chatv1.SendResult) *chatv1.SendResponse {
	return &chatv1.SendResponse{Result: result}
}

// PlanSend saves a message. Its errors are NeedError, NeedGroupError and ErrBusy.
func (s *State) PlanSend(b *Batch, r Send) (*chatv1.SendResponse, error) {
	sender, device := r.Sender.GetUserId(), r.Sender.GetDeviceId()
	chainKey := lastKey(r.Chat, device)
	last, err := b.last(chainKey)
	if err != nil {
		return nil, err
	}
	known, err := b.id(r.MessageId)
	inOrder := last.GetMessageId() == r.PrevId
	if err != nil && (!inOrder || r.Refusal != 0 || b.gone()) {
		return nil, err
	} // otherwise the database itself refuses an id that exists
	if known != nil {
		if known.SenderId == sender && known.SenderDeviceId == device {
			return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_DUPLICATE, SavedAtMs: known.SavedAtMs}, nil
		}
		return refuse(chatv1.SendResult_SEND_RESULT_ID_CONFLICT), nil
	}
	switch {
	case b.gone():
		return refuse(chatv1.SendResult_SEND_RESULT_UNKNOWN_CHAT), nil
	case r.Refusal != 0:
		return refuse(r.Refusal), nil
	case !inOrder:
		return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_PREV_MISSING, LastId: last.GetMessageId()}, nil
	}

	content, hidden, refusal, err := s.checkTarget(b, r)
	if err != nil {
		return nil, err
	}
	if refusal != 0 {
		return refuse(refusal), nil
	}
	if b.busyForOthers() {
		return nil, ErrBusy
	}
	after := ""
	if s.limits.Fixes.CopyOrder && r.group() && !s.journaled() { // there it is found when the task is sent
		if after, err = s.lastInGroup(b, r.Chat, last); err != nil {
			return nil, err
		}
	}

	// Nothing can fail from here on.
	savedAt := b.nextSave()
	m := &chatv1.Message{
		MessageId: r.MessageId, Chat: r.Chat, SenderId: sender, SenderDeviceId: device,
		PrevId: r.PrevId, SavedAtMs: savedAt, Content: content,
	}
	copied := proto.CloneOf(m)
	copied.Chat = nil // each copy gets its own
	if last.GetHidden() {
		m.PrevId = "" // the receiver never got that one
	}
	var seq int64
	if hidden {
		seq = b.nextSeq()
	} else {
		seq = b.putEntry(&chatv1.LogEntry{EntryId: r.MessageId, Body: &chatv1.LogEntry_Message{Message: m}})
	}
	b.putID(r.MessageId, &chatv1.IdRow{
		SenderId: sender, SenderDeviceId: device, Chat: r.Chat, SavedAtMs: savedAt, Seq: seq, Hidden: hidden,
	})
	b.add(Row{RowKey: RowKey{KindLast, chainKey}, Body: &chatv1.LastRow{MessageId: r.MessageId, SavedAtMs: savedAt, Hidden: hidden}})
	if !r.group() && ticked(content) {
		b.noteHidden(sender, savedAt, hidden)
	}

	b.addTask(r.Trace, func(meta *commonv1.EventMeta) *chatv1.TaskRow {
		task := &chatv1.CopyTask{Meta: meta, SourceUserId: s.owner.String(), SourceSeq: seq, Message: copied}
		if r.group() {
			task.Target = &chatv1.CopyTask_Group{Group: &chatv1.GroupCopy{GroupId: r.Chat.Id}}
			task.AfterMessageId = after
			if s.journaled() {
				task.GetGroup().Version = r.GroupVersion
			}
		} else {
			task.Target = &chatv1.CopyTask_Direct{Direct: &chatv1.DirectCopy{ReceiverId: s.owner.String()}}
			if s.limits.Fixes.CopyOrder {
				task.AfterMessageId = r.PrevId // for the sender's other devices
			}
		}
		return &chatv1.TaskRow{Work: &chatv1.TaskRow_Copy{Copy: task}}
	})
	if !hidden {
		s.addMediaLink(b, m, r.Trace)
		if !r.group() {
			s.addPush(b, m, seq, r.Trace)
		}
	}
	return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_SAVED, SavedAtMs: savedAt}, nil
}

// lastInGroup returns the id of the last message that the owner of the log sent
// to a group, from any device. last is that of the device that sends now. Its
// error is NeedError.
func (s *State) lastInGroup(b *Batch, chat *commonv1.ChatRef, last *chatv1.LastRow) (string, error) {
	for _, device := range sortedKeys(b.devices()) {
		row, err := b.last(lastKey(chat, device))
		if err != nil {
			return "", err
		}
		if row.GetSavedAtMs() > last.GetSavedAtMs() {
			last = row
		}
	}
	return last.GetMessageId(), nil
}

// checkTarget applies the rules about the message that an edit, delete or
// reaction belongs to. It returns the content as it is saved.
func (s *State) checkTarget(b *Batch, r Send) (_ *chatv1.Content, hidden bool, refusal chatv1.SendResult, err error) {
	var targetID string
	var limit time.Duration
	switch kind := r.Content.GetKind().(type) {
	case *chatv1.Content_Edit:
		targetID, limit = kind.Edit.TargetId, editWithin
	case *chatv1.Content_Delete:
		targetID, limit = kind.Delete.TargetId, deleteWithin
	case *chatv1.Content_Reaction:
		targetID = kind.Reaction.TargetId
	default:
		if r.AdminsOnly && !r.Admin {
			return nil, false, chatv1.SendResult_SEND_RESULT_ADMINS_ONLY, nil
		}
		return r.Content, r.Hidden, 0, nil
	}
	isDelete := r.Content.GetDelete() != nil
	if r.AdminsOnly && !r.Admin && r.Content.GetEdit() != nil {
		return nil, false, chatv1.SendResult_SEND_RESULT_ADMINS_ONLY, nil
	}

	target, err := b.id(targetID)
	if err != nil {
		return nil, false, 0, err
	}
	if target == nil && limit > 0 { // his own ones are in his log, but he can name one of another member
		if target, err = b.needGroup(r.Chat, targetID, limit); err != nil {
			return nil, false, 0, err
		}
	}
	hidden = r.Hidden || target.GetHidden()
	if limit == 0 {
		return r.Content, hidden, 0, nil // the target of a reaction can be older than the records
	}
	own := target.GetSenderId() == r.Sender.GetUserId()
	switch {
	case target == nil:
		return nil, false, chatv1.SendResult_SEND_RESULT_TARGET_NOT_FOUND, nil
	case !sameChat(target.Chat, r.Chat), target.SenderId == "", !own && !(isDelete && r.group() && r.Admin):
		return nil, false, chatv1.SendResult_SEND_RESULT_NOT_ALLOWED, nil
	case b.At.UnixMilli()-target.SavedAtMs > limit.Milliseconds():
		return nil, false, chatv1.SendResult_SEND_RESULT_TOO_LATE, nil
	}
	if !isDelete {
		return r.Content, hidden, 0, nil
	}
	return &chatv1.Content{Kind: &chatv1.Content_Delete{Delete: &chatv1.Delete{
		TargetId: targetID, TargetSenderId: target.SenderId, TargetSavedAtMs: target.SavedAtMs, ByAdmin: !own,
	}}}, hidden, 0, nil
}

func (s *State) addMediaLink(b *Batch, m *chatv1.Message, trace map[string]string) {
	link := &chatv1.MediaLinkChanged{AtMs: m.SavedAtMs}
	switch kind := m.Content.GetKind().(type) {
	case *chatv1.Content_Media:
		link.Op, link.MessageId, link.FileId = chatv1.MediaLinkOp_MEDIA_LINK_OP_ADD, m.MessageId, kind.Media.FileId
	case *chatv1.Content_Delete:
		link.Op, link.MessageId = chatv1.MediaLinkOp_MEDIA_LINK_OP_REMOVE, kind.Delete.TargetId
	default:
		return
	}
	b.addTask(trace, func(meta *commonv1.EventMeta) *chatv1.TaskRow {
		link.Meta = meta
		return &chatv1.TaskRow{Work: &chatv1.TaskRow_MediaLink{MediaLink: link}}
	})
}

// addPush adds the notification for the owner's phone, if this kind of message
// has one.
func (s *State) addPush(b *Batch, m *chatv1.Message, seq int64, trace map[string]string) {
	if s.limits.Group {
		return
	}
	if target := m.Content.GetDelete().GetTargetId(); target != "" {
		b.tasks(func(key string, t *chatv1.TaskRow) {
			if t.GetPush().GetCommand().GetMessage().GetMessageId() == target {
				b.dropTask(key)
			}
		})
	}
	if command := s.pushFor(m); command != nil {
		b.addPushTask(seq, trace, command)
	}
}

// pushFor makes the notification for a message, or nil if its kind has none.
func (s *State) pushFor(m *chatv1.Message) *notificationv1.PushCommand {
	preview := ""
	switch kind := m.Content.GetKind().(type) {
	case *chatv1.Content_Text:
		preview = firstRunes(kind.Text.Text, previewRunes)
	case *chatv1.Content_Gif:
		preview = "gif"
	case *chatv1.Content_Media:
		preview = mediaWord(kind.Media.Kind)
	case *chatv1.Content_Delete:
		return &notificationv1.PushCommand{Command: &notificationv1.PushCommand_Retract{
			Retract: &notificationv1.RetractPush{Chat: m.Chat, MessageId: kind.Delete.TargetId},
		}}
	default:
		return nil
	}
	return &notificationv1.PushCommand{Command: &notificationv1.PushCommand_Message{
		Message: &notificationv1.MessagePush{Chat: m.Chat, MessageId: m.MessageId, SenderId: m.SenderId, Preview: preview},
	}}
}

// addPushTask adds a push that is not needed once the phone has confirmed seq.
// With seq 0 it is always sent, and at once.
func (b *Batch) addPushTask(seq int64, trace map[string]string, command *notificationv1.PushCommand) {
	push := &chatv1.PushTask{Seq: seq, Command: command}
	if seq > 0 {
		push.NotBeforeMs = b.At.Add(b.s.limits.PushWait).UnixMilli()
	}
	b.addTask(trace, func(meta *commonv1.EventMeta) *chatv1.TaskRow {
		command.Meta, command.UserId = meta, b.s.owner.String()
		return &chatv1.TaskRow{Work: &chatv1.TaskRow_Push{Push: push}}
	})
}

func firstRunes(s string, n int) string {
	for i := range s {
		if n == 0 {
			return s[:i]
		}
		n--
	}
	return s
}

func mediaWord(k chatv1.MediaKind) string {
	switch k {
	case chatv1.MediaKind_MEDIA_KIND_PHOTO:
		return "photo"
	case chatv1.MediaKind_MEDIA_KIND_VIDEO:
		return "video"
	case chatv1.MediaKind_MEDIA_KIND_VOICE:
		return "voice note"
	}
	return "document"
}
