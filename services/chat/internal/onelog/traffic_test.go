package onelog

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// route picks the server that a caller believes to be the master. w.mu is held.
func (w *world) route(r *rand.Rand) *server {
	if len(w.servers) > 1 && w.rare > 0 && r.IntN(6) == 0 {
		return w.servers[len(w.servers)-2]
	}
	return w.newest
}

// do gives an operation to a server, once. newest: it is still the master, and it
// was the whole time.
func (w *world) do(r *rand.Rand, op actor.Op) (answer any, newest bool, err error) {
	w.mu.Lock()
	s := w.route(r)
	w.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.gate(); err != nil {
		return nil, false, actor.ErrUnavailable
	}
	answer, err = s.actors.Do(ctx, w.owner, op)
	w.mu.Lock()
	defer w.mu.Unlock()
	if s.isDead() {
		return nil, false, actor.ErrUnavailable // nobody hears its answer
	}
	return answer, s == w.newest, err
}

// until repeats an operation until it succeeds. op makes a new one for each try,
// as if it came over the network. fine says whether an answer or error of the
// operation itself is the end; nil: only success is. It is false after the end of
// the world.
func (w *world) until(r *rand.Rand, op func() actor.Op, fine func(answer any, newest bool, err error) bool) bool {
	for {
		answer, newest, err := w.do(r, op())
		again := errors.Is(err, actor.ErrUnavailable) || errors.Is(err, actor.ErrBusy) || errors.Is(err, context.DeadlineExceeded)
		switch {
		case again:
		case fine != nil && fine(answer, newest, err), fine == nil && err == nil:
			return true
		case fine == nil && newest:
			w.mu.Lock()
			w.wrong("%T was refused: %v", op(), err)
			w.mu.Unlock()
			return true
		}
		if !w.sleep(time.Duration(50+r.IntN(900)) * time.Millisecond) {
			return false
		}
	}
}

// text is a content that causes ticks.
func text() *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "x"}}}
}

// person is a phone of somebody that sends messages to one chat.
type person struct {
	user, device string
	chat         *commonv1.ChatRef // as the owner of the log sees it
	last         string
	savedAt      int64 // of the last copy
}

// send gives a message to the log that accepts it, until it answers.
func (w *world) send(r *rand.Rand, p *person) *item {
	id := w.uuid().String()
	w.mu.Lock()
	it := &item{id: id, line: line{p.user, groupOf(p.chat)}}
	if it.line.group != "" {
		it.toGroup, it.device = true, p.device
	} else {
		it.ticked, it.direct = true, true
	}
	w.add(it)
	w.mu.Unlock()
	prev := p.last
	if w.sendAs(r, p, it, prev) {
		p.last = id
	}
	return it
}

func (w *world) sendAs(r *rand.Rand, p *person, it *item, prev string) bool {
	return w.until(r, func() actor.Op {
		return actor.Send{Send: userlog.Send{Chat: proto.CloneOf(p.chat), SendRequest: &chatv1.SendRequest{
			Sender: &chatv1.Sender{UserId: p.user, DeviceId: p.device}, MessageId: it.id, PrevId: prev, Content: text(),
		}}}
	}, func(answer any, newest bool, err error) bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		if err != nil {
			w.wrong("a message was refused: %v", err)
			return true
		}
		resp := answer.(*chatv1.SendResponse)
		switch resp.Result {
		case chatv1.SendResult_SEND_RESULT_SAVED, chatv1.SendResult_SEND_RESULT_DUPLICATE:
			w.accepted(it, resp.SavedAtMs)
			return true
		case chatv1.SendResult_SEND_RESULT_PREV_MISSING:
			if newest { // an old master does not know what the new one has saved
				w.wrong("the log does not have %s, which was confirmed; it has %s", short(prev), short(resp.LastId))
			}
			return newest
		}
		w.wrong("the answer to a message is %v", resp.Result)
		return true
	})
}

// newCopy makes a message that another log has accepted, for this log.
func (w *world) newCopy(p *person) (*item, func(after string) actor.Op) {
	id := w.uuid().String()
	w.mu.Lock()
	defer w.mu.Unlock()
	p.savedAt = max(time.Now().UnixMilli(), p.savedAt+1) // it always grows in one log
	at := p.savedAt
	it := &item{id: id, line: line{p.user, groupOf(p.chat)}, at: &commonv1.Position{SavedAtMs: at, MessageId: id}}
	it.ownCopy, it.device = p.user == w.owner.String(), p.device
	it.ticked = !it.ownCopy
	w.add(it)
	m := &chatv1.Message{MessageId: id, Chat: p.chat, SenderId: p.user, SenderDeviceId: p.device, PrevId: p.last, SavedAtMs: at, Content: text()}
	p.last = id
	return it, func(after string) actor.Op {
		return actor.Append{After: after, Entry: &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: proto.CloneOf(m)}}}
	}
}

// bring gives a copy to the log until it has it. before is the copy before it if
// nobody knows yet whether the log has that one.
func (w *world) bring(r *rand.Rand, it *item, op func(after string) actor.Op, before *item) {
	w.until(r, func() actor.Op {
		w.mu.Lock()
		defer w.mu.Unlock()
		if before != nil && (!before.done || !it.ownCopy && r.IntN(2) == 0) {
			return op(before.id)
		}
		return op("")
	}, func(_ any, newest bool, err error) bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		if errors.Is(err, userlog.ErrOutOfOrder) {
			return false
		}
		if err != nil {
			w.wrong("a copy was refused: %v", err)
			return true
		}
		w.accepted(it, 0)
		return true
	})
}

// append gives another entry to the log until it has it.
func (w *world) append(r *rand.Rand, it *item, e *chatv1.LogEntry) {
	w.mu.Lock()
	w.add(it)
	w.mu.Unlock()
	w.until(r, func() actor.Op { return actor.Append{Entry: proto.CloneOf(e)} }, nil)
	w.mu.Lock()
	w.accepted(it, 0)
	w.mu.Unlock()
}

// tick gives the owner the double tick for a message of his.
func (w *world) tick(r *rand.Rand, from string) {
	id := w.uuid().String()
	w.append(r, &item{id: id}, &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{Receipts: []*chatv1.Receipt{{
		Chat: userlog.Direct(from), FromUserId: from, Kind: chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED,
		UpTo: &commonv1.Position{SavedAtMs: time.Now().UnixMilli(), MessageId: id},
	}}}}})
}

func (w *world) groupEvent(r *rand.Rand, group string) {
	id := w.uuid().String()
	w.append(r, &item{id: id}, &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_GroupEvent{GroupEvent: &groupv1.GroupEvent{GroupId: group}}})
}

func (w *world) missedCall(r *rand.Rand, from string) {
	id := w.uuid().String()
	w.append(r, &item{id: id}, &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_MissedCall{MissedCall: &chatv1.MissedCall{
		CallId: id, Chat: userlog.Direct(from), CallerId: from}}})
}

// userEvent tells the log that a device was removed.
func (w *world) userEvent(r *rand.Rand, d *device) {
	id := w.uuid().String()
	w.mu.Lock()
	it := w.add(&item{id: id})
	w.mu.Unlock()
	w.until(r, func() actor.Op {
		return actor.UserEvent{Event: &userv1.UserEvent{Meta: &commonv1.EventMeta{EventId: id}, UserId: w.owner.String(),
			Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: d.id.String()}}}}
	}, nil)
	w.mu.Lock()
	w.accepted(it, 0)
	w.mu.Unlock()
}

// markRead reads what a device has of one sender.
func (w *world) markRead(r *rand.Rand, d *device) {
	w.mu.Lock()
	var unread []*chatv1.Message
	seen := map[line]bool{}
	for i := len(d.entries) - 1; i >= 0; i-- {
		m := d.entries[i].GetMessage()
		if m == nil || m.SenderId == w.owner.String() {
			continue
		}
		l := line{m.SenderId, groupOf(m.Chat)}
		if at := (&commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId}); !seen[l] && !covers(w.asked[l], at) {
			unread = append(unread, m)
		}
		seen[l] = true
	}
	if len(unread) == 0 || d.removed {
		w.mu.Unlock()
		return
	}
	m := unread[r.IntN(len(unread))]
	mark := &readMark{device: d, line: line{m.SenderId, groupOf(m.Chat)}, began: time.Now(),
		upTo: &commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId}}
	raise(w.asked, mark.line, mark.upTo)
	w.note("device %s reads %s", short(d.id.String()), short(m.MessageId))
	w.mu.Unlock()
	if !w.until(r, func() actor.Op {
		return actor.MarkRead{Read: userlog.Read{Device: d.id.String(), Chat: proto.CloneOf(m.Chat),
			UpTo: []*chatv1.ReadUpTo{{SenderId: m.SenderId, UpTo: proto.CloneOf(mark.upTo)}}}}
	}, nil) {
		return
	}
	w.mu.Lock()
	w.read = append(w.read, mark)
	w.note("the read of %s is confirmed", short(m.MessageId))
	w.mu.Unlock()
}
