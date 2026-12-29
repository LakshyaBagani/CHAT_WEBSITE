package simulation

import (
	"context"
	"encoding/binary"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ticktest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// device is an app with its database. It does what apps/core/src/client.ts does:
// it skips entries whose id it knows, keeps the highest position of each tick,
// holds a message until the one before it is there, and confirms the highest seq.
type device struct {
	user, id string
	kind     commonv1.DeviceKind
	ackIn    func() time.Duration

	// guarded by world.mu
	conn    string // empty: offline
	saved   int64
	seqs    map[int64]string // entry id by seq
	known   map[string]bool  // entry ids
	shown   []string         // message ids
	has     map[string]bool
	came    map[string]int // in which order messages came
	held    map[string]*chatv1.Message
	ticks   map[tick]ticktest.Shown
	acking  bool
	repeats int               // entries that it had
	last    map[string]string // the last message that it sent, by chat
	since   int64             // unix ms; it gets everything that is saved after this
	removed bool
}

type tick struct {
	chat, from string
	kind       chatv1.ReceiptKind
}

// message is what the test knows about a message that was sent.
type message struct {
	id, sender, chat string
	at               *commonv1.Position // nil: not saved yet
	prev             string             // the one before it of the same phone in this chat
	from             string             // device
}

func (w *world) newID() string {
	w.idsMu.Lock()
	defer w.idsMu.Unlock()
	var id uuid.UUID
	binary.BigEndian.PutUint64(id[:], w.ids.Uint64())
	binary.BigEndian.PutUint64(id[8:], w.ids.Uint64())
	id[6], id[8] = id[6]&0x0f|0x70, id[8]&0x3f|0x80
	return id.String()
}

func (w *world) addDevice(user string, web bool, ackIn func() time.Duration) *device {
	d := &device{user: user, id: w.newID(), kind: kindOf(web), ackIn: ackIn, seqs: map[int64]string{}, known: map[string]bool{},
		has: map[string]bool{}, came: map[string]int{}, held: map[string]*chatv1.Message{}, ticks: map[tick]ticktest.Shown{}, last: map[string]string{}}
	w.mu.Lock()
	w.devices[d.id] = d
	w.mu.Unlock()
	w.until(func(ctx context.Context) error {
		_, err := w.api.RegisterDevice(ctx, &chatv1.RegisterDeviceRequest{UserId: d.user, DeviceId: d.id, Kind: d.kind})
		return err
	})
	w.mu.Lock()
	d.since = time.Now().UnixMilli()
	w.mu.Unlock()
	return d
}

// until repeats a call until it succeeds.
func (w *world) until(call func(context.Context) error) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := call(ctx)
		cancel()
		switch status.Code(err) {
		case codes.OK:
			return
		case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted,
			codes.NotFound: // an old master does not know a new device; Connection tries again
			w.sleep(100*time.Millisecond, time.Second)
		default:
			w.t.Errorf("a call was refused: %v", err)
			return
		}
	}
}

func (w *world) connect(d *device) {
	w.mu.Lock()
	w.cut(d)
	conn := w.connID()
	d.conn, w.conns[conn] = conn, d
	w.mu.Unlock()
	w.calls.Go(func() { w.attach(d, conn) })
}

// attach tells Chat where a device is, as long as it is there.
func (w *world) attach(d *device, conn string) {
	w.until(func(ctx context.Context) error {
		w.mu.Lock()
		now, saved := d.conn, d.saved
		w.mu.Unlock()
		if now != conn {
			return nil
		}
		_, err := w.api.Attach(ctx, &chatv1.AttachRequest{UserId: d.user, DeviceId: d.id, SavedSeq: saved, Route: &chatv1.Route{Server: "c", ConnId: conn}})
		return err
	})
}

func (w *world) connID() string {
	var id uuid.UUID
	binary.BigEndian.PutUint64(id[:], w.rnd.Uint64())
	return id.String()
}

// cut ends the connection of a device. w.mu is held.
func (w *world) cut(d *device) {
	conn := d.conn
	if conn == "" {
		return
	}
	delete(w.conns, conn)
	d.conn = ""
	if w.faults != nil && !w.faults.healed && w.rnd.IntN(3) == 0 {
		return // nobody is told
	}
	w.calls.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = w.api.Detach(ctx, &chatv1.DetachRequest{UserId: d.user, DeviceId: d.id, ConnId: conn}) // tried once
	})
}

func (w *world) disconnect(d *device) { w.mu.Lock(); w.cut(d); w.mu.Unlock() }

// Push implements actor.Deliverer.
func (m *master) Push(_ context.Context, to actor.Route, _ userlog.DeviceID, entries []*chatv1.LogEntry) (actor.PushOutcome, error) {
	outcome := actor.PushFailed
	err := outsideErr(m, func() (err error) {
		time.Sleep(time.Millisecond)
		outcome, err = m.w.deliver(to.Conn, entries)
		return err
	})
	if err != nil {
		return actor.PushFailed, err
	}
	return outcome, nil
}

// Close implements actor.Deliverer.
func (m *master) Close(context.Context, actor.Route, userlog.DeviceID, bool) error { return m.step() }

func (w *world) deliver(conn string, entries []*chatv1.LogEntry) (actor.PushOutcome, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	d := w.conns[conn]
	if d == nil {
		return actor.PushNoRoute, nil
	}
	w.n["push"]++
	if n := w.tearOff; n > 0 {
		w.tearOff = 0
		w.receive(d, entries[:min(n-1, len(entries))])
		w.cut(d)
		return actor.PushFailed, errDead
	}
	if w.faults != nil && !w.faults.healed {
		switch w.rnd.IntN(w.faults.rare) {
		case 0: // the connection breaks while they are on their way
			entries = entries[:w.rnd.IntN(len(entries)+1)]
			defer w.cut(d)
		case 1:
			return actor.PushFailed, errDead
		case 2:
			w.receive(d, entries)
			return actor.PushFailed, errDead
		}
	}
	w.receive(d, entries)
	return actor.PushQueued, nil
}

// receive saves entries as the app does. w.mu is held.
func (w *world) receive(d *device, entries []*chatv1.LogEntry) {
	for _, e := range entries {
		if known, ok := d.seqs[e.Seq]; ok && known != e.EntryId {
			w.t.Errorf("seq %d of %s means two entries", e.Seq, d.user)
		}
		d.seqs[e.Seq] = e.EntryId
		d.saved = max(d.saved, e.Seq)
		if d.known[e.EntryId] && !e.Own {
			d.repeats++
			continue
		}
		d.known[e.EntryId] = true
		if m := e.GetMessage(); m != nil {
			// The app saves it even if it cannot show it yet.
			if at := (got{m.MessageId, d.user}); w.savedBy[at].IsZero() {
				w.savedBy[at] = time.Now()
			}
			if d.came[m.MessageId] == 0 {
				d.came[m.MessageId] = len(d.came) + 1
			}
			w.show(d, m)
			if w.reads > 0 && m.SenderId != d.user && w.rnd.Float64() < w.reads {
				wait := time.Duration(w.rnd.Int64N(int64(3 * time.Second)))
				w.calls.Go(func() {
					time.Sleep(wait)
					w.readUpTo(d, m.Chat, m.SenderId, &commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId})
				})
			}
		}
		for _, r := range e.GetReceipts().GetReceipts() {
			w.raise(d, r)
		}
	}
	if d.acking || len(entries) == 0 {
		return
	}
	d.acking = true
	w.calls.Go(func() {
		time.Sleep(d.ackIn())
		w.mu.Lock()
		d.acking = false
		seq, online := d.saved, d.conn != ""
		w.n["ack"]++
		w.mu.Unlock()
		if !online {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = w.api.AckLog(ctx, &chatv1.AckLogRequest{UserId: d.user, DeviceId: d.id, Seq: seq}) // tried once
	})
}

// show shows a message when the one before it is there, or after 10 seconds.
// w.mu is held.
func (w *world) show(d *device, m *chatv1.Message) {
	if d.has[m.MessageId] {
		return
	}
	if m.PrevId != "" && !d.has[m.PrevId] {
		d.held[m.MessageId] = m
		time.AfterFunc(10*time.Second, func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			if d.held[m.MessageId] != nil {
				if before := w.sent[m.PrevId]; before != nil && before.at.SavedAtMs > d.since && d.came[m.PrevId] == 0 {
					w.n["waited 10 seconds"]++
				}
				delete(d.held, m.MessageId)
				w.showNow(d, m)
			}
		})
		return
	}
	w.showNow(d, m)
}

func (w *world) showNow(d *device, m *chatv1.Message) {
	d.has[m.MessageId] = true
	d.shown = append(d.shown, m.MessageId)
	for _, next := range d.held {
		if next.PrevId == m.MessageId {
			delete(d.held, next.MessageId)
			w.show(d, next)
			return
		}
	}
}

// raise keeps a tick, and checks that it is true. The app counts it for every
// message up to its position, but the exceptions. w.mu is held.
func (w *world) raise(d *device, r *chatv1.Receipt) {
	at := got{r.UpTo.MessageId, r.FromUserId}
	if w.savedBy[at].IsZero() || r.Kind == chatv1.ReceiptKind_RECEIPT_KIND_READ && !w.readBy[at] {
		w.t.Errorf("a false tick: %v for %s of %s", r.Kind, r.UpTo.MessageId, r.FromUserId)
	}
	for _, m := range w.order[tick{chat: r.Chat.Id, from: d.user}] {
		if (ticktest.Shown{}).Take(r).Has(m.at) && w.savedBy[got{m.id, r.FromUserId}].IsZero() {
			w.n["tick for a message that is not there"]++
		}
	}
	key := tick{r.Chat.Id, r.FromUserId, r.Kind}
	d.ticks[key] = d.ticks[key].Take(r)
}

// send gives a message to Chat until it answers. If Chat misses the one before
// it, it names the last one that it has.
func (w *world) send(d *device, chat *commonv1.ChatRef, id, prev string) (last string, saved bool) {
	var resp *chatv1.SendResponse
	w.until(func(ctx context.Context) (err error) {
		resp, err = w.api.Send(ctx, &chatv1.SendRequest{
			Sender: &chatv1.Sender{UserId: d.user, DeviceId: d.id}, MessageId: id, PrevId: prev, Chat: chat,
			Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "x"}}},
		})
		if status.Code(err) == codes.ResourceExhausted {
			w.add("refused", 1)
		}
		return err
	})
	switch resp.GetResult() {
	case chatv1.SendResult_SEND_RESULT_SAVED, chatv1.SendResult_SEND_RESULT_DUPLICATE:
	case chatv1.SendResult_SEND_RESULT_PREV_MISSING:
		return resp.LastId, false
	default:
		w.t.Errorf("result %v", resp.GetResult())
		return "", true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	at := &commonv1.Position{SavedAtMs: resp.SavedAtMs, MessageId: id}
	m := w.sent[id]
	if m == nil {
		m = &message{id: id, sender: d.user, chat: chat.Id, from: d.id, prev: prev, at: at}
		w.sent[id] = m
		w.order[tick{chat: chat.Id, from: d.user}] = append(w.order[tick{chat: chat.Id, from: d.user}], m)
	}
	if m.at.SavedAtMs != at.SavedAtMs {
		w.t.Errorf("message %s has two times", id)
	}
	return "", true
}

// outbox sends messages of one phone in one chat in order, while it is online.
// As in the app, everything after the last one that Chat has is sent again.
func (w *world) outbox(d *device, chat *commonv1.ChatRef, ids []string, pause func() time.Duration) {
	for i := 0; i < len(ids); {
		for w.offline(d) {
			time.Sleep(200 * time.Millisecond)
		}
		prev := ""
		if i > 0 {
			prev = ids[i-1]
		}
		if last, saved := w.send(d, chat, ids[i], prev); !saved {
			i = slices.Index(ids, last) + 1
			continue
		}
		i++
		time.Sleep(pause())
	}
}

func (w *world) offline(d *device) bool { w.mu.Lock(); defer w.mu.Unlock(); return d.conn == "" }

// read marks a message as read.
func (w *world) read(d *device, m *message) {
	chat := userlog.Direct(m.sender)
	w.mu.Lock()
	if w.groups[m.chat] != nil {
		chat = userlog.Group(m.chat)
	}
	w.mu.Unlock()
	w.readUpTo(d, chat, m.sender, m.at)
}

func (w *world) readUpTo(d *device, chat *commonv1.ChatRef, sender string, at *commonv1.Position) {
	w.mu.Lock()
	w.readBy[got{at.MessageId, d.user}] = true
	w.n["read calls"]++
	w.mu.Unlock()
	w.until(func(ctx context.Context) error {
		_, err := w.api.MarkRead(ctx, &chatv1.MarkReadRequest{UserId: d.user, DeviceId: d.id, Chat: chat,
			Read: []*chatv1.ReadUpTo{{SenderId: sender, UpTo: at}}})
		return err
	})
}

func (w *world) group(users ...string) string {
	id := w.newID()
	w.mu.Lock()
	w.groups[id] = slices.Clone(users)
	w.mu.Unlock()
	return id
}

// check compares what the devices that are online have with what was sent: every
// message that Chat said it saved, once and in the order of its sender, and at the
// sender a tick for everybody who has it.
func (w *world) check() {
	w.mu.Lock()
	defer w.mu.Unlock()
	online := map[string][]*device{}
	linked := map[string]int64{} // when each user got its newest device
	for _, d := range w.devices {
		linked[d.user] = max(linked[d.user], d.since)
		if d.conn != "" && !d.removed {
			online[d.user] = append(online[d.user], d)
		}
	}
	for id, d := range w.devices {
		if len(d.shown) != len(d.has) {
			w.t.Errorf("%s shows a message twice", id)
		}
		if len(d.held) > 0 && d.conn != "" {
			w.t.Errorf("%s still waits for what comes before %d messages", id, len(d.held))
		}
	}
	missing, noTick := 0, 0
	for _, m := range w.sent {
		if m.at == nil {
			continue
		}
		others := []string{m.chat}
		if members := w.groups[m.chat]; members != nil {
			others = slices.DeleteFunc(slices.Clone(members), func(u string) bool { return u == m.sender })
		}
		for _, u := range append([]string{m.sender}, others...) {
			// While a user has one device, it gets no copies of its own messages.
			// If Kafka repeats one after a second device was linked, it comes late.
			lateIsFine := u == m.sender && w.sent[m.prev] != nil && linked[u] > w.sent[m.prev].at.SavedAtMs
			for _, d := range online[u] {
				at := d.came[m.id]
				switch {
				case at > 0 || d.since >= m.at.SavedAtMs || d.id == m.from: // the phone that sent it has it anyway
				case !w.config.Limits.Fixes.ConfirmSkips && u == m.sender && m.at.SavedAtMs-d.since < 15_000 && w.n["master "+string(cutOff)]+w.n["master "+string(pausedLong)] > 0:
					// See TestOldMasterPassesOverAnOwnMessage.
					w.n["known fault: an old master passed over an own message"]++
				default:
					missing++
				}
				if before := d.came[m.prev]; at > 0 && before > at && !lateIsFine {
					w.t.Errorf("%s got %s before %s", d.id, m.id, m.prev)
				}
			}
		}
		for _, u := range others {
			for kind, yes := range map[chatv1.ReceiptKind]bool{
				chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED: !w.savedBy[got{m.id, u}].IsZero(),
				chatv1.ReceiptKind_RECEIPT_KIND_READ:      w.readBy[got{m.id, u}],
			} {
				for _, d := range online[m.sender] {
					if yes && len(online[u]) > 0 && d.since < m.at.SavedAtMs && !d.ticks[tick{m.chat, u, kind}].Has(m.at) {
						noTick++
					}
				}
			}
		}
	}
	if missing > 0 || noTick > 0 {
		w.t.Errorf("%d messages and %d ticks are missing", missing, noTick)
	}
	// Without the fix, copies that were moved to the retry topic are passed by later ones.
	if n := w.n["tick for a message that is not there"] + w.n["waited 10 seconds"]; n > 0 &&
		(w.config.Limits.Fixes.CopyOrder || w.n["kafka chat.copies.retry"] == 0) {
		w.t.Errorf("%d times a message came after a later one of its sender", n)
	}
}
