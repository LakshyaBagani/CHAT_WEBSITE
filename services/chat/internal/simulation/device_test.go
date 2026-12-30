package simulation

import (
	"context"
	"encoding/binary"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ticktest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit/oracle"
)

// device is an app with its database. It does what apps/core/src/client.ts does:
// it skips entries whose id it knows, keeps the highest position of each tick,
// and holds a message until the one before it is there. How it confirms is in
// phone_test.go.
type device struct {
	user, id string
	kind     commonv1.DeviceKind
	ackIn    func() time.Duration

	// guarded by world.mu
	conn     string // empty: offline
	saved    int64
	seqs     map[int64]string // entry id by seq
	number   map[string]int64 // seq by entry id: an entry has one number for ever
	known    map[string]bool  // entry ids
	shown    []string         // message ids
	has      map[string]bool
	got      map[string]*chatv1.Message // every message that it has saved
	came     map[string]int             // in which order messages came
	held     map[string]*chatv1.Message
	ticks    map[tick]ticktest.Shown
	acking   bool
	answered int64                      // Chat has answered the confirmation of this number
	lost     map[int64]*chatv1.LogEntry // what was in frames that were lost, by number, until it comes
	deaf     string                     // the connection that carries nothing any more, without its end
	started  int                        // how often the app was started, less 1
	repeats  int                        // entries that it had
	last     map[string]string          // the last message that it sent, by chat
	since    int64                      // unix ms; it gets everything that is saved after this
	removed  bool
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
	d := &device{user: user, id: w.newID(), kind: kindOf(web), ackIn: ackIn, lost: map[int64]*chatv1.LogEntry{}, seqs: map[int64]string{}, number: map[string]int64{}, known: map[string]bool{},
		has: map[string]bool{}, got: map[string]*chatv1.Message{}, came: map[string]int{}, held: map[string]*chatv1.Message{}, ticks: map[tick]ticktest.Shown{}, last: map[string]string{}}
	w.mu.Lock()
	w.devices[d.id] = d
	w.mu.Unlock()
	linked := w.seen.Link(d.id, d.user)
	w.until(d, func(ctx context.Context) error {
		_, err := w.api.RegisterDevice(ctx, &chatv1.RegisterDeviceRequest{UserId: d.user, DeviceId: d.id, Kind: d.kind})
		return err
	})
	w.mu.Lock()
	d.since = time.Now().UnixMilli()
	w.mu.Unlock()
	linked()
	return d
}

// until repeats a call until it succeeds. Chat may refuse a device that was
// unlinked while the call was on its way.
func (w *world) until(d *device, call func(context.Context) error) {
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
		case codes.PermissionDenied:
			w.mu.Lock()
			unlinked := d.removed
			w.mu.Unlock()
			if unlinked {
				w.add("master refused an unlinked device", 1)
				return
			}
			fallthrough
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
	w.noted(event{what: "a device", fault: "connects", user: d.user})
	w.mu.Unlock()
	w.seen.Online(d.id, true)
	w.calls.Go(func() { w.attach(d, conn) })
}

// attach tells Chat where a device is, as long as it is there.
func (w *world) attach(d *device, conn string) {
	w.until(d, func(ctx context.Context) error {
		w.mu.Lock()
		now, saved := d.conn, d.saved
		if now == conn {
			w.says(d, saved)
		}
		w.mu.Unlock()
		if now != conn {
			return nil
		}
		_, err := w.api.Attach(ctx, &chatv1.AttachRequest{UserId: d.user, DeviceId: d.id, SavedSeq: saved, Route: &chatv1.Route{Server: "c", ConnId: conn}})
		return err
	})
	w.confirmAgain(d, conn)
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
	w.noted(event{what: "a device", fault: "loses its connection", user: d.user})
	w.seen.Online(d.id, false)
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
	err := throughErr(m, m.w.userAt(to.Conn), []string{pointPush}, func() (err error) {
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
	if w.loses(d, entries) {
		return actor.PushQueued, nil
	}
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
		case 3:
			w.goDeaf(d)
			w.loses(d, entries)
			return actor.PushQueued, nil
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
		delete(d.lost, e.Seq)
		number := e.Seq
		if first, again := d.number[e.EntryId]; again && w.renumbers(d, e) {
			number = first // the app knows it by its id
		}
		if first, again := d.number[e.EntryId]; again && first != number && e.GetReceipts() == nil {
			w.n["logical duplicate"]++
			w.t.Errorf("entry %s has the seqs %d and %d", e.EntryId, first, e.Seq)
		}
		d.number[e.EntryId] = number
		d.saved = max(d.saved, e.Seq)
		if m := e.GetMessage(); m != nil {
			d.got[m.MessageId] = m
			w.seen.Stored(d.id, m.MessageId, number, oracle.Position{AtMs: m.SavedAtMs, ID: m.MessageId})
		}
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
					for !w.hasShown(d, m.MessageId) { // at most 10 seconds: people read what they see
						time.Sleep(100 * time.Millisecond)
					}
					time.Sleep(wait)
					w.readUpTo(d, m.Chat, m.SenderId, &commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId})
				})
			}
		}
		for _, r := range e.GetReceipts().GetReceipts() {
			w.raise(d, r)
		}
	}
	if len(entries) > 0 {
		w.confirmSoon(d)
	}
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
				// Without an answer to its registration nobody knows yet what a new website has to get.
				if before := w.sent[m.PrevId]; before != nil && d.since > 0 && before.at.SavedAtMs > d.since && d.came[m.PrevId] == 0 {
					w.n["waited 10 seconds"]++
					w.t.Logf("waited 10 seconds: own %t, group %t, device linked %d ms before the message was saved, unlinked since then %t",
						before.sender == d.user, w.groups[before.chat] != nil, before.at.SavedAtMs-d.since, d.removed)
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
	w.seen.Shown(d.id, m.MessageId)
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
	seen := oracle.Tick{Device: d.id, From: r.FromUserId, Kind: oracle.Delivered, UpTo: oracle.Position{AtMs: r.UpTo.SavedAtMs, ID: r.UpTo.MessageId}}
	if r.Chat.Kind == commonv1.ChatKind_CHAT_KIND_GROUP {
		seen.Group = r.Chat.Id
	}
	if r.Kind == wasRead {
		seen.Kind = oracle.Read
	}
	for _, t := range r.Except {
		seen.Except = append(seen.Except, oracle.Span{FirstMs: t.FirstMs, LastMs: t.LastMs})
	}
	w.seen.Tick(seen)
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
	attempt := oracle.Message{ID: id, Sender: d.user, Device: d.id, To: chat.Id, Prev: prev}
	if chat.Kind == commonv1.ChatKind_CHAT_KIND_GROUP {
		attempt.To, attempt.Group = "", chat.Id
	}
	w.seen.Send(attempt)
	w.until(d, func(ctx context.Context) (err error) {
		resp, err = w.api.Send(ctx, &chatv1.SendRequest{
			Sender: &chatv1.Sender{UserId: d.user, DeviceId: d.id}, MessageId: id, PrevId: prev, Chat: chat,
			Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "x"}}},
		})
		if status.Code(err) == codes.ResourceExhausted {
			w.add("refused", 1)
		}
		if err != nil {
			w.seen.Answered(id, oracle.Unknown, oracle.Position{})
		}
		return err
	})
	switch resp.GetResult() {
	case chatv1.SendResult_SEND_RESULT_SAVED, chatv1.SendResult_SEND_RESULT_DUPLICATE:
		w.seen.Answered(id, oracle.Saved, oracle.Position{AtMs: resp.SavedAtMs, ID: id})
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
	w.sendFrom(d, chat, ids, 0, pause)
}

// sendFrom is outbox for the messages from ids[i] on.
func (w *world) sendFrom(d *device, chat *commonv1.ChatRef, ids []string, i int, pause func() time.Duration) {
	for i < len(ids) {
		for w.offline(d) {
			time.Sleep(200 * time.Millisecond)
		}
		prev := ""
		if i > 0 {
			prev = ids[i-1]
		}
		if last, saved := w.send(d, chat, ids[i], prev); !saved {
			i = slices.Index(ids, last) + 1
			time.Sleep(10 * time.Millisecond) // the way there and back
			continue
		}
		i++
		time.Sleep(pause())
	}
}

func (w *world) offline(d *device) bool { w.mu.Lock(); defer w.mu.Unlock(); return d.conn == "" }

func (w *world) hasShown(d *device, id string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return d.has[id]
}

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
	// "Read" is a position. It is true for what the person has, on any device: a
	// website that was linked later says it for older messages of the phone too.
	var ids []string
	for _, mine := range w.devices {
		if mine.user != d.user {
			continue
		}
		for id, m := range mine.got {
			if m.SenderId == sender && m.Chat.Id == chat.Id && !userlog.Later(&commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: id}, at) {
				ids = append(ids, id)
			}
		}
	}
	w.mu.Unlock()
	w.seen.Read(d.id, ids...)
	w.until(d, func(ctx context.Context) error {
		_, err := w.api.MarkRead(ctx, &chatv1.MarkReadRequest{UserId: d.user, DeviceId: d.id, Chat: chat,
			Read: []*chatv1.ReadUpTo{{SenderId: sender, UpTo: at}}})
		if status.Code(err) == codes.PermissionDenied && w.wasOutside(chat.Id, d.user) {
			w.add("a read after leaving the group", 1)
			return nil
		}
		return err
	})
}

func (w *world) group(users ...string) string {
	id := w.newID()
	w.mu.Lock()
	w.groups[id] = slices.Clone(users)
	for _, u := range users {
		w.stay(id, u, true)
	}
	w.mu.Unlock()
	for _, u := range users {
		w.seen.Members(id, u, true)()
	}
	return id
}

// judge asks the oracle. It has no excuse for any fault, so all repairs must be on.
func (w *world) judge(r oracle.Rules) {
	v := w.seen.Judge(r)
	if v.OK() {
		return
	}
	for what, n := range map[string]int{"missing": v.ConfirmedMissing, "duplicates": v.LogicalDuplicates, "order": v.OrderingViolations,
		"false delivered": v.FalseDeliveryTicks, "false read": v.FalseReadTicks, "no tick": v.MissingTicks, "unauthorized": v.UnauthorizedDeliveries} {
		if n > 0 {
			w.add("oracle "+what, n) // for report
		}
	}
	w.mu.Lock()
	moved := w.n["kafka chat.copies.retry"]
	w.mu.Unlock()
	w.mu.Lock()
	w.suspect(strings.Join(v.Examples, " "))
	w.mu.Unlock()
	w.t.Errorf(oracleComplains+"; %d confirmed, %d copies expected, %d records moved to the retry topic: %v", v.Confirmed, v.Expected, moved, v.Examples)
}

// check compares what the devices that are online have with what was sent: every
// message that Chat said it saved, once and in the order of its sender, and at the
// sender a tick for everybody who has it.
func (w *world) check() {
	w.judge(oracle.Rules{Deadline: time.Minute})
	w.mu.Lock()
	defer w.mu.Unlock()
	online := map[string][]*device{}
	for _, d := range w.devices {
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
		for _, e := range d.lost {
			if d.conn != "" && !d.removed && w.renumbers(d, e) && !d.known[e.EntryId] {
				m := e.GetMessage()
				if at := w.savedBy[got{m.MessageId, d.user}]; m.SavedAtMs < d.since && !at.IsZero() && at.UnixMilli() < d.since {
					w.n["a phone has it from before the device was linked"]++
					continue // a new device gets such ones from the phone
				}
				w.n["confirmed a number that never came"]++
				w.suspect(e.EntryId + " " + id)
			}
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
			for _, d := range online[u] {
				at := d.came[m.id]
				if at == 0 && d.since < m.at.SavedAtMs && d.id != m.from { // the phone that sent it has it anyway
					missing++
					w.suspect(m.id + " " + d.id)
					w.t.Logf("missing: own %t, group %t, device linked %d ms before the message was saved, web %t, copies moved to the retry topic %d", u == m.sender, w.groups[m.chat] != nil,
						m.at.SavedAtMs-d.since, d.kind == commonv1.DeviceKind_DEVICE_KIND_WEB, w.n["kafka chat.copies.retry"])
				}
				// While a user has one device, it gets no copies of its own messages.
				// If Kafka repeats one after a second device was linked, it comes late
				// to the phone that sent it, and to devices that do not need it.
				before := w.sent[m.prev]
				lateIsFine := u == m.sender && before != nil && (d.id == before.from || d.since >= before.at.SavedAtMs)
				if at > 0 && d.came[m.prev] > at && !lateIsFine {
					w.t.Errorf("%s got %s before %s", d.id, m.id, m.prev)
					w.t.Logf("order: own %t, group %t, copies moved to the retry topic %d", u == m.sender, w.groups[m.chat] != nil, w.n["kafka chat.copies.retry"])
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
						w.suspect(m.id + " " + d.id)
					}
				}
			}
		}
	}
	if missing > 0 || noTick > 0 {
		w.t.Errorf("%d messages and %d ticks are missing", missing, noTick)
	}
	if n := w.n["tick for a message that is not there"] + w.n["waited 10 seconds"]; n > 0 {
		w.t.Errorf("%d times a message came after a later one of its sender", n)
	}
	if n := w.n["confirmed a number that never came"]; n > 0 {
		w.t.Errorf("%d times a device confirmed an entry that it did not have", n)
	}
}
