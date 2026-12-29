package fake

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
)

// The heartbeat of the contract: a phone that hears nothing for 45 seconds
// connects again.
const (
	pingEvery = 25 * time.Second
	pongWait  = 10 * time.Second
)

// conn is one open WebSocket.
type conn struct {
	socket *websocket.Conn
	send   chan []byte
	gone   chan struct{}
}

type frame struct {
	Type string         `json:"type"`
	ID   string         `json:"id"`
	Data map[string]any `json:"data"`
}

func (c *conn) put(kind, id string, data any) {
	body, err := json.Marshal(map[string]any{"type": kind, "id": id, "data": data})
	if err != nil {
		panic(err) // a mistake in this file
	}
	select {
	case c.send <- body:
	case <-c.gone:
	}
}

// beat closes the connection if the phone does not answer any more. It is not
// done where frames are written: they would have to wait for the answer.
func (c *conn) beat() {
	every := time.NewTicker(pingEvery)
	defer every.Stop()
	for {
		select {
		case <-c.gone:
			return
		case <-every.C:
			ctx, cancel := context.WithTimeout(context.Background(), pongWait)
			err := c.socket.Ping(ctx)
			cancel()
			if err != nil {
				_ = c.socket.CloseNow()
				return
			}
		}
	}
}

// CutAll closes all connections without a goodbye.
func (b *Backend) CutAll() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, u := range b.users {
		if u.conn != nil {
			go func(s *websocket.Conn) { _ = s.CloseNow() }(u.conn.socket)
		}
	}
}

func (b *Backend) socket(w http.ResponseWriter, r *http.Request) {
	u := b.user(r)
	if u == nil {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	socket, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	defer func() { _ = socket.CloseNow() }()
	c := &conn{socket: socket, send: make(chan []byte, 256), gone: make(chan struct{})}
	defer close(c.gone)
	go c.beat()
	go func() {
		for {
			select {
			case <-c.gone:
				return
			case body := <-c.send:
				if socket.Write(context.Background(), websocket.MessageText, body) != nil {
					return
				}
			}
		}
	}()
	defer func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if u.conn == c {
			u.conn = nil
		}
	}()
	for {
		_, body, err := socket.Read(context.Background())
		if err != nil {
			return
		}
		var f frame
		if json.Unmarshal(body, &f) != nil || f.Type == "hello" && b.late() {
			_ = socket.Close(websocket.StatusPolicyViolation, "")
			return
		}
		b.handle(u, c, f)
	}
}

func (b *Backend) late() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.turn("late", b.faults.Late)
}

func (b *Backend) handle(u *user, c *conn, f frame) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.requests[f.Type]++
	if b.OnFrame != nil {
		b.OnFrame(Frame{u.id, f.Type, f.ID, f.Data, time.Now()})
	}
	text := func(name string) string { s, _ := f.Data[name].(string); return s }
	switch f.Type {
	case "hello":
		seq, _ := f.Data["saved_seq"].(float64)
		b.confirm(u, int64(seq)) // the last ack can have been lost
		u.conn = c
		c.put("welcome", f.ID, map[string]any{"conn_id": uuid.NewString(), "server_time_ms": time.Now().UnixMilli()})
		for waiting := u.log[min(int(seq), len(u.log)):]; len(waiting) > 0; waiting = waiting[min(256, len(waiting)):] {
			c.put("log.batch", "", map[string]any{"entries": waiting[:min(256, len(waiting))]})
		}
	case "ping":
		c.put("pong", f.ID, nil)
	case "msg.send":
		b.message(u, c, f)
	case "log.ack":
		seq, _ := f.Data["seq"].(float64)
		b.confirm(u, int64(seq))
	case "presence.watch":
		c.put("presence.watching", f.ID, map[string]any{"allowed": true, "current": nil})
	case "chat.read":
		c.put("ok", f.ID, nil)
		b.read(u, f)
	case "typing":
	case "call.start", "call.ringing", "call.accept", "call.decline", "call.hangup", "call.signal", "call.join":
		b.call(u, c, f, text)
	default:
		c.put("ok", f.ID, nil)
	}
}

// message needs mu.
func (b *Backend) message(u *user, c *conn, f frame) {
	chat, _ := f.Data["chat"].(map[string]any)
	kind, _ := chat["kind"].(string)
	id, _ := chat["id"].(string)
	prev, _ := f.Data["prev_id"].(string)
	faults := b.faults
	reply := func(kind string, data map[string]any) {
		if faults.Slow > 0 {
			time.AfterFunc(faults.Slow, func() { c.put(kind, f.ID, data) })
			return
		}
		c.put(kind, f.ID, data)
	}
	if at, ok := u.saved[f.ID]; ok {
		reply("msg.ack", map[string]any{"saved_at_ms": at, "duplicate": true})
		return
	}
	if last := u.last[kind+id]; last != prev {
		reply("msg.reject", map[string]any{"reason": "prev_missing", "last_id": last})
		return
	}
	if reason := b.forbidden(u, id, f.Data["content"]); reason != "" {
		reply("msg.reject", map[string]any{"reason": reason})
		return
	}
	if b.turn("refuse", faults.Refuse) {
		reply("msg.reject", map[string]any{"reason": "not_allowed"})
		return
	}
	at := max(time.Now().UnixMilli(), b.lastSave)
	b.lastSave = at
	u.saved[f.ID], u.last[kind+id] = at, f.ID
	if b.turn("mute", faults.Mute) {
		go func() { _ = c.socket.CloseNow() }()
	} else {
		reply("msg.ack", map[string]any{"saved_at_ms": at, "duplicate": false})
	}

	var previous any
	if prev != "" {
		previous = prev
	}
	copyOf := func(chat map[string]any, message string) map[string]any {
		return map[string]any{
			"message_id": message, "chat": chat, "sender_id": u.id, "sender_device_id": u.device,
			"prev_id": previous, "saved_at_ms": at, "content": f.Data["content"],
		}
	}
	to, seen := []string{id}, map[string]any{"kind": "direct", "id": u.id}
	if kind == "group" {
		to, seen = b.groups[id], chat
	} else if other := b.users[id]; other != nil && other.blocked[u.id] {
		to = nil // the sender must not learn of it
	}
	if b.OnSave != nil {
		content, _ := f.Data["content"].(map[string]any)
		b.OnSave(Saved{u.id, f.ID, id, slices.DeleteFunc(slices.Clone(to), func(m string) bool { return m == u.id }), content, time.Now()})
	}
	for _, person := range to {
		if person == u.id {
			continue
		}
		if b.turn("lose", faults.Lose) {
			continue
		}
		if b.turn("misroute", faults.Misroute) {
			for other := range b.users {
				if other != u.id && other != person && !contains(to, other) {
					person = other
					break
				}
			}
		}
		if b.turn("hold", faults.Hold) {
			time.AfterFunc(faults.HoldFor, func() {
				b.mu.Lock()
				defer b.mu.Unlock()
				b.deliver(person, copyOf(seen, f.ID))
			})
			continue
		}
		b.deliver(person, copyOf(seen, f.ID))
		if b.turn("double", faults.Double) {
			b.deliver(person, copyOf(seen, f.ID))
		}
		if b.turn("invent", faults.Invent) {
			b.deliver(person, copyOf(seen, uuid.Must(uuid.NewV7()).String()))
		}
	}
}

// forbidden is why somebody may not write this, or "". It needs mu.
func (b *Backend) forbidden(u *user, chat string, content any) string {
	switch {
	case b.removed[chat+u.id]:
		return "not_member"
	case u.blocked[chat]:
		return "you_blocked_user"
	}
	c, _ := content.(map[string]any)
	for _, kind := range []string{"edit", "delete"} {
		change, _ := c[kind].(map[string]any)
		target, _ := change["target_id"].(string)
		if _, own := u.saved[target]; change != nil && !own {
			return "not_allowed"
		}
	}
	return ""
}

// read tells the senders how far somebody has read. It needs mu.
func (b *Backend) read(u *user, f frame) {
	if !b.Reads {
		return
	}
	chat, _ := f.Data["chat"].(map[string]any)
	if chat["kind"] == "direct" {
		chat = map[string]any{"kind": "direct", "id": u.id}
	}
	all, _ := f.Data["read"].([]any)
	for _, one := range all {
		r, _ := one.(map[string]any)
		sender, _ := r["sender_id"].(string)
		b.add(sender, entry{"receipts": []map[string]any{{"chat": chat, "from_user_id": u.id, "kind": "read", "up_to": r["up_to"]}}})
	}
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// deliver needs mu.
func (b *Backend) deliver(to string, message map[string]any) {
	b.add(to, entry{"own": false, "message": message})
}

func (b *Backend) add(to string, e entry) {
	u := b.users[to]
	if u == nil {
		return
	}
	u.seq++ // so that entry n is log[n-1]
	e["seq"], e["entry_id"] = u.seq, uuid.NewString()
	u.log = append(u.log, e)
	if u.conn != nil && !b.faults.Silent {
		u.conn.put("log.batch", "", map[string]any{"entries": []entry{e}})
	}
}

// ticked reports whether the sender of a message gets ticks for it. Reactions,
// edits and deletes have none.
func ticked(m map[string]any) bool {
	content, _ := m["content"].(map[string]any)
	for _, kind := range []string{"reaction", "edit", "delete"} {
		if content[kind] != nil {
			return false
		}
	}
	return true
}

// confirm writes the second ticks. It needs mu.
func (b *Backend) confirm(u *user, seq int64) {
	seq = min(seq, u.seq)
	if seq <= u.acked {
		return
	}
	type chain struct{ sender, group string }
	latest := map[chain]map[string]any{}
	for _, e := range u.log[u.acked:seq] {
		m, _ := e["message"].(map[string]any)
		if m == nil || e["own"] == true || !ticked(m) {
			continue
		}
		c := chain{}
		c.sender, _ = m["sender_id"].(string)
		if chat, _ := m["chat"].(map[string]any); chat["kind"] == "group" {
			c.group, _ = chat["id"].(string)
		}
		latest[c] = m
	}
	clear(u.log[u.acked:seq]) // nobody asks for them again, and there can be millions
	u.acked = seq
	for c, m := range latest {
		chat := map[string]any{"kind": "direct", "id": u.id}
		if c.group != "" {
			chat = map[string]any{"kind": "group", "id": c.group}
		}
		b.add(c.sender, entry{"receipts": []map[string]any{{
			"chat": chat, "from_user_id": u.id, "kind": "delivered",
			"up_to": map[string]any{"saved_at_ms": m["saved_at_ms"], "message_id": m["message_id"]},
		}}})
	}
}

// call needs mu.
func (b *Backend) call(u *user, c *conn, f frame, text func(string) string) {
	tell := func(to, kind string, data map[string]any) {
		if other := b.users[to]; other != nil && other.conn != nil {
			other.conn.put(kind, "", data)
		}
	}
	id := text("call_id")
	access := map[string]any{"ice": map[string]any{"servers": append([]any{}, b.ICE...)}}
	k := b.calls[id]
	if f.Type == "call.start" {
		chat, _ := f.Data["chat"].(map[string]any)
		to, _ := chat["id"].(string)
		k = &call{id: id, caller: u.id, callee: to}
		if chat["kind"] == "group" {
			k.group, k.callee = to, ""
			for other, running := range b.calls {
				if running.group == to {
					c.put("call.started", f.ID, map[string]any{"result": "already_running", "call_id": other})
					return
				}
			}
			access = map[string]any{"livekit": map[string]any{"url": "ws://127.0.0.1:9", "token": "none"}}
		}
		b.calls[id] = k
		c.put("call.started", f.ID, map[string]any{"result": "ok", "call_id": id, "access": access})
		for _, m := range append([]string{k.callee}, b.groups[k.group]...) {
			if m != u.id {
				tell(m, "call.incoming", map[string]any{"call_id": id, "chat": chat, "caller_id": u.id, "video": f.Data["video"]})
			}
		}
		return
	}
	if k == nil {
		if f.ID != "" {
			c.put("error", f.ID, map[string]any{"code": "not_found", "retry": false})
		}
		return
	}
	other := k.callee
	if u.id == k.callee {
		other = k.caller
	}
	switch f.Type {
	case "call.ringing":
		tell(k.caller, "call.ringing", map[string]any{"call_id": id, "user_id": u.id})
	case "call.accept", "call.join":
		c.put("call.joined", f.ID, map[string]any{"result": "ok", "access": access, "peer": map[string]any{"user_id": k.caller, "device_id": b.users[k.caller].device}})
		if k.group == "" {
			tell(k.caller, "call.accepted", map[string]any{"call_id": id, "user_id": u.id, "device_id": u.device})
		}
	case "call.signal":
		c.put("ok", f.ID, nil)
		tell(other, "call.signal", map[string]any{"call_id": id, "from_user_id": u.id, "from_device_id": u.device, "payload": f.Data["payload"]})
	case "call.hangup", "call.decline":
		c.put("ok", f.ID, nil)
		tell(other, "call.stopped", map[string]any{"call_id": id, "reason": "ended"})
		if k.group == "" || u.id == k.caller {
			delete(b.calls, id)
		}
	}
}
