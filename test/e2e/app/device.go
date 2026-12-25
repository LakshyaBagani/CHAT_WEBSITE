package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

const (
	tickEvery      = 100 * time.Millisecond // acks, retries and holds
	pingEvery      = 20 * time.Second
	silence        = 45 * time.Second // without any frame, although pings were sent
	helloWait      = 10 * time.Second
	writeWait      = 5 * time.Second
	queueSize      = 512
	maxFrame       = 512<<10 + 1
	refreshBefore  = time.Minute
	maxReconnect   = time.Minute
	reconnectWaits = 4 * time.Second // the random part of the first wait
)

// Kinds of devices.
const (
	Phone   = "phone"
	Website = "web"
)

// ErrOffline means that the connection closed before an answer came.
var ErrOffline = errors.New("the device is not connected")

// Event is a frame that is not kept in the log, such as typing or a call.
type Event struct {
	Frame

	At time.Time
}

// FrameError is an "error" frame.
type FrameError struct {
	Code       string `json:"code"`
	Retry      bool   `json:"retry"`
	RetryAfter int64  `json:"retry_after_ms"`
}

func (e *FrameError) Error() string { return "error frame " + e.Code }

// Device is one installed app or one browser. Connect starts it, Close stops it
// and waits. What it has saved stays, as on a real device.
type Device struct {
	Kind   string
	UserID string
	ID     string

	client *Client

	refreshing sync.Mutex // one refresh at a time; held during the request

	mu       sync.Mutex
	session  session
	db       *Database
	out      *Outbox
	link     *link // nil while not connected
	frozen   bool
	events   []Event
	loggedIn bool
	ended    string // reason of 4403
	problems []string

	life sync.Mutex // guards the next two
	stop context.CancelFunc
	done chan struct{}
}

// link is one WebSocket.
type link struct {
	socket  *websocket.Conn
	send    chan []byte
	cancel  context.CancelCauseFunc
	answers map[string]chan Frame // guarded by Device.mu
	ready   bool                  // after welcome
	ackDue  bool
	heard   time.Time
	closed  error // what the reader saw at the end; it has the close code
}

func newDevice(c *Client, kind string, s session) *Device {
	return &Device{
		Kind: kind, UserID: s.user, ID: s.device, client: c, session: s, loggedIn: true,
		db: NewDatabase(s.user), out: NewOutbox(),
	}
}

func (d *Device) problem(format string, args ...any) {
	if len(d.problems) < maxComplaints {
		d.problems = append(d.problems, fmt.Sprintf(format, args...))
	}
}

// Connect opens the app: it connects, and connects again whenever the
// connection is lost, until Close. It returns when the server has said welcome.
func (d *Device) Connect(ctx context.Context) error {
	d.life.Lock()
	if d.stop == nil {
		run, cancel := context.WithCancel(context.WithoutCancel(ctx))
		d.stop, d.done = cancel, make(chan struct{})
		go func(done chan struct{}) {
			defer close(done)
			d.stayConnected(run)
		}(d.done)
	}
	done := d.done
	d.life.Unlock()

	look := time.NewTicker(10 * time.Millisecond)
	defer look.Stop()
	for !d.Online() {
		select {
		case <-ctx.Done():
			return fmt.Errorf("connect: %w", ctx.Err())
		case <-done:
			return fmt.Errorf("connect: the server has ended the login (%s)", d.Ended())
		case <-look.C:
		}
	}
	return nil
}

// Close closes the app or the browser tab. The device can Connect again.
func (d *Device) Close() {
	d.life.Lock()
	defer d.life.Unlock()
	if d.stop != nil {
		d.stop()
		<-d.done
		d.stop, d.done = nil, nil
	}
}

// stayConnected follows the table of close codes of the contract.
func (d *Device) stayConnected(ctx context.Context) {
	failures := 0
	for ctx.Err() == nil {
		welcomed, err := d.connectOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if d.Ended() != "" { // a refresh said so
			return
		}
		if welcomed {
			failures = 0
		}
		code := websocket.CloseStatus(err)
		wait := min((time.Second+rand.N(reconnectWaits))<<min(failures, 6), maxReconnect)
		failures++
		status, _ := Status(err)
		switch {
		case code == 4401, status == http.StatusUnauthorized:
			if d.Refresh(ctx) == nil && failures == 1 {
				wait = 0
			}
		case code == 4403:
			var closed websocket.CloseError
			errors.As(err, &closed)
			d.logOut(closed.Reason)
			return
		case code == 4409:
			return
		case code == websocket.StatusPolicyViolation, code == websocket.StatusMessageTooBig:
			d.mu.Lock()
			d.problem("the server closed the connection with %d", code)
			d.mu.Unlock()
			wait = maxReconnect
		}
		if d.Ended() != "" {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

// logOut deletes the local data where the contract says so.
func (d *Device) logOut(reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ended, d.loggedIn = reason, false
	if reason == "account_deleted" || d.Kind == Website {
		d.db.messages = map[string]*Message{}
	}
}

func (d *Device) connectOnce(ctx context.Context) (welcomed bool, err error) {
	if d.expiresWithin(refreshBefore) {
		if err := d.Refresh(ctx); err != nil {
			return false, err
		}
	}
	dialCtx, dialed := context.WithTimeout(ctx, helloWait)
	defer dialed()
	socket, resp, err := websocket.Dial(dialCtx, "ws"+d.client.gateway[len("http"):]+"/v1/ws", &websocket.DialOptions{HTTPHeader: d.credentials(true)})
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			return false, &APIError{Status: resp.StatusCode}
		}
		return false, fmt.Errorf("open the socket: %w", err)
	}
	defer func() { _ = socket.CloseNow() }()
	socket.SetReadLimit(maxFrame)

	linkCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	l := &link{socket: socket, send: make(chan []byte, queueSize), cancel: cancel, answers: map[string]chan Frame{}, heard: time.Now()}
	d.mu.Lock()
	d.link = l
	d.enqueue(l, "hello", "hello", map[string]any{"saved_seq": d.db.savedSeq, "app_open": true, "app_version": "e2e"})
	d.mu.Unlock()

	g, gctx := errgroup.WithContext(linkCtx)
	g.Go(func() error { return d.read(gctx, l) })
	g.Go(func() error { return write(gctx, l) })
	g.Go(func() error { return d.tick(gctx, l) })
	g.Go(func() error { return d.keepLogin(gctx) })
	g.Go(func() error { // the reader ends only with the socket
		<-gctx.Done()
		_ = socket.Close(websocket.StatusNormalClosure, "")
		return nil
	})
	err = g.Wait()

	d.mu.Lock()
	defer d.mu.Unlock()
	if websocket.CloseStatus(l.closed) > 0 {
		err = l.closed // the writer can notice the end first
	}
	d.link = nil
	d.out.Disconnected()
	for _, answer := range l.answers {
		close(answer)
	}
	l.answers = nil
	return l.ready, err
}

func write(ctx context.Context, l *link) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case body := <-l.send:
			ctx, cancel := context.WithTimeout(ctx, writeWait)
			err := l.socket.Write(ctx, websocket.MessageText, body)
			cancel()
			if err != nil {
				return fmt.Errorf("write: %w", err)
			}
		}
	}
}

// read does not stop with ctx, but with the socket: a cancelled read would hide
// the close code of the server.
func (d *Device) read(ctx context.Context, l *link) error {
	for {
		_, body, err := l.socket.Read(context.WithoutCancel(ctx))
		if err != nil {
			d.mu.Lock()
			l.closed = err
			d.mu.Unlock()
			return fmt.Errorf("read: %w", err)
		}
		var f Frame
		if err := json.Unmarshal(body, &f); err != nil {
			d.mu.Lock()
			d.problem("a frame is not JSON")
			d.mu.Unlock()
			continue
		}
		d.mu.Lock()
		l.heard = time.Now()
		d.receive(l, f)
		d.mu.Unlock()
	}
}

// tick does what an app does on timers.
func (d *Device) tick(ctx context.Context, l *link) error {
	every := time.NewTicker(tickEvery)
	defer every.Stop()
	pinged := time.Now()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case now := <-every.C:
			d.mu.Lock()
			quiet := now.Sub(l.heard)
			if !l.ready && quiet > helloWait || quiet > silence {
				d.mu.Unlock()
				return errors.New("the server is silent")
			}
			d.db.Release(now)
			if l.ackDue {
				l.ackDue = false
				d.enqueue(l, "log.ack", "", map[string]any{"seq": d.db.savedSeq})
			}
			if now.Sub(pinged) > pingEvery {
				pinged = now
				d.enqueue(l, "ping", uuid.NewString(), nil)
			}
			d.pump(l, now)
			d.mu.Unlock()
		}
	}
}

// keepLogin gets a new access token before the old one ends, and tells the
// server on the open connection.
func (d *Device) keepLogin(ctx context.Context) error {
	for {
		d.mu.Lock()
		wait := time.Until(d.session.expires) - refreshBefore
		d.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(max(wait, time.Second)):
		}
		if d.Refresh(ctx) != nil {
			continue // it is tried again until the server closes with 4401
		}
		d.mu.Lock()
		token := string(d.session.access)
		d.mu.Unlock()
		if _, err := d.Request(ctx, "auth.refresh", uuid.NewString(), map[string]any{"access_token": token}); err != nil && ctx.Err() == nil {
			d.mu.Lock()
			d.problem("auth.refresh: %v", err)
			d.mu.Unlock()
		}
	}
}

// enqueue needs mu, which keeps the frames in order. It never waits.
func (d *Device) enqueue(l *link, kind, id string, data any) {
	f := Frame{Type: kind, ID: id}
	if data != nil {
		var err error
		if f.Data, err = json.Marshal(data); err != nil {
			d.problem("encode %s: %v", kind, err)
			return
		}
	}
	body, err := json.Marshal(f)
	if err != nil {
		d.problem("encode %s: %v", kind, err)
		return
	}
	select {
	case l.send <- body:
	default:
		l.cancel(errors.New("the connection is too slow"))
	}
}

func (d *Device) pump(l *link, now time.Time) {
	if !l.ready || d.frozen {
		return
	}
	for _, m := range d.out.Next(now) {
		var prev *string
		if m.prev != "" {
			prev = &m.prev
		}
		d.enqueue(l, "msg.send", m.ID, map[string]any{"chat": m.Chat, "prev_id": prev, "content": m.Content})
	}
}

func (d *Device) receive(l *link, f Frame) {
	now := time.Now()
	if answer := l.answers[f.ID]; f.ID != "" && answer != nil {
		delete(l.answers, f.ID)
		answer <- f // has room for one
		return
	}
	switch f.Type {
	case "welcome":
		l.ready = true
		d.pump(l, now)
	case "log.batch":
		if d.frozen {
			return
		}
		var batch struct {
			Entries []Entry `json:"entries"`
		}
		if json.Unmarshal(f.Data, &batch) != nil || len(batch.Entries) == 0 {
			d.problem("a log.batch is not that of the contract")
			return
		}
		for _, sent := range d.db.Save(batch.Entries, now) {
			d.saved(sent.id, sent.savedAtMS)
		}
		l.ackDue = true
		d.pump(l, now)
	case "msg.ack":
		var ack struct {
			SavedAtMS int64 `json:"saved_at_ms"`
		}
		if json.Unmarshal(f.Data, &ack) != nil || ack.SavedAtMS == 0 {
			d.problem("a msg.ack has no time")
			return
		}
		d.saved(f.ID, ack.SavedAtMS)
		d.pump(l, now)
	case "msg.reject":
		var reject struct {
			Reason string  `json:"reason"`
			LastID *string `json:"last_id"`
		}
		if json.Unmarshal(f.Data, &reject) != nil || reject.Reason == "" {
			d.problem("a msg.reject has no reason")
			return
		}
		last := ""
		if reject.LastID != nil {
			last = *reject.LastID
		}
		d.out.Rejected(f.ID, reject.Reason, last, now)
		d.pump(l, now)
	case "error":
		var e FrameError
		if json.Unmarshal(f.Data, &e) != nil || e.Code == "" {
			d.problem("an error frame has no code")
			return
		}
		d.out.Failed(f.ID, e.Code, e.Retry, time.Duration(e.RetryAfter)*time.Millisecond, now)
	case "pong", "ok":
	default:
		d.events = append(d.events, Event{f, now})
	}
}

func (d *Device) saved(id string, savedAtMS int64) {
	if m := d.out.Saved(id, savedAtMS); m != nil {
		d.db.Confirmed(d.ID, m, savedAtMS)
	}
}

// Send writes a message. It goes out as soon as it can; see Outgoing.Done.
func (d *Device) Send(chat Chat, content Content) *Outgoing {
	return d.SendAs(NewID(), chat, content)
}

// SendAs is Send with an id that the caller has chosen.
func (d *Device) SendAs(id string, chat Chat, content Content) *Outgoing {
	d.mu.Lock()
	defer d.mu.Unlock()
	m := d.out.Add(id, chat, content)
	if d.link != nil {
		d.pump(d.link, time.Now())
	}
	return m
}

// NewID makes an id for a message or a call.
func NewID() string { return uuid.Must(uuid.NewV7()).String() }

// Request sends any frame and waits for its answer. An "error" frame comes back
// as a *FrameError. It does not repeat anything.
func (d *Device) Request(ctx context.Context, kind, id string, data any) (Frame, error) {
	answer := make(chan Frame, 1)
	d.mu.Lock()
	l := d.link
	if l == nil || !l.ready {
		d.mu.Unlock()
		return Frame{}, ErrOffline
	}
	l.answers[id] = answer
	d.enqueue(l, kind, id, data)
	d.mu.Unlock()
	select {
	case <-ctx.Done():
		return Frame{}, fmt.Errorf("%s: %w", kind, ctx.Err())
	case f, ok := <-answer:
		if !ok {
			return Frame{}, ErrOffline
		}
		if f.Type == "error" {
			e := &FrameError{}
			_ = json.Unmarshal(f.Data, e) // an empty code fails the test anyway
			return f, e
		}
		return f, nil
	}
}

// Tell sends a frame that has no answer.
func (d *Device) Tell(kind string, data any) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.link == nil || !d.link.ready {
		return ErrOffline
	}
	d.enqueue(d.link, kind, "", data)
	return nil
}

// Freeze makes the app stop working while its connection stays open, as when
// the system suspends it: it saves, confirms and sends nothing.
func (d *Device) Freeze(on bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.frozen = on
}

// Online reports whether the server has said welcome on this connection.
func (d *Device) Online() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.link != nil && d.link.ready
}

// Ended is the reason why the server has ended the login, or "".
func (d *Device) Ended() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ended
}

// Timeline is a chat as the app shows it.
func (d *Device) Timeline(chat Chat) []Message {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.db.Timeline(chat)
}

// Message finds a message that the app shows.
func (d *Device) Message(id string) (Message, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	m := d.db.messages[id]
	if m == nil {
		return Message{}, false
	}
	shown := *m
	shown.Reactions = maps.Clone(m.Reactions)
	return shown, true
}

// Has reports whether a message, edit, delete or reaction is on the device, also
// one that still waits for the message before it.
func (d *Device) Has(id string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.db.entries[id]
	_, sent := d.out.saved[id]
	return ok || sent
}

// Ticked is how far someone has received or read a chat.
func (d *Device) Ticked(chat Chat, from, kind string) Position {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.db.ticks[tickKey{chat, from, kind}]
}

// Unsent is how many messages have no final answer.
func (d *Device) Unsent() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.out.Waiting()
}

// Confirmed is what this device has sent in a chat and the server has saved, in
// order.
func (d *Device) Confirmed(chat Chat) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.out.Confirmed(chat)
}

// Answers counts the rejections and errors for messages by reason.
func (d *Device) Answers() map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return maps.Clone(d.out.answers)
}

// Events are the frames of a type outside the log, the oldest first.
func (d *Device) Events(kind string) []Event {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(d.events), func(e Event) bool { return e.Type != kind })
}

// Log is what the app has saved besides messages and ticks.
type Log struct {
	Reads    []ReadSync
	Cleared  []ChatDeleted
	Groups   []GroupEvent
	Missed   []MissedCall
	Settings map[Chat]int64
	Account  map[string]int
	Repeated int // entries that came more than once and were ignored
	Twice    int // of those, ticks that the server has saved twice
}

// Log returns a copy.
func (d *Device) Log() Log {
	d.mu.Lock()
	defer d.mu.Unlock()
	db := d.db
	return Log{
		slices.Clone(db.reads), slices.Clone(db.cleared), slices.Clone(db.groups), slices.Clone(db.missed),
		maps.Clone(db.settings), maps.Clone(db.account), db.repeated, db.twice,
	}
}

// Problems are the things that the contract does not allow and that this device
// has seen.
func (d *Device) Problems() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Concat(d.problems, d.db.complaints, d.out.complaints)
}
