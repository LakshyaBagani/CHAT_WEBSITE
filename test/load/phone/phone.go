package phone

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

const (
	helloWait   = 10 * time.Second
	writeWait   = 5 * time.Second
	silence     = 45 * time.Second // the server pings every 25 seconds
	ackAfter    = 150 * time.Millisecond
	leaveWait   = time.Second            // for the last acknowledgement
	lookAgain   = 500 * time.Millisecond // at messages without an answer
	queueSize   = 64
	maxFrame    = 512<<10 + 1
	renewBefore = 2 * time.Minute // at the earliest; the latest is one minute
	gapWait     = 15 * time.Second
	firstWait   = time.Second // after a lost connection, plus the random part
	randomWait  = 4 * time.Second
	longestWait = time.Minute
	readShare   = 2                      // every second message is read
	readEvery   = 500 * time.Millisecond // but nobody reads faster than this
	inFlight    = 2 * time.Second        // what is saved so shortly before the end of a connection can miss it
	keptUps     = 16
	appVersion  = "load"
)

// ErrOffline means that there is no connection, or that it ended before the
// answer came.
var ErrOffline = errors.New("the phone is not connected")

// Phone is one user with one device.
type Phone struct {
	User fleet.User

	w *World

	life     sync.Mutex // held while opening and closing
	renewing sync.Mutex // held during the request for new tokens
	unsure   bool       // an answer to such a request was lost, so the tokens can be old; needs renewing

	mu       sync.Mutex
	session  *Session
	out      *app.Outbox
	waiting  map[string]*written // messages without a final answer
	seq      uint32              // of the last written message
	wrote    time.Time           // the last one
	sawAt    time.Time           // when it last read a message of somebody else
	disputed int                 // answers of the server that did not fit together
	savedSeq int64               // of the log
	chains   map[chain]reached   // of each sender in each chat
	gaps     map[chain]gap
	ticks    map[chain]ticks // of others for messages of this user
	seenAt   time.Time       // the last sign of life of the last connection
	link     *link
	ups      []span // the last connections before link
	day      day
	ackDue   bool
	looking  bool
	stop     context.CancelCauseFunc // nil while the app is closed
	done     chan struct{}
	lostAt   time.Time
	rest     rest
}

// rest is the last time in which the phone had no network because the tool wanted it.
type rest struct{ from, to time.Time }

// held reports whether a message could not be sent in time because its phone had to rest.
func (r rest) held(m *written) bool {
	return !m.due.Before(r.from) && m.due.Before(r.to) && !m.first.Before(r.to)
}

type written struct {
	*app.Outgoing
	seq    uint32
	due    time.Time
	stage  uint32    // in which it was written
	first  time.Time // sent for the first time
	family talk.Family
	then   func(id string, seq uint32, at time.Time) // at the single tick, or nil
}

// reached is the last message that has come, and the last one that was read. read
// is only kept in a run that imitates a day.
type reached struct{ seq, read uint32 }

type chain struct {
	from  fleet.User
	group fleet.Group // -1 for a direct chat
}

// guest reports whether the user is mostly away, and comes online in turns.
func (p *Phone) guest() bool { return p.w.Shape.Turn > 0 && p.w.Shape.Offline(p.User) }

// ticks are the last own messages that somebody has got and read.
type ticks struct{ delivered, read uint32 }

type gap struct {
	needs uint32
	since time.Time
}

// span is when a phone was connected for sure, in milliseconds.
type span struct{ from, to int64 }

// wasUp reports whether the phone was connected at a time and also for a moment
// after it, in one of its connections before this one. It needs mu.
func (p *Phone) wasUp(ms int64) bool {
	return slices.ContainsFunc(p.ups, func(s span) bool { return s.from <= ms && ms <= s.to-inFlight.Milliseconds() })
}

// link is one WebSocket.
type link struct {
	socket   *websocket.Conn
	send     chan []byte
	ready    bool                      // after "welcome"; guarded by Phone.mu
	cut      bool                      // by the tool; guarded by Phone.mu
	left     bool                      // the app is closing and saves nothing more; guarded by Phone.mu
	since    time.Time                 // dialled, and then welcomed
	news     time.Time                 // the last entry of the log
	fetched  time.Time                 // the last copy that has waited, or "welcome"
	answers  map[string]chan app.Frame // guarded by Phone.mu; nil after the end
	heard    atomic.Int64
	welcomed func() // lets the next one dial
}

// New makes a phone that is logged in and closed.
func New(w *World, s *Session) *Phone {
	return &Phone{
		User: fleet.User(s.User), w: w, session: s, out: app.NewOutbox(),
		waiting: map[string]*written{}, chains: map[chain]reached{},
	}
}

var (
	errClosed = errors.New("the app was closed")
	errCut    = errors.New("the tool has cut the connection")
)

// Open opens the app: it connects, and connects again when the connection is
// lost. It does nothing if the app is open, and waits if it is closing.
func (p *Phone) Open(ctx context.Context) {
	p.life.Lock()
	defer p.life.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stop != nil {
		return
	}
	run, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	p.stop, p.done, p.lostAt = cancel, done, time.Time{}
	go func() {
		defer close(done)
		p.live(run)
	}()
}

// Close closes the app in the normal way, and waits.
func (p *Phone) Close() {
	p.life.Lock()
	defer p.life.Unlock()
	p.mu.Lock()
	stop, done := p.stop, p.done
	p.mu.Unlock()
	if stop == nil {
		return
	}
	stop(errClosed)
	<-done
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stop, p.done = nil, nil
}

// Cut takes the network away without a goodbye. The app notices, and connects
// again after the usual random wait.
func (p *Phone) Cut() {
	p.mu.Lock()
	l := p.link
	if l != nil {
		l.cut = true
	}
	p.mu.Unlock()
	if l != nil {
		_ = l.socket.CloseNow()
	}
}

// Online reports whether the server has said welcome on this connection.
func (p *Phone) Online() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.link != nil && p.link.ready
}

// Quiet is for how long nothing new has come on this connection. It is 0
// without one.
func (p *Phone) Quiet() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.link == nil || !p.link.ready {
		return 0
	}
	return time.Since(p.link.news)
}

// Unsent is how many messages have no final answer.
func (p *Phone) Unsent() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.waiting)
}

// Wrote reports whether the user has written something within a time.
func (p *Phone) Wrote(within time.Duration) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.wrote.IsZero() && time.Since(p.wrote) <= within
}

// Finish writes down which messages never got an answer, and the last ticks. Call it at the very
// end, when the app is closed.
func (p *Phone) Finish() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, m := range p.waiting {
		p.record(evidence.Unsent, m, time.Now(), 0)
	}
	clear(p.waiting)
	if p.seq == 0 || p.seenAt.IsZero() {
		return
	}
	p.w.Log.Add(evidence.Record{Kind: evidence.LastSeen, User: uint32(p.User), At: microseconds(p.seenAt)})
	for c, t := range p.ticks {
		p.w.Log.Add(evidence.Record{Kind: evidence.Ticked, User: uint32(p.User), Other: uint32(c.from), Group: uint32(c.group + 1), Seq: t.delivered, Prev: t.read, At: microseconds(p.seenAt)})
	}
	clear(p.ticks)
}

// live follows the rules for connections of the contract.
func (p *Phone) live(ctx context.Context) {
	failures := 0
	for ctx.Err() == nil {
		welcomed, err := p.connectOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		now := time.Now()
		p.mu.Lock()
		if p.lostAt.IsZero() {
			p.lostAt = now
		}
		p.mu.Unlock()
		if welcomed {
			failures = 0
			p.w.Stats.Count(now, Lost, 1)
			p.w.Stats.Count(now, label(Lost, int(websocket.CloseStatus(err))), 1)
		} else {
			p.w.Stats.Count(now, Failed, 1)
			p.w.Stats.Count(now, label(Failed, Reason(err)), 1)
		}
		wait := min((firstWait+rand.N(randomWait))<<min(failures, 6), longestWait)
		failures++
		status, _ := app.Status(err)
		switch code := websocket.CloseStatus(err); {
		case code == 4401, status == http.StatusUnauthorized:
			if p.renew(ctx, true) == nil && failures == 1 {
				wait = 0
			}
		case code == 4403, errors.Is(err, errEnded):
			p.w.Stats.Count(now, LoggedOut, 1)
			p.w.problem("the server ended a login")
			return
		case code == 4409:
			p.w.problem("the server says that the device has connected twice")
			return
		case errors.Is(err, errLost):
			p.w.Stats.Count(now, "logins_lost", 1)
			return
		case !welcomed: // the server does not wait long for a hello, and that can be slow
		case code == websocket.StatusPolicyViolation, code == websocket.StatusMessageTooBig:
			p.w.problem(fmt.Sprintf("the server closed with %d", code))
			wait = longestWait
		}
		// Who waits after a cut is away on purpose. Who then still has no connection
		// is not.
		cut := errors.Is(err, errCut)
		if cut {
			p.w.resting.Add(1)
			p.mu.Lock()
			p.rest = rest{from: now, to: now.Add(wait)}
			p.mu.Unlock()
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		if cut {
			p.w.resting.Add(-1)
		}
	}
}

var errEnded = errors.New("the login has ended")

// errLost is not the fault of the backend: it has taken the refresh, and its answer
// was lost with a connection or a server. The old token then looks stolen.
var errLost = errors.New("the login has ended, because the answer to a refresh was lost")

// Reason is a short name for an error, to count it.
func Reason(err error) string {
	status, code := app.Status(err)
	var refused *app.FrameError
	var named interface{ Reason() string }
	switch {
	case errors.As(err, &named):
		return named.Reason()
	case errors.As(err, &refused):
		return refused.Code
	case code != "":
		return code
	case status != 0:
		return fmt.Sprint(status)
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, ErrOffline):
		return "offline"
	default:
		var op *net.OpError
		if errors.As(err, &op) {
			return op.Op
		}
		return "closed"
	}
}

func (p *Phone) connectOnce(ctx context.Context) (welcomed bool, err error) {
	if err := p.renew(ctx, false); err != nil {
		return false, err
	}
	free := func() {}
	if p.w.Dials != nil {
		select {
		case p.w.Dials <- struct{}{}:
			free = sync.OnceFunc(func() { <-p.w.Dials })
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	defer free()
	p.mu.Lock()
	token := p.session.access
	p.mu.Unlock()
	began := time.Now()
	l := &link{welcomed: free, send: make(chan []byte, queueSize), answers: map[string]chan app.Frame{}, since: began}
	l.heard.Store(began.UnixNano())
	trace := newTrace()
	defer func() {
		if !welcomed {
			p.w.Backend.report(ctx, "connect", trace, err)
		}
	}()
	dial, dialed := context.WithTimeout(ctx, helloWait)
	defer dialed()
	socket, resp, err := websocket.Dial(dial, "ws"+p.w.Backend.gateway(int(p.User))[len("http"):]+"/v1/ws", &websocket.DialOptions{
		HTTPClient:     sockets,
		HTTPHeader:     http.Header{"Authorization": {"Bearer " + string(token)}, traceHeader: {trace.header()}},
		OnPingReceived: func(context.Context, []byte) bool { l.heard.Store(time.Now().UnixNano()); return true },
	})
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			return false, &app.APIError{Status: resp.StatusCode}
		}
		return false, fmt.Errorf("open the socket: %w", err)
	}
	defer func() { _ = socket.CloseNow() }()
	socket.SetReadLimit(maxFrame)
	l.socket = socket

	p.mu.Lock()
	p.link = l
	p.enqueue(l, "hello", "hello", map[string]any{"saved_seq": p.savedSeq, "app_open": true, "app_version": appVersion})
	p.mu.Unlock()

	linkCtx, cancel := context.WithCancel(ctx)
	var g sync.WaitGroup
	g.Go(func() { // ends the reader, which waits for the socket only
		<-linkCtx.Done()
		if errors.Is(context.Cause(ctx), errClosed) {
			p.leave(l)
			_ = socket.Close(websocket.StatusNormalClosure, "")
		}
		_ = socket.CloseNow()
	})
	g.Go(func() { p.write(linkCtx, l) })
	g.Go(func() { p.keepLogin(linkCtx) })
	watchdog := p.guard(l)

	err = p.read(l)
	cancel()
	watchdog.Stop()
	g.Wait()

	p.mu.Lock()
	defer p.mu.Unlock()
	p.link = nil
	if l.ready {
		// Until the last sign of life: later the network may have been away.
		p.seenAt = time.Unix(0, l.heard.Load())
		p.ups = append(p.ups[max(len(p.ups)-keptUps+1, 0):], span{l.since.UnixMilli(), p.seenAt.UnixMilli()})
	}
	p.out.Disconnected()
	for _, answer := range l.answers {
		close(answer)
	}
	l.answers = nil
	if l.cut {
		err = fmt.Errorf("%w: %w", errCut, err)
	}
	return l.ready, err
}

// leave acknowledges what the app has saved, before it closes. What it has saved shortly
// before is not acknowledged yet, and then the audit would want a second tick that no server
// can give. An app without a network says nothing: then the tick must come at the next visit.
func (p *Phone) leave(l *link) {
	p.mu.Lock()
	l.left = true
	something := l.ready && p.savedSeq > 0
	body, err := json.Marshal(map[string]any{"type": "log.ack", "data": map[string]any{"seq": p.savedSeq}})
	p.mu.Unlock()
	if !something || err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), leaveWait)
	defer cancel()
	_ = l.socket.Write(ctx, websocket.MessageText, body) // without a network it comes at the next visit
}

// sockets has no time limit for a request, because a WebSocket is one.
var sockets = &http.Client{Transport: &http.Transport{
	DialContext:     (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 60 * time.Second}).DialContext,
	ReadBufferSize:  2 << 10,
	WriteBufferSize: 2 << 10,
}}

// guard closes a connection on which nothing comes any more.
func (p *Phone) guard(l *link) *time.Timer {
	var t *time.Timer
	t = time.AfterFunc(time.Hour, func() {
		if time.Since(time.Unix(0, l.heard.Load())) > silence {
			_ = l.socket.CloseNow()
			return
		}
		t.Reset(silence / 3)
	})
	t.Reset(silence / 3)
	return t
}

func (p *Phone) write(ctx context.Context, l *link) {
	for {
		select {
		case <-ctx.Done():
			return
		case body := <-l.send:
			// A frame that has begun is finished: if ctx ended it, the socket would be closed
			// and leave could say nothing.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeWait)
			err := l.socket.Write(ctx, websocket.MessageText, body)
			cancel()
			if err != nil {
				_ = l.socket.CloseNow() // the reader reports it
				return
			}
		}
	}
}

func (p *Phone) read(l *link) error {
	hello := time.AfterFunc(helloWait, func() {
		p.mu.Lock()
		ready := l.ready
		p.mu.Unlock()
		if !ready {
			_ = l.socket.CloseNow()
		}
	})
	defer hello.Stop()
	for {
		_, body, err := l.socket.Read(context.Background()) // ends when the socket is closed
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		now := time.Now()
		l.heard.Store(now.UnixNano())
		var f app.Frame
		if err := json.Unmarshal(body, &f); err != nil {
			p.w.problem("a frame is not JSON")
			continue
		}
		p.receive(l, f, now)
	}
}

// enqueue needs mu, which keeps the frames in order. It never waits: a phone
// whose connection takes nothing is cut off.
func (p *Phone) enqueue(l *link, kind, id string, data any) {
	f := app.Frame{Type: kind, ID: id}
	if data != nil {
		raw, err := json.Marshal(data)
		if err != nil {
			p.w.problem("a frame cannot be written as JSON")
			return
		}
		f.Data = raw
	}
	body, err := json.Marshal(f)
	if err != nil {
		p.w.problem("a frame cannot be written as JSON")
		return
	}
	select {
	case l.send <- body:
	default:
		p.w.Stats.Count(time.Now(), "send_queue_full", 1)
		go func() { _ = l.socket.CloseNow() }()
	}
}

// Tell sends a frame without an answer. It is false if there is no connection.
func (p *Phone) Tell(kind string, data any) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.link == nil || !p.link.ready {
		return false
	}
	p.enqueue(p.link, kind, "", data)
	return true
}

// Request sends a frame and waits for its answer. An "error" frame comes back
// as *app.FrameError.
func (p *Phone) Request(ctx context.Context, kind string, data any) (app.Frame, error) {
	id := uuid.NewString()
	answer := make(chan app.Frame, 1)
	p.mu.Lock()
	l := p.link
	if l == nil || !l.ready {
		p.mu.Unlock()
		return app.Frame{}, ErrOffline
	}
	l.answers[id] = answer
	p.enqueue(l, kind, id, data)
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		p.mu.Lock()
		delete(l.answers, id)
		p.mu.Unlock()
		return app.Frame{}, fmt.Errorf("%s: %w", kind, ctx.Err())
	case f, ok := <-answer:
		if !ok {
			return app.Frame{}, ErrOffline
		}
		if f.Type == "error" {
			e := &app.FrameError{}
			_ = json.Unmarshal(f.Data, e)
			return f, e
		}
		return f, nil
	}
}

// Do sends an HTTP request as this user, with a token that is still good.
func (p *Phone) Do(ctx context.Context, method, path string, body, out any) error {
	return p.do(ctx, method, path, "", body, out)
}

// DoOnce is Do for the requests that need a key, so that a repeated one changes
// nothing.
func (p *Phone) DoOnce(ctx context.Context, method, path string, key uuid.UUID, body, out any) error {
	return p.do(ctx, method, path, key.String(), body, out)
}

func (p *Phone) do(ctx context.Context, method, path, key string, body, out any) error {
	if err := p.renew(ctx, false); err != nil {
		return err
	}
	p.mu.Lock()
	token := p.session.access
	p.mu.Unlock()
	return p.w.Backend.callWith(ctx, int(p.User), method, path, token, body, out, key)
}

const renewTries = 4

// unclear reports whether a request can have worked although it has failed.
func unclear(err error) bool {
	status, _ := app.Status(err)
	return err != nil && (status == 0 || status >= http.StatusInternalServerError)
}

// renew gets new tokens if the old ones end soon, or always with force.
func (p *Phone) renew(ctx context.Context, force bool) error {
	p.mu.Lock()
	old := *p.session
	p.mu.Unlock()
	if !force && time.Until(old.expires) > 30*time.Second {
		return nil
	}
	p.renewing.Lock()
	defer p.renewing.Unlock()
	p.mu.Lock()
	now := *p.session
	p.mu.Unlock()
	if now.Refresh != old.Refresh { // somebody else has just done it
		return nil
	}
	began := time.Now()
	// Not cut off when the app is closed: the backend may have made the new
	// tokens already. The old one would then look stolen the next time.
	next, err := p.w.Backend.renew(context.WithoutCancel(ctx), &old)
	for try := 1; try < renewTries && unclear(err); try++ { // the server takes the old one for only a minute more
		p.unsure = true
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(try) * time.Second):
		}
		next, err = p.w.Backend.renew(context.WithoutCancel(ctx), &old)
	}
	if err != nil {
		p.w.Stats.Count(began, "refresh_failed", 1)
		switch _, code := app.Status(err); {
		case code == "session_ended" && p.unsure:
			return errLost
		case code == "session_ended":
			return errEnded
		}
		return err
	}
	p.unsure = false
	p.w.Stats.Time(Refresh, began, time.Now())
	p.mu.Lock()
	p.session = next
	p.mu.Unlock()
	return nil
}

// keepLogin gets a new token before the old one ends, and tells the server on the
// open connection.
func (p *Phone) keepLogin(ctx context.Context) {
	for {
		p.mu.Lock()
		wait := time.Until(p.session.expires) - renewBefore + rand.N(time.Minute)
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-time.After(max(wait, time.Second+rand.N(2*time.Second))):
		}
		if p.renew(ctx, true) != nil {
			continue // again and again, until the server closes with 4401
		}
		p.mu.Lock()
		token := string(p.session.access)
		p.mu.Unlock()
		ask, cancel := context.WithTimeout(ctx, requestWait)
		_, err := p.Request(ask, "auth.refresh", map[string]any{"access_token": token})
		cancel()
		if err != nil && ctx.Err() == nil {
			p.w.Stats.Count(time.Now(), "auth_refresh_failed", 1)
		}
	}
}
