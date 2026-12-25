package presence_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presencetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

const text = connectionv1.TypingKind_TYPING_KIND_TEXT

// acls is the copy in Redis and the owners of it at once.
type acls struct {
	mu      sync.Mutex
	users   map[presence.UserID]presence.UserACL
	groups  map[presence.GroupID]presence.GroupACL
	missing bool  // the copy is empty
	err     error // of the owners
	loads   int
}

func (a *acls) Users(_ context.Context, qs []presence.UserQuery) ([]presence.UserACL, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	got := make([]presence.UserACL, len(qs))
	for i, q := range qs {
		if !a.missing {
			got[i] = a.users[q.User]
			got[i].Blocked = maps.Clone(got[i].Blocked)
		}
	}
	return got, nil
}

func (a *acls) Group(_ context.Context, g presence.GroupID, _ []presence.UserID) (presence.GroupACL, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.missing {
		return presence.GroupACL{}, nil
	}
	return presence.GroupACL{Known: a.groups[g].Known, Members: maps.Clone(a.groups[g].Members)}, nil
}

func (a *acls) LoadUser(_ context.Context, u presence.UserID) (presence.UserACL, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.loads++
	acl := a.users[u]
	acl.Known = true
	return acl, a.err
}

func (a *acls) LoadGroup(_ context.Context, g presence.GroupID) (presence.GroupACL, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.loads++
	return presence.GroupACL{Known: true, Members: a.groups[g].Members}, a.err
}

func (a *acls) block(who, whom presence.UserID, blocked bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.users[who].Blocked[whom] = blocked
}

type sent struct {
	to    presence.Device
	event *connectionv1.ServerEvent
}

// connections remembers what each device got.
type connections struct {
	mu      sync.Mutex
	got     []sent
	calls   int
	running int
	most    int
	send    func(ctx context.Context) error // nil: works at once
}

func (c *connections) Send(ctx context.Context, to []presence.Device, e *connectionv1.ServerEvent) (int, error) {
	c.mu.Lock()
	c.calls++
	c.running++
	c.most = max(c.most, c.running)
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.running--
	}()
	if len(to) == 0 || len(to) > presence.MaxTargets {
		return 0, errors.New("bad number of targets")
	}
	if c.send != nil {
		if err := c.send(ctx); err != nil {
			return 0, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, d := range to {
		c.got = append(c.got, sent{d, e})
	}
	return len(to), nil
}

func (c *connections) take() []sent {
	c.mu.Lock()
	defer c.mu.Unlock()
	got := c.got
	c.got = nil
	return got
}

type world struct {
	*testing.T
	*presence.Service
	store *presencetest.Store
	acls  *acls
	conns *connections
	clock *testkit.Clock
	reg   *prometheus.Registry
	logs  *bytes.Buffer // read it only when nothing runs
}

func newWorld(t *testing.T) *world {
	w := &world{
		T: t, store: presencetest.NewStore(), conns: &connections{}, reg: prometheus.NewRegistry(), logs: &bytes.Buffer{},
		acls:  &acls{users: map[presence.UserID]presence.UserACL{}, groups: map[presence.GroupID]presence.GroupACL{}},
		clock: testkit.NewClock(time.UnixMilli(1766650000000)),
	}
	w.Service = presence.NewService(presence.Deps{Store: w.store, ACLs: w.acls, Owners: w.acls, Sender: w.conns},
		w.clock.Now, 3, presence.NewMetrics(w.reg), slog.New(slog.NewJSONHandler(w.logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	return w
}

// device makes an active user with one device.
func (w *world) device() presence.Device {
	u := presencetest.NewUser()
	w.acls.mu.Lock()
	defer w.acls.mu.Unlock()
	w.acls.users[u] = presence.UserACL{Known: true, Active: true, Blocked: map[presence.UserID]bool{}}
	return presencetest.NewDevice(u)
}

func (w *world) group(members ...presence.Device) presence.GroupID {
	acl := presence.GroupACL{Known: true, Members: map[presence.UserID]bool{}}
	for _, d := range members {
		acl.Members[d.User] = true
	}
	g := presence.GroupID(uuid.New())
	w.acls.groups[g] = acl
	return g
}

func (w *world) app(d presence.Device, c presence.ConnID, open bool) {
	w.Helper()
	if err := w.SetAppState(w.Context(), d, c, open); err != nil {
		w.Error(err)
	}
}

func (w *world) watch(d presence.Device, c presence.Chat, allowed bool) *presence.State {
	w.Helper()
	got, current, err := w.Watch(w.Context(), d, c)
	if err != nil || got != allowed {
		w.Errorf("watch: allowed %v, %v; want %v", got, err, allowed)
	}
	return current
}

func (w *world) refresh(ds ...presence.DeviceState) {
	w.Helper()
	if err := w.Refresh(w.Context(), ds); err != nil {
		w.Error(err)
	}
}

// want checks that exactly these devices got one event each since the last check.
func (w *world) want(e *connectionv1.ServerEvent, to ...presence.Device) {
	w.Helper()
	got := w.conns.take()
	if len(got) != len(to) {
		w.Errorf("%d devices got something, want %d", len(got), len(to))
	}
	for _, s := range got {
		if !slices.Contains(to, s.to) {
			w.Errorf("the wrong device got %v", s.event)
		}
		if !proto.Equal(s.event, e) {
			w.Errorf("got %v, want %v", s.event, e)
		}
	}
}

func (w *world) wantNothing() {
	w.Helper()
	w.want(nil)
}

func (w *world) metric(name, label string) float64 {
	w.Helper()
	families, err := w.reg.Gather()
	if err != nil {
		w.Fatal(err)
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			if f.GetName() == name && m.GetLabel()[0].GetValue() == label {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func online(u presence.UserID) *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Presence{
		Presence: &connectionv1.PresenceUpdate{UserId: u.String(), Online: true}}}
}

func offline(u presence.UserID, seen time.Time) *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Presence{
		Presence: &connectionv1.PresenceUpdate{UserId: u.String(), LastSeenMs: seen.UnixMilli()}}}
}

func typing(u presence.UserID, kind commonv1.ChatKind, chat string) *connectionv1.ServerEvent {
	return &connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Typing{Typing: &connectionv1.TypingUpdate{
		Chat: &commonv1.ChatRef{Kind: kind, Id: chat}, UserId: u.String(), Kind: text}}}
}

func TestOnlyTheOpenChatGetsUpdates(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b, stranger, conn := w.device(), w.device(), w.device(), presencetest.NewConn()
	bWeb := presencetest.NewDevice(b.User)
	w.watch(stranger, presence.DirectWith(b.User), true)
	if s := w.watch(b, presence.DirectWith(a.User), true); s == nil || *s != (presence.State{}) {
		t.Errorf("never seen: %v", s)
	}
	w.app(a, conn, true)
	w.want(online(a.User), b)
	w.app(a, conn, true) // repeated
	w.wantNothing()
	if s := w.watch(bWeb, presence.DirectWith(a.User), true); s == nil || !s.Online {
		t.Errorf("state %v, want online", s)
	}

	// Another chat replaces this one.
	w.watch(b, presence.DirectWith(stranger.User), true)
	w.clock.Advance(time.Second)
	w.app(a, conn, false)
	w.want(offline(a.User, w.clock.Now()), bWeb)
	seen := w.clock.Now()
	w.clock.Advance(time.Second)
	w.app(a, conn, false) // repeated
	w.wantNothing()
	if s := w.watch(b, presence.DirectWith(a.User), true); s == nil || s.Online || !s.LastSeen.Equal(seen) {
		t.Errorf("state %v, want last seen %v", s, seen)
	}
	if err := w.Unwatch(t.Context(), b); err != nil {
		t.Error(err)
	}
	if err := w.Unwatch(t.Context(), bWeb); err != nil {
		t.Error(err)
	}
	w.app(a, conn, true)
	w.wantNothing()
}

func TestSeveralDevices(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	phone, b := w.device(), w.device()
	web, one, two, three := presencetest.NewDevice(phone.User), presencetest.NewConn(), presencetest.NewConn(), presencetest.NewConn()
	w.watch(b, presence.DirectWith(phone.User), true)
	w.app(phone, one, true)
	w.want(online(phone.User), b)
	w.app(web, two, true)
	w.app(phone, one, false)
	w.app(phone, three, true)
	w.app(web, two, false)
	w.app(phone, one, false) // late, from the connection before
	w.wantNothing()
	w.app(phone, three, false)
	w.want(offline(phone.User, w.clock.Now()), b)
}

func TestCrashedConnectionServer(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b, conn := w.device(), w.device(), presencetest.NewConn()
	bState := presence.DeviceState{Device: b, Conn: presencetest.NewConn(), Open: true, Watching: presence.DirectWith(a.User)}
	w.watch(b, bState.Watching, true)
	w.app(a, conn, true)
	w.want(online(a.User), b)
	last := w.clock.Now()
	for range 2 {
		w.clock.Advance(30 * time.Second)
		w.refresh(bState)
		w.want(online(a.User), b)
	}
	w.clock.Advance(30 * time.Second)
	w.refresh(bState)
	w.want(offline(a.User, last), b)
}

func TestBlocks(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		aBlocksB, bBlocksA bool
	}{
		"a blocked b": {true, false}, "b blocked a": {false, true}, "both": {true, true}, "none": {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t)
			a, b, conn := w.device(), w.device(), presencetest.NewConn()
			toA := presence.DirectWith(a.User)
			w.watch(b, toA, true)
			w.watch(a, presence.DirectWith(b.User), true)
			// The block comes while the chats are open.
			w.acls.block(a.User, b.User, tt.aBlocksB)
			w.acls.block(b.User, a.User, tt.bBlocksA)

			// b sees a only if a has not blocked b.
			var seesA []presence.Device
			if !tt.aBlocksB {
				seesA = []presence.Device{b}
			}
			w.app(a, conn, true)
			w.want(online(a.User), seesA...)
			w.refresh(presence.DeviceState{Device: b, Watching: toA})
			w.want(online(a.User), seesA...)
			// The answer does not reveal the block.
			if s := w.watch(b, toA, true); (s == nil) != tt.aBlocksB {
				t.Errorf("current %v", s)
			}
			// Typing goes neither way after a block by either.
			var getsTyping []presence.Device
			if !tt.aBlocksB && !tt.bBlocksA {
				getsTyping = []presence.Device{b}
			}
			w.Typing(t.Context(), a, presence.DirectWith(b.User), text)
			w.want(typing(a.User, commonv1.ChatKind_CHAT_KIND_DIRECT, a.User.String()), getsTyping...)
			w.app(a, conn, false)
			w.want(offline(a.User, w.clock.Now()), seesA...)
		})
	}
}

func TestWhoMayWatch(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.device(), w.device()
	g := w.group(a)
	if s := w.watch(a, presence.InGroup(g), true); s != nil {
		t.Errorf("a group has a state: %v", s)
	}
	w.watch(b, presence.InGroup(g), false)
	w.watch(a, presence.DirectWith(presencetest.NewUser()), false)
	w.watch(a, presence.DirectWith(a.User), false)

	// A refused chat still ends the one before.
	w.watch(b, presence.DirectWith(a.User), true)
	w.watch(b, presence.InGroup(g), false)
	w.app(a, presencetest.NewConn(), true)
	w.wantNothing()

	// Not in the copy: the owner knows. If it does not answer: try again.
	w.acls.missing, w.acls.loads = true, 0
	w.watch(b, presence.DirectWith(a.User), true)
	w.watch(a, presence.InGroup(g), true)
	if w.acls.loads != 3 {
		t.Errorf("%d loads, want 3", w.acls.loads)
	}
	w.acls.err = errors.New("away")
	for _, c := range []presence.Chat{presence.DirectWith(a.User), presence.InGroup(g)} {
		if allowed, _, err := w.Watch(t.Context(), b, c); !errors.Is(err, presence.ErrACLUnknown) || allowed {
			t.Errorf("allowed %v, %v", allowed, err)
		}
	}
	w.app(a, presencetest.NewConn(), false)
	w.Typing(t.Context(), a, presence.DirectWith(b.User), text)
	w.wantNothing()
}

func TestTyping(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b, c, removed := w.device(), w.device(), w.device(), w.device()
	aWeb := presencetest.NewDevice(a.User)
	// Direct: only the other person, and only with this chat open.
	w.watch(b, presence.DirectWith(a.User), true)
	w.watch(c, presence.DirectWith(a.User), true)
	w.Typing(t.Context(), a, presence.DirectWith(b.User), text)
	w.want(typing(a.User, commonv1.ChatKind_CHAT_KIND_DIRECT, a.User.String()), b)
	w.Typing(t.Context(), b, presence.DirectWith(a.User), text)
	w.wantNothing()

	// Group.
	g := w.group(a, b, c, removed)
	for _, d := range []presence.Device{a, aWeb, b, removed} {
		w.watch(d, presence.InGroup(g), true)
	}
	delete(w.acls.groups[g].Members, removed.User)
	w.Typing(t.Context(), a, presence.InGroup(g), text)
	w.want(typing(a.User, commonv1.ChatKind_CHAT_KIND_GROUP, g.String()), b)
	w.Typing(t.Context(), removed, presence.InGroup(g), text)
	w.wantNothing()
	if n := w.metric("presence_updates_total", "typing"); n != 2 {
		t.Errorf("%v typing updates, want 2", n)
	}
}

func TestTypingIsDroppedFirst(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t) // at most 3 at once
		a, b := w.device(), w.device()
		w.watch(b, presence.DirectWith(a.User), true)
		release := make(chan struct{})
		w.conns.send = func(context.Context) error { <-release; return nil }
		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() { w.Typing(t.Context(), a, presence.DirectWith(b.User), text) })
		}
		synctest.Wait()
		w.Typing(t.Context(), a, presence.DirectWith(b.User), text) // returns at once
		if n := w.metric("presence_dropped_total", "busy"); n != 1 {
			t.Errorf("%v dropped, want 1", n)
		}
		wg.Go(func() { w.app(a, presencetest.NewConn(), true) }) // not limited by typing
		synctest.Wait()
		if w.conns.running != 4 {
			t.Errorf("%d sends run, want 4", w.conns.running)
		}
		close(release)
		wg.Wait()
		w.conns.take()
		w.Typing(t.Context(), a, presence.DirectWith(b.User), text)
		w.want(typing(a.User, commonv1.ChatKind_CHAT_KIND_DIRECT, a.User.String()), b)
	})
}

func TestRedisLosesItsData(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b, conn := w.device(), w.device(), presencetest.NewConn()
	aState := presence.DeviceState{Device: a, Conn: conn, Open: true}
	bState := presence.DeviceState{Device: b, Conn: presencetest.NewConn(), Open: true, Watching: presence.DirectWith(a.User)}
	w.watch(b, bState.Watching, true)
	w.app(a, conn, true)
	w.want(online(a.User), b)

	w.store.Empty()
	w.refresh(bState) // the server of a has not refreshed yet
	w.wantNothing()
	w.refresh(aState)
	w.wantNothing()
	w.refresh(bState)
	w.want(online(a.User), b)
	w.app(a, conn, false)
	w.want(offline(a.User, w.clock.Now()), b)

	w.store.Fail(errors.New("away"))
	if err := w.SetAppState(t.Context(), a, conn, true); err == nil {
		t.Error("no error")
	}
	if err := w.Refresh(t.Context(), []presence.DeviceState{aState}); err == nil {
		t.Error("no error")
	}
	w.Typing(t.Context(), a, presence.DirectWith(b.User), text)
	w.wantNothing()
	w.store.Fail(nil)
	w.refresh(aState, bState)
	w.app(a, presencetest.NewConn(), true)
}

func TestConnectionAwayOrSlow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		a, b, conn := w.device(), w.device(), presencetest.NewConn()
		w.watch(b, presence.DirectWith(a.User), true)
		w.conns.send = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		if err := w.SetAppState(ctx, a, conn, true); err != nil || ctx.Err() != nil {
			t.Errorf("%v, %v: a slow neighbour made the call fail", err, ctx.Err())
		}
		w.wantNothing()
		if n := w.metric("presence_dropped_total", "connection"); n != 1 {
			t.Errorf("%v dropped, want 1", n)
		}
		w.conns.send = nil
		w.refresh(presence.DeviceState{Device: b, Watching: presence.DirectWith(a.User)})
		w.want(online(a.User), b)
	})
}

func TestManyWatchers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		a := w.device()
		var all []presence.DeviceState
		for range presence.MaxTargets + 1 {
			all = append(all, presence.DeviceState{Device: w.device(), Watching: presence.DirectWith(a.User)})
		}
		w.refresh(all...)
		w.app(a, presencetest.NewConn(), true)
		if n := len(w.conns.take()); n != len(all) || w.conns.calls != 2 {
			t.Errorf("%d devices in %d calls", n, w.conns.calls)
		}
		// 100 people, each with another one's chat open.
		all = nil
		for range 100 {
			person := w.device()
			w.app(person, presencetest.NewConn(), true)
			all = append(all, presence.DeviceState{Device: w.device(), Watching: presence.DirectWith(person.User)})
		}
		w.conns.send = func(context.Context) error { time.Sleep(time.Millisecond); return nil }
		w.refresh(all...)
		if n := len(w.conns.take()); n != 100 || w.conns.most != 32 {
			t.Errorf("%d devices, %d calls at once; want 100 and 32", n, w.conns.most)
		}
	})
}

func TestDeletedAccount(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.device(), w.device()
	w.watch(b, presence.DirectWith(a.User), true)
	w.app(a, presencetest.NewConn(), true)
	w.want(online(a.User), b)
	w.acls.users[a.User] = presence.UserACL{Known: true}
	for range 2 {
		if err := w.Forget(t.Context(), a.User); err != nil {
			t.Fatal(err)
		}
	}
	w.refresh(presence.DeviceState{Device: b, Watching: presence.DirectWith(a.User)})
	w.want(&connectionv1.ServerEvent{Event: &connectionv1.ServerEvent_Presence{
		Presence: &connectionv1.PresenceUpdate{UserId: a.User.String()}}}, b)
	w.watch(b, presence.DirectWith(a.User), false)
}

func TestLogsNeverShowTyping(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.device(), w.device()
	w.watch(b, presence.DirectWith(a.User), true)
	w.conns.send = func(context.Context) error { return errors.New("away") }
	w.Typing(t.Context(), a, presence.DirectWith(b.User), text)
	if s := w.logs.String(); !strings.Contains(s, "update dropped") || strings.Contains(s, b.User.String()) {
		t.Errorf("logs: %s", s)
	}
}
