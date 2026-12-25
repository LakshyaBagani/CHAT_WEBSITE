package call_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/calltest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/turn"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

const (
	ringFor    = 45 * time.Second
	turnSecret = "turn-7f3k-not-for-logs"
	roomToken  = "token-9x2-not-for-logs"
	offerText  = "offer-4q8-not-for-logs"
)

var errDown = errors.New("is down")

// world has one or more servers of the service with one store, and stands in
// for all neighbours. Everyone has one phone, named after its user, and is
// active and connected unless the test says otherwise.
type world struct {
	*testing.T
	*call.Service
	store   *calltest.Store
	clock   *testkit.Clock
	metrics *prometheus.Registry

	mu        sync.Mutex
	names     map[string]string // ids to the names used in the test
	devices   map[call.UserID][]call.Device
	offline   map[call.DeviceID]bool
	blocks    map[[2]call.UserID]bool
	gone      map[call.UserID]bool
	members   map[call.GroupID]map[call.UserID]bool
	stale     map[call.GroupID]call.GroupACL // what the copy says, if it is old
	happened  []string
	missed    map[string]int // how often each missed call was written
	chatDown  bool
	roomsDown bool
	rooms     map[call.ID][]call.Participant
	beforeSay func(what string) // runs before an event goes out
	afterLook func()            // runs once, after a look into a room
}

func newWorld(t *testing.T) *world {
	w := &world{T: t, store: calltest.NewStore(), clock: testkit.NewClock(time.Now()), metrics: prometheus.NewRegistry(),
		names: map[string]string{}, devices: map[call.UserID][]call.Device{}, offline: map[call.DeviceID]bool{},
		blocks: map[[2]call.UserID]bool{}, gone: map[call.UserID]bool{}, members: map[call.GroupID]map[call.UserID]bool{},
		stale: map[call.GroupID]call.GroupACL{}, missed: map[string]int{}, rooms: map[call.ID][]call.Participant{}}
	var logs bytes.Buffer
	var logsMu sync.Mutex
	log := logging.New(writer(func(p []byte) (int, error) {
		logsMu.Lock()
		defer logsMu.Unlock()
		return logs.Write(p)
	}), logging.Options{Level: slog.LevelDebug})
	w.Service = w.newServer(w.metrics, log)
	t.Cleanup(func() {
		w.Wait()
		credential := w.relay().Access(call.UserID{}, time.Now()).Credential.Reveal()
		for _, secret := range []string{turnSecret, roomToken, offerText, credential} {
			if strings.Contains(logs.String(), secret) {
				t.Errorf("the logs show %q", secret)
			}
		}
	})
	return w
}

type writer func([]byte) (int, error)

func (w writer) Write(p []byte) (int, error) { return w(p) }

func (w *world) relay() *turn.Relay {
	return turn.New([]string{"turn:localhost:13478"}, logging.NewSecret(turnSecret))
}

func (w *world) newServer(reg prometheus.Registerer, log *slog.Logger) *call.Service {
	return call.NewService(call.Deps{Store: w.store, ACLs: (*copies)(w), People: (*owners)(w), Groups: (*owners)(w), Sender: (*sender)(w),
		Pusher: (*pusher)(w), Missed: (*chat)(w), Rooms: (*rooms)(w), Relay: w.relay()},
		call.Limits{RingFor: ringFor, MaxPeople: 32, MaxRingMembers: 32}, w.clock.Now, call.NewMetrics(reg), log)
}

func (w *world) user(name string) call.Device {
	d := calltest.NewDevice(calltest.NewUser())
	w.mu.Lock()
	defer w.mu.Unlock()
	w.names[d.User.String()], w.names[d.ID.String()] = name, name
	w.devices[d.User] = []call.Device{d}
	return d
}

// web gives the user a website, which is not a phone.
func (w *world) web(u call.Device, name string) call.Device {
	d := calltest.NewDevice(u.User)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.names[d.ID.String()] = name
	w.devices[d.User] = append(w.devices[d.User], d)
	return d
}

func (w *world) group(ds ...call.Device) call.Chat {
	g := calltest.NewGroup()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.members[g] = map[call.UserID]bool{}
	for _, d := range ds {
		w.members[g][d.User] = true
	}
	return call.Chat{Kind: call.Group, Group: g}
}

func (w *world) set(f func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f()
}

// note adds an event about a user.
func (w *world) note(u call.UserID, format string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.happened = append(w.happened, fmt.Sprintf(format, w.names[u.String()]))
}

// want waits for the background work and compares what happened since the last
// time, in any order.
func (w *world) want(events ...string) {
	w.Helper()
	w.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	slices.Sort(events)
	slices.Sort(w.happened)
	if !slices.Equal(w.happened, events) {
		w.Errorf("happened:\n  %s\nwant:\n  %s", strings.Join(w.happened, "\n  "), strings.Join(events, "\n  "))
	}
	w.happened = nil
}

func (w *world) wantMissed(id call.ID, ds ...call.Device) {
	w.Helper()
	w.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	got, want := []string{}, []string{}
	for key := range w.missed {
		if user, ok := strings.CutPrefix(key, id.String()+" "); ok {
			got = append(got, w.names[user])
		}
	}
	for _, d := range ds {
		want = append(want, w.names[d.User.String()])
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		w.Errorf("missed calls for %v, want %v", got, want)
	}
}

func (w *world) state(id call.ID) call.State {
	w.Helper()
	w.Wait()
	c, err := w.store.Load(w.Context(), id)
	if err != nil {
		w.Fatal(err)
	}
	return c.State
}

func (w *world) after(d time.Duration) {
	w.Helper()
	w.clock.Advance(d)
	if err := w.Tick(w.Context()); err != nil {
		w.Fatal(err)
	}
	w.Wait()
}

func (w *world) start(caller call.Device, chat call.Chat) call.ID {
	w.Helper()
	id := calltest.NewCall()
	if got := w.startAs(caller, id, chat); got.Result != call.OK || got.Call != id || got.Access == nil {
		w.Fatalf("start: %+v", got)
	}
	w.Wait() // everybody rings before something else happens
	return id
}

func (w *world) startAs(caller call.Device, id call.ID, chat call.Chat) call.Started {
	w.Helper()
	got, err := w.Start(w.Context(), caller, id, chat, true)
	if err != nil {
		w.Fatal(err)
	}
	return got
}

func (w *world) accept(who call.Device, id call.ID, want call.Result) call.Joined {
	w.Helper()
	got, err := w.Accept(w.Context(), who, id)
	if err != nil || got.Result != want || (got.Access != nil) != (want == call.OK) {
		w.Fatalf("accept: %+v, %v, want result %v", got, err, want)
	}
	return got
}

func (w *world) join(who call.Device, id call.ID, want call.Result) {
	w.Helper()
	got, err := w.Join(w.Context(), who, id)
	if err != nil || got.Result != want || (got.Access != nil) != (want == call.OK) {
		w.Fatalf("join: %+v, %v, want result %v", got, err, want)
	}
}

func (w *world) ok(err error) {
	w.Helper()
	if err != nil {
		w.Fatal(err)
	}
}

// enters is a person who arrives in the room, with the event about it.
func (w *world) enters(d call.Device, id call.ID) call.Participant {
	w.Helper()
	w.clock.Advance(time.Millisecond)
	v := call.Participant{User: d.User, Session: "PA_" + d.ID.String() + w.clock.Now().String(), Joined: w.clock.Now()}
	w.set(func() {
		w.rooms[id] = append(slices.DeleteFunc(w.rooms[id], func(p call.Participant) bool { return p.User == v.User }), v)
	})
	w.ok(w.ParticipantJoined(w.Context(), id, v))
	return v
}

func direct(d call.Device) call.Chat { return call.Chat{Kind: call.Direct, Person: d.User} }

type copies world

func (w *copies) Users(_ context.Context, qs []call.UserQuery) ([]call.UserACL, error) {
	acls := make([]call.UserACL, len(qs))
	for i, q := range qs {
		acls[i], _ = (*owners)(w).LoadUser(context.Background(), q)
	}
	return acls, nil
}

func (w *copies) Group(_ context.Context, g call.GroupID, _ ...call.UserID) (call.GroupACL, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stale[g], nil // usually not known
}

type owners world

func (w *owners) LoadUser(_ context.Context, q call.UserQuery) (call.UserACL, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return call.UserACL{Known: true, Active: !w.gone[q.User] && w.devices[q.User] != nil, Blocked: w.blocks[[2]call.UserID{q.User, q.Other}]}, nil
}

func (w *owners) Phones(_ context.Context, u call.UserID) ([]call.DeviceID, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return []call.DeviceID{w.devices[u][0].ID}, nil
}

func (w *owners) LoadGroup(_ context.Context, g call.GroupID) (call.GroupACL, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	acl := call.GroupACL{Known: true, Version: 5, Members: map[call.UserID]bool{}}
	for u := range w.members[g] {
		acl.Members[u] = true
	}
	return acl, nil
}

type sender world

func (w *sender) SendOnce(ctx context.Context, to []call.Target, e *connectionv1.ServerEvent) ([]call.Device, error) {
	return w.Send(ctx, to, e)
}

func (w *sender) Send(_ context.Context, to []call.Target, e *connectionv1.ServerEvent) (reached []call.Device, err error) {
	if len(to) > call.MaxTargets {
		return nil, errors.New("too many targets")
	}
	var what string
	switch e := e.GetEvent().(type) {
	case *connectionv1.ServerEvent_CallIncoming:
		what = "incoming"
	case *connectionv1.ServerEvent_CallRinging:
		what = "ringing"
	case *connectionv1.ServerEvent_CallAccepted:
		what = "accepted"
	case *connectionv1.ServerEvent_CallSignal:
		what = "signal"
	case *connectionv1.ServerEvent_CallStopped:
		what = "stopped " + strings.ToLower(strings.TrimPrefix(e.CallStopped.GetReason().String(), "CALL_STOP_REASON_"))
	case *connectionv1.ServerEvent_CallAvailable:
		what = fmt.Sprintf("available %v", e.CallAvailable.GetActive())
	}
	w.mu.Lock()
	hook := w.beforeSay
	w.mu.Unlock()
	if hook != nil {
		hook(what)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, target := range to {
		for _, d := range w.devices[target.User] {
			if target.Device != (call.DeviceID{}) && d.ID != target.Device || d.ID == target.Except || w.offline[d.ID] {
				continue
			}
			reached = append(reached, d)
			w.happened = append(w.happened, w.names[d.ID.String()]+": "+what)
		}
	}
	return reached, nil
}

type pusher world

func (w *pusher) Ring(_ context.Context, _ call.Call, to []call.UserID) error {
	for _, u := range to {
		(*world)(w).note(u, "push %s: ring")
	}
	return nil
}

func (w *pusher) StopRing(_ context.Context, _ call.Call, to []call.UserID, again bool) error {
	what := "stop"
	if again {
		what = "stop again"
	}
	for _, u := range to {
		(*world)(w).note(u, "push %s: "+what)
	}
	return nil
}

type chat world

func (w *chat) Append(_ context.Context, c call.Call, users []call.UserID) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.chatDown {
		return errDown
	}
	for _, u := range users {
		w.missed[c.ID.String()+" "+u.String()]++
	}
	return nil
}

type rooms world

func (w *rooms) Ensure(_ context.Context, id call.ID, maxPeople int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.roomsDown {
		return errDown
	}
	if maxPeople != 32 {
		return fmt.Errorf("a room for %d", maxPeople)
	}
	if _, there := w.rooms[id]; !there {
		w.rooms[id] = nil
	}
	return nil
}

func (w *rooms) Token(id call.ID, u call.UserID, ttl time.Duration) (call.LiveKit, error) {
	if ttl != 10*time.Minute {
		return call.LiveKit{}, fmt.Errorf("a token for %v", ttl)
	}
	return call.LiveKit{URL: "ws://localhost", Token: logging.NewSecret(roomToken)}, nil
}

func (w *rooms) Remove(_ context.Context, id call.ID, u call.UserID) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.roomsDown {
		return errDown
	}
	w.happened = append(w.happened, "room: without "+w.names[u.String()])
	return nil
}

func (w *rooms) People(_ context.Context, id call.ID) ([]call.Participant, bool, error) {
	defer func() {
		w.mu.Lock()
		hook := w.afterLook
		w.afterLook = nil
		w.mu.Unlock()
		if hook != nil {
			hook()
		}
	}()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.roomsDown {
		return nil, false, errDown
	}
	people, running := w.rooms[id]
	return slices.Clone(people), running, nil
}
