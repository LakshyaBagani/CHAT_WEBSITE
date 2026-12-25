//go:build e2e

package e2e

import (
	"encoding/json"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
)

const ringTime = 45 * time.Second

type callAccess struct {
	ICE *struct {
		Servers []struct {
			URLs       []string   `json:"urls"`
			Username   string     `json:"username"`
			Credential app.Secret `json:"credential"`
		} `json:"servers"`
		ExpiresAtMS int64 `json:"expires_at_ms"`
	} `json:"ice"`
	LiveKit *struct {
		URL   string     `json:"url"`
		Token app.Secret `json:"token"`
	} `json:"livekit"`
}

func (a *callAccess) hasICE() bool {
	return a != nil && a.ICE != nil && len(a.ICE.Servers) > 0 && a.ICE.Servers[0].Credential != "" && a.ICE.ExpiresAtMS > time.Now().UnixMilli()
}

type callStarted struct {
	Result      string      `json:"result"`
	CallID      string      `json:"call_id"`
	Access      *callAccess `json:"access"`
	RingUntilMS int64       `json:"ring_until_ms"`
}

type callJoined struct {
	Result string      `json:"result"`
	Access *callAccess `json:"access"`
	Peer   *struct {
		UserID   string `json:"user_id"`
		DeviceID string `json:"device_id"`
	} `json:"peer"`
}

// callEvent has the fields of all call frames that the server sends.
type callEvent struct {
	CallID       string          `json:"call_id"`
	Chat         app.Chat        `json:"chat"`
	CallerID     string          `json:"caller_id"`
	UserID       string          `json:"user_id"`
	DeviceID     string          `json:"device_id"`
	Reason       string          `json:"reason"`
	FromUserID   string          `json:"from_user_id"`
	FromDeviceID string          `json:"from_device_id"`
	Payload      json.RawMessage `json:"payload"`
	GroupID      string          `json:"group_id"`
	Active       bool            `json:"active"`
}

func startCall(t testing.TB, d *app.Device, id string, chat app.Chat) callStarted {
	t.Helper()
	return data[callStarted](t, ask(t, d, "call.start", map[string]any{"call_id": id, "chat": chat, "video": false}))
}

func accept(t testing.TB, d *app.Device, id string) callJoined {
	t.Helper()
	return data[callJoined](t, ask(t, d, "call.accept", map[string]any{"call_id": id}))
}

// callEvents are the frames of one type about one call.
func callEvents(t testing.TB, d *app.Device, kind, id string) []callEvent {
	t.Helper()
	var list []callEvent
	for _, e := range d.Events(kind) {
		if c := data[callEvent](t, e.Frame); c.CallID == id {
			list = append(list, c)
		}
	}
	return list
}

func waitCall(t testing.TB, d *app.Device, kind, id string) callEvent {
	t.Helper()
	eventually(t, kind, func() bool { return len(callEvents(t, d, kind, id)) > 0 })
	return callEvents(t, d, kind, id)[0]
}

func missed(d *app.Device, id string) int {
	n := 0
	for _, m := range d.Log().Missed {
		if m.CallID == id {
			n++
		}
	}
	return n
}

func wantMissed(t testing.TB, d *app.Device, id string, chat app.Chat, caller *person) {
	t.Helper()
	eventually(t, "the missed call in the chat", func() bool { return missed(d, id) == 1 })
	i := slices.IndexFunc(d.Log().Missed, func(m app.MissedCall) bool { return m.CallID == id })
	if m := d.Log().Missed[i]; m.Chat != chat || m.CallerID != caller.UserID || m.StartedAtMS == 0 {
		t.Errorf("the missed call is %+v", m)
	}
}

func TestCallOnTwoDevices(t *testing.T) {
	t.Parallel()
	alice, bob, eve := trio(t)
	web := link(t, bob)
	connect(t, web)
	id := app.NewID()
	started := startCall(t, alice.Device, id, app.Direct(bob.UserID))
	if started.Result != "ok" || started.CallID != id || !started.Access.hasICE() {
		t.Fatalf("the call started with %q, relay access %v", started.Result, started.Access.hasICE())
	}
	if again := startCall(t, alice.Device, id, app.Direct(bob.UserID)); again.Result != "ok" || again.RingUntilMS != started.RingUntilMS {
		t.Errorf("the same call started again: %q", again.Result)
	}
	for _, d := range []*app.Device{bob.Device, web} {
		if in := waitCall(t, d, "call.incoming", id); in.CallerID != alice.UserID || in.Chat != app.Direct(alice.UserID) {
			t.Error("the ringing names the wrong chat or caller")
		}
	}
	check(t, bob.Tell("call.ringing", map[string]any{"call_id": id}))
	if e := waitCall(t, alice.Device, "call.ringing", id); e.UserID != bob.UserID {
		t.Error("the wrong person rings")
	}

	// Both devices answer at once: one wins.
	answers := make(chan callJoined, 2)
	for _, d := range []*app.Device{bob.Device, web} {
		go func() {
			f, err := d.Request(within(t, soon), "call.accept", uuid.NewString(), map[string]any{"call_id": id})
			var joined callJoined
			if err == nil {
				err = json.Unmarshal(f.Data, &joined)
			}
			if err != nil {
				joined.Result = err.Error()
			}
			if joined.Result == "ok" && (joined.Peer == nil || joined.Peer.DeviceID != alice.ID || !joined.Access.hasICE()) {
				joined.Result = "ok without the caller's device or relay access"
			}
			answers <- joined
		}()
	}
	results := []string{(<-answers).Result, (<-answers).Result}
	slices.Sort(results)
	if !slices.Equal(results, []string{"answered_elsewhere", "ok"}) {
		t.Fatalf("two devices answered: %v", results)
	}
	accepted := waitCall(t, alice.Device, "call.accepted", id)
	winner, loser := bob.Device, web
	if accepted.DeviceID == web.ID {
		winner, loser = web, bob.Device
	}
	eventually(t, "the other device to stop ringing", func() bool {
		return slices.ContainsFunc(callEvents(t, loser, "call.stopped", id), func(e callEvent) bool { return e.Reason == "answered_elsewhere" })
	})

	// Offer and answer; nobody else can take part.
	signal := func(d *app.Device, payload string) error {
		_, err := d.Request(within(t, soon), "call.signal", uuid.NewString(), map[string]any{"call_id": id, "payload": json.RawMessage(payload)})
		return err
	}
	check(t, signal(alice.Device, `{"sdp":"offer"}`))
	if e := waitCall(t, winner, "call.signal", id); string(e.Payload) != `{"sdp":"offer"}` || e.FromDeviceID != alice.ID {
		t.Error("the offer arrived wrong")
	}
	check(t, signal(winner, `{"sdp":"answer"}`))
	if e := waitCall(t, alice.Device, "call.signal", id); string(e.Payload) != `{"sdp":"answer"}` || e.FromUserID != bob.UserID {
		t.Error("the answer arrived wrong")
	}
	for name, d := range map[string]*app.Device{"the other device": loser, "a stranger": eve.Device} {
		if signal(d, `{"sdp":"evil"}`) == nil {
			t.Errorf("%s can send signals", name)
		}
	}
	if f, err := eve.Request(within(t, soon), "call.accept", uuid.NewString(), map[string]any{"call_id": id}); err == nil && data[callJoined](t, f).Result == "ok" {
		t.Error("a stranger can answer the call")
	}
	if status, _ := app.Status(try(t, eve.Device, "GET", "/v1/calls/"+id+"/access", nil)); status != http.StatusForbidden && status != http.StatusNotFound {
		t.Errorf("a stranger asks for relay access: status %d", status)
	}
	do(t, alice.Device, "GET", "/v1/calls/"+id+"/access", nil, nil)

	ask(t, winner, "call.hangup", map[string]any{"call_id": id})
	if e := waitCall(t, alice.Device, "call.stopped", id); e.Reason != "ended" {
		t.Errorf("the call stopped with %q", e.Reason)
	}
	barrier(t, eve, bob.Device)
	if missed(bob.Device, id) != 0 {
		t.Error("an answered call is a missed one")
	}
}

func TestCallDeclinedBusyAndCancelled(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	toBob, toAlice := app.Direct(bob.UserID), app.Direct(alice.UserID)
	ring := func() string {
		id := app.NewID()
		if r := startCall(t, alice.Device, id, toBob).Result; r != "ok" {
			t.Fatalf("the call started with %q", r)
		}
		waitCall(t, bob.Device, "call.incoming", id)
		return id
	}
	declined := ring()
	ask(t, bob.Device, "call.decline", map[string]any{"call_id": declined, "busy": false})
	if e := waitCall(t, alice.Device, "call.stopped", declined); e.Reason != "declined" {
		t.Errorf("a declined call stopped with %q", e.Reason)
	}
	busy := ring()
	ask(t, bob.Device, "call.decline", map[string]any{"call_id": busy, "busy": true})
	if e := waitCall(t, alice.Device, "call.stopped", busy); e.Reason != "busy" {
		t.Errorf("a busy call stopped with %q", e.Reason)
	}
	wantMissed(t, bob.Device, busy, toAlice, alice)
	cancelled := ring()
	ask(t, alice.Device, "call.hangup", map[string]any{"call_id": cancelled})
	if e := waitCall(t, bob.Device, "call.stopped", cancelled); e.Reason != "cancelled" {
		t.Errorf("a cancelled call stopped with %q", e.Reason)
	}
	wantMissed(t, bob.Device, cancelled, toAlice, alice)
	if missed(bob.Device, declined) != 0 {
		t.Error("a declined call is a missed one")
	}
	if len(alice.Log().Missed) != 0 {
		t.Error("the caller has a missed call")
	}
}

// Nobody answers. The callee's phone is off and rings through a push. A blocked
// caller sees the same, but nothing rings.
func TestMissedAndBlockedCall(t *testing.T) {
	alice, bob, carol := trio(t) // before the others, because this test takes long
	eve := people(t, 1)[0]
	t.Parallel()
	token, carolToken := withPush(t, bob, false), withPush(t, carol, false)
	bob.Close()
	block(t, carol.Device, eve)

	id, blocked := app.NewID(), app.NewID()
	begin := time.Now()
	if r := startCall(t, alice.Device, id, app.Direct(bob.UserID)).Result; r != "ok" {
		t.Fatalf("the call started with %q", r)
	}
	if r := startCall(t, eve.Device, blocked, app.Direct(carol.UserID)).Result; r != "ok" {
		t.Errorf("a blocked caller learns about it: %q", r)
	}
	if r := startCall(t, carol.Device, app.NewID(), app.Direct(eve.UserID)).Result; r != "not_allowed" {
		t.Errorf("a call to someone you have blocked: %q", r)
	}
	eventually(t, "the push that rings", func() bool { return len(pushed(token, "ring", id)) == 1 })

	limit := ringTime + soon
	for d, call := range map[*app.Device]string{alice.Device: id, eve.Device: blocked} {
		eventuallyIn(t, limit, "the end of the ringing", func() bool { return len(callEvents(t, d, "call.stopped", call)) > 0 })
		if e := waitCall(t, d, "call.stopped", call); e.Reason != "no_answer" {
			t.Errorf("the call stopped with %q", e.Reason)
		}
	}
	if took := time.Since(begin); took < ringTime-2*time.Second {
		t.Errorf("the call rang only %v", took)
	}
	eventually(t, "the push that stops the ringing", func() bool { return len(pushed(token, "stop_ring", id)) > 0 })
	eventually(t, "the push about the missed call", func() bool { return len(pushed(token, "missed_call", id)) == 1 })
	connect(t, bob.Device)
	wantMissed(t, bob.Device, id, app.Direct(alice.UserID), alice)

	barrier(t, alice, carol.Device)
	if len(carol.Events("call.incoming"))+missed(carol.Device, blocked)+len(pushed(carolToken, "ring", blocked)) != 0 {
		t.Error("a call of someone who is blocked reached Carol")
	}
}

func TestGroupCall(t *testing.T) {
	alice, bob, carol := trio(t) // before the others, because this test takes long
	eve := people(t, 1)[0]
	t.Parallel()
	g := newGroup(t, alice, bob, carol)
	id := app.NewID()
	started := startCall(t, alice.Device, id, g.chat())
	if started.Result != "ok" || started.Access == nil || started.Access.LiveKit == nil {
		t.Fatalf("the group call started with %q", started.Result)
	}
	for _, p := range []*person{bob, carol} {
		if in := waitCall(t, p.Device, "call.incoming", id); in.Chat != g.chat() || in.CallerID != alice.UserID {
			t.Error("the ringing names the wrong group or caller")
		}
	}
	other := startCall(t, bob.Device, app.NewID(), g.chat())
	if other.Result != "already_running" || other.CallID != id {
		t.Errorf("a second call in the group: %q", other.Result)
	}
	if r := startCall(t, eve.Device, app.NewID(), g.chat()).Result; r != "not_allowed" {
		t.Errorf("a stranger calls the group: %q", r)
	}
	if f, err := eve.Request(within(t, soon), "call.join", uuid.NewString(), map[string]any{"call_id": id}); err == nil && data[callJoined](t, f).Result == "ok" {
		t.Error("a stranger joins the call")
	}

	enter := func(a *callAccess) (*lksdk.Room, <-chan struct{}) {
		t.Helper()
		out := make(chan struct{})
		room, err := lksdk.ConnectToRoomWithToken(a.LiveKit.URL, string(a.LiveKit.Token), &lksdk.RoomCallback{OnDisconnected: func() { close(out) }})
		if err != nil {
			t.Fatal("cannot enter the room")
		}
		t.Cleanup(room.Disconnect)
		return room, out
	}
	aliceRoom, _ := enter(started.Access)
	joined := accept(t, bob.Device, id)
	if joined.Result != "ok" || joined.Access == nil || joined.Access.LiveKit == nil {
		t.Fatalf("Bob joined with %q", joined.Result)
	}
	_, bobOut := enter(joined.Access)
	eventually(t, "both in the room", func() bool { return len(aliceRoom.GetRemoteParticipants()) == 1 })
	type active struct {
		Call *struct {
			CallID       string          `json:"call_id"`
			Participants json.RawMessage `json:"participants"`
		} `json:"call"`
	}
	eventually(t, "the running call", func() bool {
		var now active
		do(t, carol.Device, "GET", "/v1/calls/active?group_id="+g.GroupID, nil, &now)
		var in []json.RawMessage
		return now.Call != nil && now.Call.CallID == id && json.Unmarshal(now.Call.Participants, &in) == nil && len(in) == 2
	})

	// Someone who is removed from the group is taken out of the room.
	removeMember(t, alice, g, bob)
	select {
	case <-bobOut:
	case <-within(t, soon).Done():
		t.Error("a removed member stays in the call")
	}
	if f, err := bob.Request(within(t, soon), "call.join", uuid.NewString(), map[string]any{"call_id": id}); err == nil && data[callJoined](t, f).Result == "ok" {
		t.Error("a removed member joins again")
	}

	// Carol never answers.
	eventuallyIn(t, ringTime+soon, "Carol's missed call", func() bool { return missed(carol.Device, id) == 1 })
	aliceRoom.Disconnect()
	eventuallyIn(t, slow, "the end of the call", func() bool {
		var now active
		do(t, carol.Device, "GET", "/v1/calls/active?group_id="+g.GroupID, nil, &now)
		return now.Call == nil
	})
}
