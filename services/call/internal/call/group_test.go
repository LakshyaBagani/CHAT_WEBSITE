package call_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/calltest"
)

func TestGroupCall(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b, c, d := w.user("a"), w.user("b"), w.user("c"), w.user("d")
	bWeb := w.web(b, "b web")
	g := w.group(a, b, c, d)
	id := w.start(a, g)
	w.want("b: incoming", "b web: incoming", "c: incoming", "d: incoming")
	w.enters(a, id)
	if w.state(id) != call.Ringing {
		t.Error("the caller alone does not answer the call")
	}
	if got := w.startAs(b, calltest.NewCall(), g); got.Result != call.AlreadyRunning || got.Call != id {
		t.Errorf("a second call: %+v", got)
	}

	w.accept(b, id, call.OK)
	w.want("b web: stopped answered_elsewhere", "push b: stop")
	w.accept(bWeb, id, call.AnsweredElsewhere)
	w.accept(b, id, call.OK) // again: the first answer was lost
	w.want("b web: stopped answered_elsewhere", "push b: stop")
	first := w.enters(b, id)
	w.ok(w.Decline(t.Context(), c, id, false))
	w.want("c: stopped declined", "push c: stop")

	w.after(ringFor)
	w.want("d: stopped no_answer", "push d: stop")
	w.wantMissed(id, d)
	if w.state(id) != call.Running {
		t.Fatal("the call has stopped")
	}
	w.after(time.Minute)
	w.wantMissed(id, d)

	// d comes later, and b goes on with the website.
	w.join(d, id, call.OK)
	w.enters(d, id)
	w.join(bWeb, id, call.OK)
	w.enters(bWeb, id)
	w.ok(w.ParticipantLeft(t.Context(), id, first))
	w.ok(w.Hangup(t.Context(), b, id)) // the old device is late as well
	w.want()
	active, err := w.Active(t.Context(), c.User, g.Group)
	if err != nil || active == nil || active.Call != id || active.Caller != a.User || len(active.Participants) != 3 {
		t.Errorf("active: %+v, %v", active, err)
	}
	if _, err := w.Renew(t.Context(), b, id); !errors.Is(err, call.ErrNotFound) {
		t.Errorf("renew by the old device: %v", err)
	}
	if access, err := w.Renew(t.Context(), bWeb, id); err != nil || access.LiveKit == nil {
		t.Errorf("renew: %v", err)
	}

	w.ok(w.Hangup(t.Context(), a, id))
	w.want("room: without a")
	if w.state(id) != call.Running {
		t.Error("the call ended with its caller")
	}
	w.set(func() { delete(w.rooms, id) })
	w.ok(w.RoomFinished(t.Context(), id))
	w.want("a: available false", "b: available false", "b web: available false", "c: available false", "d: available false",
		"room: without b", "room: without d")
	w.ok(w.RoomFinished(t.Context(), id))
	w.want()
	w.join(c, id, call.Ended)
	if active, err := w.Active(t.Context(), c.User, g.Group); active != nil || err != nil {
		t.Errorf("active after the end: %+v, %v", active, err)
	}
	w.wantMissed(id, d)
	w.start(b, g)
}

func TestGroupCallThatNobodyJoins(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		stop   func(w *world, a call.Device, id call.ID)
		reason string
	}{
		"no answer": {func(w *world, _ call.Device, _ call.ID) { w.after(ringFor) }, "no_answer"},
		"cancelled": {func(w *world, a call.Device, id call.ID) { w.ok(w.Hangup(w.Context(), a, id)) }, "cancelled"},
		"cancelled after leaving the room": {func(w *world, a call.Device, id call.ID) {
			v := w.enters(a, id)
			w.ok(w.ParticipantLeft(w.Context(), id, v))
			w.ok(w.Hangup(w.Context(), a, id))
		}, "cancelled"},
		"room lost": {func(w *world, _ call.Device, id call.ID) {
			w.set(func() { delete(w.rooms, id) })
			w.ok(w.RoomFinished(w.Context(), id))
		}, "ended"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t)
			a, b, busy := w.user("a"), w.user("b"), w.user("busy")
			id := w.start(a, w.group(a, b, busy))
			w.enters(a, id)
			w.ok(w.Decline(t.Context(), busy, id, true))
			w.want("b: incoming", "busy: incoming", "busy: stopped busy", "push busy: stop")
			tt.stop(w, a, id)
			want := []string{"b: stopped " + tt.reason, "busy: stopped " + tt.reason, "push b: stop", "push busy: stop",
				"a: available false", "b: available false", "busy: available false", "room: without a"}
			if tt.reason == "no_answer" {
				want = append(want, "a: stopped no_answer")
			}
			w.want(want...)
			w.wantMissed(id, b, busy)
			if s := w.state(id); s != call.Over {
				t.Errorf("state %s", s)
			}
		})
	}
}

func TestSizeOfAGroupCall(t *testing.T) {
	t.Parallel()
	for _, members := range []int{32, 33} {
		t.Run(fmt.Sprint(members, " members"), func(t *testing.T) {
			t.Parallel()
			w := newWorld(t)
			people := make([]call.Device, members)
			var ring, show []string
			for i := range people {
				name := fmt.Sprint("p", i)
				people[i] = w.user(name)
				if i > 0 {
					ring, show = append(ring, name+": incoming"), append(show, name+": available true")
				}
			}
			started := w.startAs(people[0], calltest.NewCall(), w.group(people...))
			id := started.Call
			if members <= 32 {
				w.want(ring...)
			} else {
				w.want(show...)
				if !started.RingUntil.IsZero() || w.state(id) != call.Running {
					t.Errorf("started %+v", started)
				}
			}
			for _, d := range people[:min(members, 32)] {
				w.join(d, id, call.OK)
				w.enters(d, id)
			}
			if members > 32 {
				w.join(people[32], id, call.Full)
				w.join(people[5], id, call.OK) // somebody who is in may come back
				w.ok(w.Hangup(t.Context(), people[7], id))
				w.join(people[32], id, call.OK)
			}
			w.after(ringFor)
			w.wantMissed(id)
		})
	}
}

func TestOnlyMembersTakePart(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b, stranger := w.user("a"), w.user("b"), w.user("stranger")
	g := w.group(a, b)
	if got := w.startAs(stranger, calltest.NewCall(), g); got.Result != call.NotAllowed {
		t.Errorf("start: %+v", got)
	}
	id := w.start(a, g)
	w.accept(stranger, id, call.NotAllowed)
	w.join(stranger, id, call.NotAllowed)
	if _, err := w.Active(t.Context(), stranger.User, g.Group); !errors.Is(err, call.ErrNotAllowed) {
		t.Errorf("active: %v", err)
	}
	for _, err := range []error{w.Hangup(t.Context(), stranger, id), w.Decline(t.Context(), stranger, id, false)} {
		if !errors.Is(err, call.ErrNotAllowed) {
			t.Errorf("error %v", err)
		}
	}
	direct := w.start(a, direct(b))
	w.join(b, direct, call.NotAllowed)
}

func TestMemberRemoved(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b, c, back := w.user("a"), w.user("b"), w.user("c"), w.user("back")
	g := w.group(a, b, c, back)
	id := w.start(a, g)
	w.accept(b, id, call.OK)
	inside := w.enters(b, id)
	w.Wait()
	w.set(func() {
		w.happened = nil
		// The copy in Redis is older than the event, and back is a member again.
		w.stale[g.Group] = call.GroupACL{Known: true, Version: 4, Members: map[call.UserID]bool{a.User: true, b.User: true, c.User: true}}
		delete(w.members[g.Group], b.User)
		delete(w.members[g.Group], c.User)
	})
	for range 2 {
		w.ok(w.MembersRemoved(t.Context(), g.Group, 5, []call.UserID{b.User, c.User, back.User}))
	}
	w.want("room: without b", "room: without c", "c: stopped ended", "push c: stop", "room: without b", "room: without c")
	w.set(func() { delete(w.stale, g.Group) })

	// They still have a token, which is valid for some minutes.
	w.enters(b, id)
	w.want("room: without b")
	w.ok(w.ParticipantLeft(t.Context(), id, inside))
	w.join(b, id, call.NotAllowed)
	w.after(ringFor)
	w.wantMissed(id, back)

	w.set(func() { w.members[g.Group], w.roomsDown = nil, true })
	if err := w.MembersRemoved(t.Context(), g.Group, 5, nil); !errors.Is(err, errDown) {
		t.Errorf("the media server is down: %v", err)
	}
	w.ok(w.MembersRemoved(t.Context(), calltest.NewGroup(), 1, []call.UserID{a.User}))
}

// The media server is lost, or its last message is.
func TestRoomIsGone(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	g := w.group(a, b)
	id := w.start(a, g)
	w.enters(a, id)
	w.accept(b, id, call.OK)
	w.enters(b, id)
	w.after(ringFor)
	lose := func() { w.set(func() { delete(w.rooms, id) }) }

	w.set(func() { w.roomsDown = true })
	for range 3 {
		w.after(time.Minute)
	}
	w.set(func() { w.roomsDown = false })
	lose()
	w.after(time.Minute)
	w.join(a, id, call.OK) // makes the room again
	w.enters(a, id)
	w.ok(w.RoomFinished(t.Context(), id)) // late, about the old room
	w.after(time.Minute)
	if s := w.state(id); s != call.Running {
		t.Fatalf("state %s", s)
	}
	if active, err := w.Active(t.Context(), a.User, g.Group); err != nil || len(active.Participants) != 1 {
		t.Errorf("b did not come back: %+v, %v", active, err)
	}

	lose()
	w.after(time.Minute)
	if s := w.state(id); s != call.Running {
		t.Fatalf("no time to come back: %s", s)
	}
	w.after(time.Minute)
	if s := w.state(id); s != call.Over {
		t.Errorf("state %s", s)
	}
}

// Somebody joins while the end of the old room is handled. The call goes on in
// the new room.
func TestJoinCrossesTheEndOfTheRoom(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	id := w.start(a, w.group(a, b))
	w.accept(b, id, call.OK)
	w.set(func() {
		delete(w.rooms, id)
		w.afterLook = func() { w.join(b, id, call.OK) }
	})
	w.ok(w.RoomFinished(t.Context(), id))
	if s := w.state(id); s != call.Running {
		t.Errorf("state %s", s)
	}
	w.enters(b, id)
}

func TestLateArrivalInAnEndedCall(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	id := w.start(a, w.group(a, b))
	w.ok(w.Hangup(t.Context(), a, id))
	w.Wait()
	w.set(func() { w.happened = nil })
	w.enters(b, id)
	w.want("room: without b")
	w.enters(b, calltest.NewCall()) // not known, for example after Redis was emptied
	w.want()
}

func TestMediaServerDown(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	a, b := w.user("a"), w.user("b")
	g := w.group(a, b)
	w.set(func() { w.roomsDown = true })
	if _, err := w.Start(t.Context(), a, calltest.NewCall(), g, false); !errors.Is(err, errDown) {
		t.Errorf("start: %v", err)
	}
	w.want()
	w.set(func() { w.roomsDown = false })
	w.start(a, g) // the failed one does not block the group
}
