package phone

import (
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// home is a street in a run that imitates a day. It keeps what has arrived, and
// how far the backend was told that somebody has read.
type home struct {
	*street

	mu    sync.Mutex
	came  []Arrival
	read  []string // message ids
	saved []string
}

func newHome(t *testing.T, users int) *home {
	t.Helper()
	return homeOf(t, fleet.Shape{Users: users, Chats: 1})
}

func homeOf(t *testing.T, shape fleet.Shape) *home {
	t.Helper()
	h := &home{street: newStreet(t, shape)}
	h.world.Daily = true
	h.world.OnMessage = func(_ *Phone, a Arrival) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.came = append(h.came, a)
	}
	h.backend.Reads = true
	h.backend.OnFrame = func(f fake.Frame) {
		if f.Type != "chat.read" {
			return
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, r := range f.Data["read"].([]any) {
			h.read = append(h.read, r.(map[string]any)["up_to"].(map[string]any)["message_id"].(string))
		}
	}
	return h
}

// say sends a text and waits for its tick.
func (h *home) say(from, to int, what string) {
	h.Helper()
	done := make(chan string, 1)
	h.phones[from].Send(Out{
		Message: fleet.Message{From: fleet.User(from), To: fleet.User(to), Group: -1}, Content: app.Say(what), Due: time.Now(), Family: talk.Text, Size: len(what),
		Saved: func(id string, _ uint32, _ time.Time) { done <- id },
	})
	h.saved = append(h.saved, <-done)
}

func (h *home) arrivals(n int) []Arrival {
	h.Helper()
	h.until("the copies have arrived", func() bool { h.mu.Lock(); defer h.mu.Unlock(); return len(h.came) >= n })
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.came)
}

func (h *home) wantRead(ids ...string) {
	h.Helper()
	time.Sleep(700 * time.Millisecond) // longer than between two looks
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Equal(h.read, ids) {
		h.Errorf("read up to %q, want %q", h.read, ids)
	}
}

func TestW11WhoIsNotAllowedGetsNoTick(t *testing.T) {
	h := newHome(t, 6)
	a, b := h.phones[2], h.phones[3]
	h.open(a, b)
	h.say(3, 2, "Hello")
	h.say(2, 3, "Hi")
	target := h.arrivals(2)[0].Message.MessageID
	try := func(by *Phone, to fleet.User, c app.Content, f talk.Family) {
		t.Helper()
		if !by.Act(Out{Message: fleet.Message{From: by.User, To: to, Group: -1}, Content: c, Due: time.Now(), Family: f}) {
			t.Fatal("the action was not sent")
		}
		h.until("there is an answer", func() bool { return by.Unsent() == 0 })
	}
	refused := func(want int64) {
		t.Helper()
		if n, done := h.count(ActionsRefused), h.count(ActionsConfirmed); n != want || done != 0 {
			t.Errorf("%d actions refused and %d confirmed, want %d and none", n, done, want)
		}
	}
	// Nobody changes the message of somebody else.
	try(a, 3, app.Content{Edit: &app.Edit{TargetID: target, Text: "Bye"}}, talk.Edit)
	try(a, 3, app.Content{Delete: &app.Delete{TargetID: target}}, talk.Delete)
	refused(2)
	// Who has blocked somebody does not react to him either.
	if err := a.Do(t.Context(), http.MethodPut, "/v1/blocks/"+h.world.UserID(3), nil, nil); err != nil {
		t.Fatal(err)
	}
	try(a, 3, app.Content{Reaction: &app.Reaction{TargetID: target, Emoji: "👍"}}, talk.React)
	refused(3)
	if n := h.count(copiesOf[talk.React]) + h.count(copiesOf[talk.Edit]) + h.count(copiesOf[talk.Delete]); n != 0 {
		t.Errorf("%d refused actions arrived", n)
	}
	if n := h.count(Refused); n != 0 {
		t.Errorf("%d messages of the plan were refused", n)
	}
	r := h.audit()
	if r.Verdict != audit.Pass || r.Refused != 3 || r.Planned != 2 || r.FalseTicks != 0 || r.Families["react"].Confirmed != 0 || r.Families["react"].Planned != 1 {
		t.Errorf("%+v", r)
	}
}

// Who was removed from a group can do nothing there any more. The people who are
// left get nothing of it. test/e2e has the same with the real backend.
func TestW11WhoWasRemovedCannotReact(t *testing.T) {
	h := homeOf(t, fleet.Shape{Users: 10, Rooms: 1, Chats: 1})
	members := h.world.Shape.Members(0)
	admin, gone := h.phones[members[0]], h.phones[members[1]]
	for _, u := range members {
		h.open(h.phones[u])
	}
	in := func(u fleet.User) fleet.Message { return fleet.Message{From: u, Group: 0} }
	admin.Send(Out{Message: in(admin.User), Content: app.Say("Hello"), Due: time.Now(), Family: talk.Text, Size: 5})
	target := h.arrivals(len(members) - 1)[0].Message.MessageID
	react := func() {
		t.Helper()
		if !gone.Act(Out{Message: in(gone.User), Content: app.Content{Reaction: &app.Reaction{TargetID: target, Emoji: "👍"}}, Due: time.Now(), Family: talk.React, Size: 4}) {
			t.Fatal("the reaction was not sent")
		}
		h.until("there is an answer", func() bool { return gone.Unsent() == 0 })
	}
	react()
	h.arrivals(2 * (len(members) - 1))
	if err := admin.Do(t.Context(), http.MethodDelete, "/v1/groups/"+h.world.GroupID(0)+"/members/"+h.world.UserID(gone.User), nil, nil); err != nil {
		t.Fatal(err)
	}
	react()
	r := h.audit()
	if f := r.Families["react"]; r.Verdict != audit.Pass || r.Refused != 1 || f.Planned != 2 || f.Confirmed != 1 || f.Copies != int64(len(members)-1) {
		t.Errorf("%+v, reactions %+v", r, r.Families["react"])
	}
}

func TestW13NobodyReadsPastAMissingMessage(t *testing.T) {
	h := newHome(t, 6)
	a, b := h.phones[2], h.phones[3]
	h.open(a, b)
	h.say(2, 3, "one")
	h.backend.Break(fake.Faults{Hold: 1, HoldFor: 3 * time.Second})
	h.say(2, 3, "two")
	h.backend.Break(fake.Faults{})
	h.say(2, 3, "three")
	for _, c := range h.arrivals(2) { // the second one is still on its way
		b.Look(c.Place())
		h.until("the first one is read", func() bool { h.mu.Lock(); defer h.mu.Unlock(); return len(h.read) > 0 })
	}
	h.wantRead(h.saved[0])
	h.arrivals(3) // now nothing is missing
	h.wantRead(h.saved[0], h.saved[2])

	h.backend.Break(fake.Faults{Lose: 1})
	h.say(2, 3, "four")
	h.backend.Break(fake.Faults{})
	h.say(2, 3, "five")
	b.Look(h.arrivals(4)[3].Place())
	h.wantRead(h.saved[0], h.saved[2]) // never
	if r := h.audit(); r.Missing != 1 || r.Families["text"].Missing != 1 || r.Families["text"].Copies != 4 {
		t.Errorf("%+v", r)
	}
}

func TestW13ReadingWaitsForThePhone(t *testing.T) {
	h := newHome(t, 6)
	a, b := h.phones[2], h.phones[3]
	h.open(a, b)
	if !b.Front(false) || b.Front(false) {
		t.Fatal("the phone was not put away once")
	}
	h.say(2, 3, "one")
	b.Look(h.arrivals(1)[0].Place())
	h.wantRead() // it is in the pocket
	b.Front(true)
	h.wantRead(h.saved[0])

	// Offline: what has waited comes once, and is read later.
	b.Close()
	h.say(2, 3, "two")
	h.say(2, 3, "three")
	b.Open(t.Context())
	came := h.arrivals(3)
	if len(came) != 3 || h.count(Waited) != 2 {
		t.Errorf("%d messages arrived, %d of them had waited", len(came), h.count(Waited))
	}
	h.wantRead(h.saved[0])
	b.Look(came[1].Place())
	b.Look(came[2].Place())
	b.Look(came[1].Place()) // nobody goes back
	h.wantRead(h.saved[0], h.saved[1], h.saved[2])

	// Who writes has the phone in the hand.
	b.Front(false)
	h.say(3, 2, "four")
	if !b.Front(false) {
		t.Error("the phone was still away after a message")
	}
	if r := h.audit(); r.Verdict != audit.Pass || r.Resent != 0 {
		t.Errorf("%+v", r)
	}
}

func TestAnActionLeavesRoomForTheMessages(t *testing.T) {
	h := newHome(t, 6)
	h.open(h.phones[2], h.phones[3])
	h.say(3, 2, "Hello")
	target := h.arrivals(1)[0].Message.MessageID
	for range perMinute - 1 {
		h.say(2, 3, "Hi")
	}
	o := Out{Message: fleet.Message{From: 2, To: 3, Group: -1}, Content: app.Content{Reaction: &app.Reaction{TargetID: target, Emoji: "👍"}}, Due: time.Now(), Family: talk.React}
	if !h.phones[2].Act(o) || h.phones[2].Act(o) {
		t.Errorf("not %d things in a minute", perMinute)
	}
	if h.phones[4].Act(Out{Message: fleet.Message{From: 4, To: 3, Group: -1}, Due: time.Now(), Family: talk.React}) {
		t.Error("somebody whose app is closed does something")
	}
	r := h.audit()
	if r.Verdict != audit.Pass || r.Planned != perMinute || r.Families["react"].Copies != 1 || h.count(Due) != perMinute || h.count(Copies) != perMinute || h.count(ActionsDue) != 1 {
		t.Errorf("%+v", r)
	}
}
