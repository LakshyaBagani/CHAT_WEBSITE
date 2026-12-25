package call

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
)

func person() UserID { return UserID(uuid.New()) }

// The media server's events can be repeated, late and in any order. Whatever
// the order, the person must end up where the newest visit left them.
func TestRoomEventsInAnyOrder(t *testing.T) {
	t.Parallel()
	u, start := person(), time.UnixMilli(1_700_000_000_000)
	visit := func(session string, second int) Participant {
		return Participant{User: u, Session: session, Joined: start.Add(time.Duration(second) * time.Second)}
	}
	first, second := visit("PA_1", 1), visit("PA_2", 5)
	type event func(*Call)
	in := func(v Participant) event { return func(c *Call) { c.joined(v) } }
	out := func(v Participant) event { return func(c *Call) { c.left(v) } }
	for name, tt := range map[string]struct {
		events []event
		want   PersonState
	}{
		"joined and left":          {[]event{in(first), out(first)}, Outside},
		"replaced by a new device": {[]event{in(first), in(second), out(first)}, Inside},
		"came back and left":       {[]event{in(first), out(first), in(second), out(second)}, Outside},
		"came back":                {[]event{in(first), out(first), in(second)}, Inside},
	} {
		permute(len(tt.events), func(order []int) {
			c := newGroup(ID{}, Device{User: person()}, GroupID{}, false, []UserID{u}, start, time.Minute)
			for _, i := range order {
				tt.events[i](&c)
				tt.events[i](&c) // each one comes twice
			}
			if got := c.People[u].State; got != tt.want {
				t.Errorf("%s, order %v: %s, want %s", name, order, got, tt.want)
			}
		})
	}
}

func permute(n int, f func([]int)) {
	var walk func([]int)
	walk = func(done []int) {
		if len(done) == n {
			f(done)
			return
		}
		for i := range n {
			if !slices.Contains(done, i) {
				walk(append(slices.Clone(done), i))
			}
		}
	}
	walk(nil)
}

func TestComingBackWithANewToken(t *testing.T) {
	t.Parallel()
	now := time.Now()
	who := Device{User: person(), ID: DeviceID(uuid.New())}
	c := newGroup(ID{}, Device{User: person()}, GroupID{}, false, nil, now, time.Minute)
	first := Participant{User: who.User, Session: "PA_1", Joined: now}
	c.enter(who, true, 32)
	c.joined(first)
	c.left(first)
	if r := c.enter(who, true, 32); r != OK || !c.has(who) {
		t.Fatalf("enter: %v", r)
	}
	c.left(first) // late
	if !c.has(who) {
		t.Error("a late event about the first visit took the person out")
	}
}

func TestWhatTheMediaServerListsCounts(t *testing.T) {
	t.Parallel()
	now := time.Now()
	stays, gone, fresh, unknown := person(), person(), person(), person()
	c := newGroup(ID{}, Device{User: stays}, GroupID{}, false, nil, now.Add(-time.Hour), time.Minute)
	v := func(u UserID, ago time.Duration) Participant {
		return Participant{User: u, Session: "PA_" + u.String(), Joined: now.Add(-ago)}
	}
	for _, p := range []Participant{v(stays, time.Hour), v(gone, time.Hour), v(fresh, time.Second)} {
		c.joined(p)
	}
	c.compare([]Participant{v(stays, time.Hour), v(unknown, time.Minute)}, now)
	for u, want := range map[UserID]PersonState{stays: Inside, gone: Outside, fresh: Inside, unknown: Inside} {
		if got := c.People[u].State; got != want {
			t.Errorf("%s, want %s", got, want)
		}
	}
}
