package presencetest

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
)

// NewUser makes an id.
func NewUser() presence.UserID { return presence.UserID(uuid.New()) }

// NewConn makes an id.
func NewConn() presence.ConnID { return presence.ConnID(uuid.New()) }

// NewDevice makes another device of a user.
func NewDevice(u presence.UserID) presence.Device {
	return presence.Device{User: u, ID: presence.DeviceID(uuid.New())}
}

type checker struct {
	*testing.T
	s   presence.Store
	now time.Time
}

func (c *checker) open(d presence.Device, conn presence.ConnID, want bool) {
	c.Helper()
	if got, err := c.s.Open(c.Context(), d, conn, c.now); err != nil || got != want {
		c.Errorf("open: came online %v, %v; want %v", got, err, want)
	}
}

func (c *checker) close(d presence.Device, conn presence.ConnID, want bool) {
	c.Helper()
	if got, err := c.s.Close(c.Context(), d, conn, c.now); err != nil || got != want {
		c.Errorf("close: went offline %v, %v; want %v", got, err, want)
	}
}

func (c *checker) refresh(d presence.DeviceState, want bool) {
	c.Helper()
	got, err := c.s.Refresh(c.Context(), []presence.DeviceState{d}, c.now)
	if err != nil || len(got) != 1 || got[0] != want {
		c.Errorf("refresh: watching %v, %v; want %v", got, err, want)
	}
}

func (c *checker) state(u presence.UserID, online bool, seen time.Time) {
	c.Helper()
	got, err := c.s.States(c.Context(), []presence.UserID{NewUser(), u}, c.now)
	if err != nil || got[0] != (presence.State{}) || got[1].Online != online || !got[1].LastSeen.Equal(seen) {
		c.Errorf("states %v, %v; want online %v, last seen %v", got, err, online, seen)
	}
}

func (c *checker) watchers(chat presence.Chat, want ...presence.Device) {
	c.Helper()
	got, err := c.s.Watchers(c.Context(), chat, c.now)
	same := len(got) == len(want)
	for _, d := range want {
		same = same && slices.Contains(got, d)
	}
	if err != nil || !same {
		c.Errorf("watchers %v, %v; want %v", got, err, want)
	}
}

// CheckStore tests a store whose entries last for TTL.
func CheckStore(t *testing.T, s presence.Store) {
	unknown := time.Time{}
	for name, f := range map[string]func(c *checker){
		"two devices": func(c *checker) {
			u := NewUser()
			phone, web, a, b := NewDevice(u), NewDevice(u), NewConn(), NewConn()
			c.state(u, false, unknown)
			c.open(phone, a, true)
			c.open(phone, a, false) // repeated
			c.open(web, b, false)
			c.close(phone, a, false)
			c.state(u, true, unknown)
			c.now = c.now.Add(time.Second)
			closed := c.now
			c.close(web, b, true)
			c.now = c.now.Add(time.Second)
			c.close(web, b, false) // repeated: last seen stays
			c.state(u, false, closed)
			c.open(web, b, true) // the same connection, the app came back
			c.state(u, true, unknown)
		},
		"late close of the old connection": func(c *checker) {
			d, old, fresh := NewDevice(NewUser()), NewConn(), NewConn()
			c.open(d, old, true)
			c.open(d, fresh, false)
			c.close(d, old, false)
			c.state(d.User, true, unknown)
		},
		"server died": func(c *checker) {
			d, conn, start := NewDevice(NewUser()), NewConn(), c.now
			c.open(d, conn, true)
			c.now = start.Add(30 * time.Second)
			c.refresh(presence.DeviceState{Device: d, Conn: conn, Open: true}, false)
			c.now = start.Add(30*time.Second + TTL - time.Millisecond)
			c.state(d.User, true, unknown)
			c.now = c.now.Add(time.Millisecond)
			c.state(d.User, false, start.Add(30*time.Second))
			c.close(d, conn, false)
			c.state(d.User, false, start.Add(30*time.Second))
			c.open(d, NewConn(), true)
		},
		"late refresh": func(c *checker) {
			d, old, fresh := NewDevice(NewUser()), NewConn(), NewConn()
			c.open(d, old, true)
			c.close(d, old, true)
			closed := c.now
			c.now = c.now.Add(time.Second)
			c.refresh(presence.DeviceState{Device: d, Conn: old, Open: true}, false)
			c.state(d.User, false, closed)
			c.open(d, fresh, true)
			c.refresh(presence.DeviceState{Device: d, Conn: old, Open: true}, false)
			c.close(d, old, false)
			c.state(d.User, true, unknown)
			c.refresh(presence.DeviceState{Device: d, Conn: fresh}, false) // left before the open: changes nothing
			c.state(d.User, true, unknown)
		},
		"one chat at a time": func(c *checker) {
			d, other := NewDevice(NewUser()), NewDevice(NewUser())
			first, second := presence.DirectWith(NewUser()), presence.InGroup(presence.GroupID(uuid.New()))
			watch := func(d presence.Device, chat presence.Chat) {
				if err := c.s.Watch(c.Context(), d, chat, c.now); err != nil {
					c.Error(err)
				}
			}
			watch(d, first)
			watch(d, first)
			watch(other, first)
			c.watchers(first, d, other)
			watch(d, second)
			c.watchers(first, other)
			c.watchers(second, d)
			c.refresh(presence.DeviceState{Device: d, Watching: first}, false) // left before the second Watch
			c.watchers(first, other)
			for range 2 {
				if err := c.s.Unwatch(c.Context(), d); err != nil {
					c.Error(err)
				}
			}
			c.watchers(second)
			c.refresh(presence.DeviceState{Device: d, Watching: second}, false) // left before the Unwatch
			c.watchers(second)
			c.now = c.now.Add(TTL / 2)
			c.refresh(presence.DeviceState{Device: other, Watching: first}, true)
			c.now = c.now.Add(TTL - time.Millisecond)
			c.watchers(first, other)
			c.now = c.now.Add(time.Millisecond)
			c.watchers(first)
		},
		"refresh restores": func(c *checker) {
			d, conn, chat := NewDevice(NewUser()), NewConn(), presence.DirectWith(NewUser())
			c.refresh(presence.DeviceState{Device: d, Conn: conn, Open: true, Watching: chat}, true)
			c.state(d.User, true, unknown)
			c.watchers(chat, d)
			c.close(d, conn, true)
		},
		"forget": func(c *checker) {
			d, conn, w := NewDevice(NewUser()), NewConn(), NewDevice(NewUser())
			c.open(d, conn, true)
			if err := c.s.Watch(c.Context(), w, presence.DirectWith(d.User), c.now); err != nil {
				c.Error(err)
			}
			for range 2 {
				if err := c.s.Forget(c.Context(), d.User); err != nil {
					c.Error(err)
				}
			}
			c.close(d, conn, false) // the connection ends after the event
			c.state(d.User, false, unknown)
			c.watchers(presence.DirectWith(d.User))
		},
	} {
		t.Run(name, func(t *testing.T) {
			f(&checker{T: t, s: s, now: time.Now().Truncate(time.Millisecond)})
		})
	}
}
