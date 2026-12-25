//go:build e2e

package e2e

import (
	"slices"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
)

type presence struct {
	UserID     string `json:"user_id"`
	Online     bool   `json:"online"`
	LastSeenMS int64  `json:"last_seen_ms"`
}

type watching struct {
	Allowed bool      `json:"allowed"`
	Current *presence `json:"current"`
}

type typing struct {
	Chat   app.Chat `json:"chat"`
	UserID string   `json:"user_id"`
	Kind   string   `json:"kind"`
}

func openChat(t testing.TB, d *app.Device, chat app.Chat) watching {
	t.Helper()
	return data[watching](t, ask(t, d, "presence.watch", map[string]any{"chat": chat}))
}

func setOpen(t testing.TB, d *app.Device, open bool) {
	t.Helper()
	ask(t, d, "app.state", map[string]any{"open": open})
}

// lastPresence is the newest update about someone.
func lastPresence(t testing.TB, d *app.Device, user string) (p presence) {
	for _, e := range d.Events("presence.update") {
		if update := data[presence](t, e.Frame); update.UserID == user {
			p = update
		}
	}
	return p
}

func isTyping(t testing.TB, d *app.Device, want typing) bool {
	return slices.ContainsFunc(d.Events("typing.update"), func(e app.Event) bool { return data[typing](t, e.Frame) == want })
}

func startTyping(t testing.TB, d *app.Device, chat app.Chat, kind string) {
	t.Helper()
	check(t, d.Tell("typing", map[string]any{"chat": chat, "kind": kind}))
}

func TestOnlineLastSeenAndTyping(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	web := link(t, bob)
	connect(t, web)
	toBob, toAlice := app.Direct(bob.UserID), app.Direct(alice.UserID)

	eventually(t, "Bob to be online", func() bool {
		w := openChat(t, alice.Device, toBob)
		return w.Allowed && w.Current != nil && w.Current.Online
	})
	// He is online as long as one device has the app open.
	setOpen(t, bob.Device, false)
	if w := openChat(t, alice.Device, toBob); !w.Current.Online {
		t.Error("Bob is offline, but his website is open")
	}
	closed := time.Now()
	setOpen(t, web, false)
	eventually(t, "Bob to be offline", func() bool { p := lastPresence(t, alice.Device, bob.UserID); return !p.Online && p.LastSeenMS > 0 })
	if seen := time.UnixMilli(lastPresence(t, alice.Device, bob.UserID).LastSeenMS); seen.Sub(closed).Abs() > 5*time.Second {
		t.Errorf("last seen is %v away from the time of closing", seen.Sub(closed))
	}
	setOpen(t, bob.Device, true)
	eventually(t, "Bob to be online again", func() bool { return lastPresence(t, alice.Device, bob.UserID).Online })
	bob.Close()
	eventually(t, "Bob to be offline without his connection", func() bool { return !lastPresence(t, alice.Device, bob.UserID).Online })
	connect(t, bob.Device)

	openChat(t, bob.Device, toAlice)
	for _, kind := range []string{"text", "voice", "stopped"} {
		startTyping(t, bob.Device, toAlice, kind)
		eventually(t, "typing: "+kind, func() bool { return isTyping(t, alice.Device, typing{toBob, bob.UserID, kind}) })
	}

	// Without the chat open, nothing comes.
	ask(t, alice.Device, "presence.unwatch", nil)
	count := len(alice.Events("typing.update"))
	startTyping(t, bob.Device, toAlice, "text")
	setOpen(t, bob.Device, false)
	barrier(t, bob, alice.Device)
	if len(alice.Events("typing.update")) != count {
		t.Error("typing reached someone who has another chat open")
	}
}

func TestTypingInAGroup(t *testing.T) {
	t.Parallel()
	alice, bob, eve := trio(t)
	g := newGroup(t, alice, bob, eve)
	for _, p := range []*person{alice, bob, eve} {
		if w := openChat(t, p.Device, g.chat()); !w.Allowed || w.Current != nil {
			t.Errorf("a member opens the group: %+v", w)
		}
	}
	startTyping(t, bob.Device, g.chat(), "text")
	for _, p := range []*person{alice, eve} {
		eventually(t, "typing in the group", func() bool { return isTyping(t, p.Device, typing{g.chat(), bob.UserID, "text"}) })
	}
	if len(bob.Events("typing.update")) != 0 {
		t.Error("Bob sees himself typing")
	}

	removeMember(t, alice, g, eve)
	startTyping(t, bob.Device, g.chat(), "voice")
	startTyping(t, eve.Device, g.chat(), "voice")
	eventually(t, "typing after the removal", func() bool { return isTyping(t, alice.Device, typing{g.chat(), bob.UserID, "voice"}) })
	barrier(t, alice, eve.Device)
	barrier(t, eve, alice.Device)
	if isTyping(t, eve.Device, typing{g.chat(), bob.UserID, "voice"}) || isTyping(t, alice.Device, typing{g.chat(), eve.UserID, "voice"}) {
		t.Error("typing went to or from someone who was removed")
	}
	if openChat(t, eve.Device, g.chat()).Allowed {
		t.Error("someone who was removed can open the group")
	}
}
