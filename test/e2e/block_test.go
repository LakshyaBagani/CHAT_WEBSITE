//go:build e2e

package e2e

import (
	"slices"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
)

func TestBlock(t *testing.T) {
	t.Parallel()
	bob, eve, carol := trio(t)
	toEve, toBob := app.Direct(eve.UserID), app.Direct(bob.UserID)
	arrives(t, bob.Device, say(t, eve.Device, toBob))
	openChat(t, eve.Device, toBob)
	g := newGroup(t, carol, bob, eve)

	block(t, bob.Device, eve)
	var list struct {
		Blocked []string `json:"blocked"`
	}
	do(t, bob.Device, "GET", "/v1/blocks", nil, &list)
	if !slices.Equal(list.Blocked, []string{eve.UserID}) {
		t.Errorf("Bob has blocked %d people, want Eve", len(list.Blocked))
	}

	// Messages: Eve gets one tick and learns nothing, Bob gets nothing.
	hidden := []string{say(t, eve.Device, toBob), say(t, eve.Device, toBob)}
	wantReject(t, bob.Device, toEve, app.Say("no"), "you_blocked_user")
	barrier(t, carol, bob.Device)
	for _, id := range hidden {
		if bob.Has(id) {
			t.Error("a message of someone who is blocked arrived")
		}
	}

	// Presence and typing, in both directions.
	if w := openChat(t, eve.Device, toBob); !w.Allowed || w.Current != nil {
		t.Errorf("Eve opens the chat with Bob: allowed %v, state known %v", w.Allowed, w.Current != nil)
	}
	updates := len(eve.Events("presence.update"))
	setOpen(t, bob.Device, false)
	setOpen(t, bob.Device, true)
	openChat(t, bob.Device, toEve)
	startTyping(t, eve.Device, toBob, "text")
	startTyping(t, bob.Device, toEve, "text")
	ask(t, eve.Device, "app.state", map[string]any{"open": true}) // the same lane: the typing was handled
	ask(t, bob.Device, "app.state", map[string]any{"open": true})
	barrier(t, carol, eve.Device)
	barrier(t, carol, bob.Device)
	if len(eve.Events("presence.update")) != updates {
		t.Error("Eve sees when Bob is online")
	}
	if len(eve.Events("typing.update"))+len(bob.Events("typing.update")) != 0 {
		t.Error("typing passes a block")
	}

	// In a group they share, a block changes nothing.
	arrives(t, bob.Device, say(t, eve.Device, g.chat()))
	fromBob := say(t, bob.Device, g.chat())
	arrives(t, eve.Device, fromBob)
	ticked(t, bob.Device, g.chat(), eve.UserID, app.Delivered, fromBob)

	unblock(t, bob.Device, eve)
	after := say(t, eve.Device, toBob)
	arrives(t, bob.Device, after) // at once, although the one before it is hidden
	arrives(t, eve.Device, say(t, bob.Device, toEve))
	for _, id := range hidden {
		if bob.Has(id) {
			t.Error("a hidden message arrived after the block ended")
		}
	}
	if w := openChat(t, eve.Device, toBob); w.Current == nil || !w.Current.Online {
		t.Error("Eve cannot see Bob after the block ended")
	}
	if len(eve.Ticked(toBob, bob.UserID, app.Delivered).MessageID) == 0 {
		t.Error("no ticks after the block ended")
	}
}
