//go:build e2e

package e2e

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
)

func TestDirectMessagesAndTicks(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	toBob, toAlice := app.Direct(bob.UserID), app.Direct(alice.UserID)

	// Both write at once, without waiting for answers.
	var fromAlice, fromBob []*app.Outgoing
	for range 15 {
		fromAlice = append(fromAlice, alice.Send(toBob, app.Say("from Alice")))
		fromBob = append(fromBob, bob.Send(toAlice, app.Say("from Bob")))
	}
	for i := range fromAlice {
		if final(t, fromAlice[i]).Refused+final(t, fromBob[i]).Refused != "" {
			t.Fatal("a message was refused")
		}
	}
	last := fromAlice[len(fromAlice)-1]
	arrives(t, bob.Device, last.ID)
	arrives(t, alice.Device, fromBob[len(fromBob)-1].ID)
	if got, want := shownIDs(bob.Device, toAlice, alice.ID), alice.Confirmed(toBob); !slices.Equal(got, want) || len(got) != 15 {
		t.Errorf("Bob sees %d messages, not those of Alice in her order", len(got))
	}
	if a, b := shownIDs(alice.Device, toBob, ""), shownIDs(bob.Device, toAlice, ""); len(a) != 30 || !slices.Equal(a, b) {
		// Both logs give a message the time of its first save, so both sides
		// show one order.
		t.Errorf("the two sides show a different order: %d and %d messages", len(a), len(b))
	}

	ticked(t, alice.Device, toBob, bob.UserID, app.Delivered, last.ID)
	if alice.Ticked(toBob, bob.UserID, app.Read) != (app.Position{}) {
		t.Error("a blue tick before Bob has read anything")
	}
	middle := fromAlice[7]
	read(t, bob.Device, toAlice, middle.ID)
	ticked(t, alice.Device, toBob, bob.UserID, app.Read, middle.ID)
	if m := arrives(t, alice.Device, last.ID); alice.Ticked(toBob, bob.UserID, app.Read).Compare(m.Position()) >= 0 {
		t.Error("a blue tick for a message that Bob has not read")
	}
}

func TestReplyReactionEditDelete(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	web := link(t, bob)
	connect(t, web)
	toBob, toAlice := app.Direct(bob.UserID), app.Direct(alice.UserID)

	first := send(t, alice.Device, toBob, app.Say("first"))
	arrives(t, bob.Device, first)
	reply := app.Say("the answer")
	reply.ReplyTo = &app.Reply{MessageID: first, SenderID: alice.UserID, Snippet: "first"}
	reply.Forwarded = true
	reply.Mentions = []string{alice.UserID}
	got := arrives(t, alice.Device, send(t, bob.Device, toAlice, reply)).Content
	if got.ReplyTo == nil || *got.ReplyTo != *reply.ReplyTo || !got.Forwarded || !slices.Equal(got.Mentions, reply.Mentions) {
		t.Errorf("the reply arrived as %+v", got)
	}

	react := func(emoji string) {
		send(t, bob.Device, toAlice, app.Content{Reaction: &app.Reaction{TargetID: first, Emoji: emoji}})
	}
	reaction := func(d *app.Device) string { m, _ := d.Message(first); return m.Reactions[bob.UserID] }
	react("👍")
	eventually(t, "the reaction", func() bool { return reaction(alice.Device) == "👍" && reaction(web) == "👍" })
	react("🎉")
	eventually(t, "the other reaction", func() bool { return reaction(alice.Device) == "🎉" })
	react("")
	eventually(t, "no reaction", func() bool { return reaction(alice.Device) == "" && reaction(web) == "" })

	send(t, alice.Device, toBob, app.Content{Edit: &app.Edit{TargetID: first, Text: "better"}})
	for _, d := range []*app.Device{bob.Device, web} {
		eventually(t, "the edit", func() bool { m, _ := d.Message(first); return m.Edited && m.Content.Text.Text == "better" })
	}
	// Alice's log, where Bob's changes go, has a record of her own message only
	// if she has a second device. So the reason can be either of these.
	wantReject(t, bob.Device, toAlice, app.Content{Edit: &app.Edit{TargetID: first, Text: "not mine"}}, "not_allowed", "target_not_found")
	wantReject(t, bob.Device, toAlice, app.Content{Delete: &app.Delete{TargetID: first}}, "not_allowed", "target_not_found")
	wantReject(t, alice.Device, toBob, app.Content{Edit: &app.Edit{TargetID: app.NewID(), Text: "nothing"}}, "target_not_found")
	wantReject(t, alice.Device, toBob, app.Say(strings.Repeat("a", 4097)), "invalid")

	// The refused messages are not in the chain, so the next ones go on.
	second := say(t, alice.Device, toBob)
	arrives(t, web, second)

	// Delete for everyone.
	send(t, alice.Device, toBob, app.Content{Delete: &app.Delete{TargetID: first}})
	for _, d := range []*app.Device{bob.Device, web, alice.Device} {
		eventually(t, "the delete", func() bool { m, _ := d.Message(first); return m.Deleted && m.Content.Text == nil && !m.ByAdmin })
	}

	// Delete for me: Bob's devices lose their copy, Alice keeps hers.
	upTo := arrives(t, bob.Device, second).SavedAtMS
	op := map[string]any{"chat": toAlice, "up_to_ms": upTo}
	ask(t, bob.Device, "chat.delete", op)
	eventually(t, "the empty chat on the website", func() bool { return len(web.Log().Cleared) == 1 && len(web.Timeline(toAlice)) == 0 })
	third := say(t, alice.Device, toBob)
	arrives(t, web, third)
	if _, ok := alice.Message(second); !ok || len(alice.Log().Cleared) != 0 {
		t.Error("Bob's delete has changed Alice's copy")
	}
}

// The frames of a phone that repeats itself, or has lost its place.
func TestRepeatedAndMisplacedMessages(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	toBob := app.Direct(bob.UserID)
	raw := func(d *app.Device, id string, chat app.Chat, prev any) app.Frame {
		t.Helper()
		f, err := d.Request(within(t, soon), "msg.send", id, map[string]any{"chat": chat, "prev_id": prev, "content": app.Say("raw")})
		check(t, err)
		return f
	}
	type answer struct {
		SavedAtMS int64   `json:"saved_at_ms"`
		Duplicate bool    `json:"duplicate"`
		Reason    string  `json:"reason"`
		LastID    *string `json:"last_id"`
	}
	id := app.NewID()
	one := data[answer](t, raw(alice.Device, id, toBob, nil))
	two := data[answer](t, raw(alice.Device, id, toBob, nil))
	if one.SavedAtMS == 0 || one.Duplicate || !two.Duplicate || two.SavedAtMS != one.SavedAtMS {
		t.Errorf("the answers to one message sent twice: %+v and %+v", one, two)
	}
	if a := data[answer](t, raw(alice.Device, app.NewID(), toBob, app.NewID())); a.Reason != "prev_missing" || a.LastID == nil || *a.LastID != id {
		t.Errorf("a message after an unknown one: %+v", a)
	}
	if a := data[answer](t, raw(alice.Device, app.NewID(), toBob, nil)); a.Reason != "prev_missing" || a.LastID == nil || *a.LastID != id {
		t.Errorf("a second first message: %+v", a)
	}
	carol := people(t, 1)[0]
	if a := data[answer](t, raw(carol.Device, id, toBob, nil)); a.Reason != "id_conflict" {
		t.Errorf("the id of someone else's message: %+v", a)
	}
	if a := data[answer](t, raw(carol.Device, uuid.NewString(), toBob, nil)); a.Reason != "invalid" {
		t.Errorf("an id that is not a UUIDv7: %+v", a)
	}
	if a := data[answer](t, raw(carol.Device, app.NewID(), app.Direct(uuid.NewString()), nil)); a.Reason != "unknown_chat" {
		t.Errorf("a message to nobody: %+v", a)
	}
	barrier(t, carol, bob.Device)
	if n := len(bob.Timeline(app.Direct(alice.UserID))); n != 1 {
		t.Errorf("Bob shows %d messages of Alice, want 1", n)
	}
}

// 60 messages a minute, 20 at once. What is over the limit waits and arrives.
func TestMessageLimit(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	toBob := app.Direct(bob.UserID)
	for range 26 {
		alice.Send(toBob, app.Say("fast"))
	}
	eventuallyIn(t, time.Minute, "all messages", func() bool { return alice.Unsent() == 0 })
	if alice.Answers()["rate_limited"] == 0 {
		t.Error("26 messages at once were not limited")
	}
	want := alice.Confirmed(toBob)
	eventually(t, "all messages at Bob's", func() bool { return len(bob.Timeline(app.Direct(alice.UserID))) == 26 })
	if got := shownIDs(bob.Device, app.Direct(alice.UserID), alice.ID); !slices.Equal(got, want) {
		t.Error("the order is wrong")
	}
}

func TestOfflineDelivery(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	toBob, toAlice := app.Direct(bob.UserID), app.Direct(alice.UserID)
	say(t, alice.Device, toBob)
	bob.Close()

	first := send(t, alice.Device, toBob, app.Say("old text"))
	for range 8 {
		say(t, alice.Device, toBob)
	}
	send(t, alice.Device, toBob, app.Content{Edit: &app.Edit{TargetID: first, Text: "new text"}})
	last := say(t, alice.Device, toBob)
	if m := arrives(t, alice.Device, first); alice.Ticked(toBob, bob.UserID, app.Delivered).Compare(m.Position()) >= 0 {
		t.Error("a message for a phone that is offline has two ticks")
	}
	// What Bob writes offline goes out later, too.
	unsent := bob.Send(toAlice, app.Say("written offline"))

	// The phone gets everything, but its connection ends before it can save.
	bob.Freeze(true)
	connect(t, bob.Device)
	bob.Close()
	bob.Freeze(false)
	connect(t, bob.Device)
	arrives(t, bob.Device, last)
	if m := arrives(t, bob.Device, first); m.Content.Text.Text != "new text" {
		t.Error("Bob does not see the final version")
	}
	want := alice.Confirmed(toBob)
	want = slices.DeleteFunc(want, func(id string) bool { _, shown := alice.Message(id); return !shown }) // the edit
	if got := shownIDs(bob.Device, toAlice, alice.ID); !slices.Equal(got, want) {
		t.Errorf("Bob shows %d messages, want %d in order", len(got), len(want))
	}
	ticked(t, alice.Device, toBob, bob.UserID, app.Delivered, last)
	arrives(t, alice.Device, final(t, unsent).ID)

	// What was confirmed is not sent again.
	before := bob.Log().Repeated
	time.Sleep(300 * time.Millisecond) // the ack is passed on after up to 200 ms
	bob.Close()
	connect(t, bob.Device)
	arrives(t, bob.Device, say(t, alice.Device, toBob))
	if again := bob.Log().Repeated - before; again != 0 {
		t.Errorf("%d confirmed entries came again", again)
	}
}

func TestPhoneAndWebsite(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	toBob, toAlice := app.Direct(bob.UserID), app.Direct(alice.UserID)
	old := say(t, alice.Device, toBob)
	arrives(t, bob.Device, old)
	web := link(t, bob)
	connect(t, web)
	eventually(t, "the phone to learn about the website", func() bool { return bob.Log().Account["devices"] > 0 })

	id := say(t, alice.Device, toBob)
	arrives(t, bob.Device, id)
	arrives(t, web, id)
	if _, ok := web.Message(old); ok {
		t.Error("the website got a message from before it was linked")
	}
	fromPhone, fromWeb := say(t, bob.Device, toAlice), say(t, web, toAlice)
	arrives(t, web, fromPhone)
	if m := arrives(t, bob.Device, fromWeb); m.Sender != bob.UserID {
		t.Error("a message of the website has another sender on the phone")
	}
	arrives(t, alice.Device, fromPhone)
	arrives(t, alice.Device, fromWeb)

	read(t, web, toAlice, id)
	eventually(t, "the phone to learn what was read", func() bool {
		return slices.ContainsFunc(bob.Log().Reads, func(r app.ReadSync) bool { return r.Chat == toAlice && r.Read[0].UpTo.MessageID == id })
	})
	ticked(t, alice.Device, toBob, bob.UserID, app.Read, id)

	// The website works while the phone is off, and the phone catches up.
	bob.Close()
	offline := say(t, alice.Device, toBob)
	arrives(t, web, offline)
	ticked(t, alice.Device, toBob, bob.UserID, app.Delivered, offline)
	connect(t, bob.Device)
	arrives(t, bob.Device, offline)

	// The website can get new tokens, and sees nothing of the secret one.
	check(t, web.Refresh(within(t, slow)))
	do(t, web, "GET", "/v1/me", nil, nil)

	// It can log out itself only.
	wantRefused(t, "a website removes the phone", try(t, web, "DELETE", "/v1/devices/"+bob.ID, nil), http.StatusForbidden)
	do(t, web, "POST", "/v1/auth/logout", nil, nil)
	eventually(t, "the website to be closed", func() bool { return web.Ended() != "" })
	if len(web.Timeline(toAlice)) != 0 {
		t.Error("the website kept its messages")
	}
	after := say(t, alice.Device, toBob)
	arrives(t, bob.Device, after)
	if web.Has(after) {
		t.Error("a website that was logged out got a message")
	}
}

func TestRemovedDevice(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	toBob := app.Direct(bob.UserID)
	online, offline := link(t, bob), link(t, bob)
	connect(t, online)
	var list struct {
		Devices []struct {
			DeviceID string `json:"device_id"`
			Kind     string `json:"kind"`
			Current  bool   `json:"current"`
		} `json:"devices"`
	}
	do(t, bob.Device, "GET", "/v1/devices", nil, &list)
	if len(list.Devices) != 3 {
		t.Errorf("Bob has %d devices, want 3", len(list.Devices))
	}
	do(t, bob.Device, "DELETE", "/v1/devices/"+online.ID, nil, nil)
	do(t, bob.Device, "DELETE", "/v1/devices/"+offline.ID, nil, nil)
	eventually(t, "the website to be closed", func() bool { return online.Ended() != "" })
	id := say(t, alice.Device, toBob)
	arrives(t, bob.Device, id)
	if online.Has(id) {
		t.Error("a removed website got a message")
	}
	for name, d := range map[string]*app.Device{"online": online, "offline": offline} {
		if err := d.Refresh(within(t, slow)); !refused(err, http.StatusUnauthorized, "session_ended") || d.Ended() != "removed" {
			t.Errorf("the %s website gets new tokens: %v, reason %q", name, err, d.Ended())
		}
		wantRefused(t, "a removed website asks for the profile", d.Do(within(t, slow), "GET", "/v1/me", nil, nil), http.StatusUnauthorized)
		if err := d.Connect(within(t, slow)); err == nil {
			t.Errorf("the %s website could connect", name)
		}
	}
}

func TestLogoutAndNewPhone(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	toBob, toAlice := app.Direct(bob.UserID), app.Direct(alice.UserID)
	arrives(t, bob.Device, say(t, alice.Device, toBob))
	time.Sleep(300 * time.Millisecond) // until the ack has been passed on

	old := bob.Device
	do(t, old, "POST", "/v1/auth/logout", nil, nil)
	eventually(t, "the phone to be closed", func() bool { return old.Ended() != "" })
	if len(old.Timeline(toAlice)) != 1 {
		t.Error("a phone lost its messages at the logout")
	}
	waiting := say(t, alice.Device, toBob)

	bob.install.InstallID = uuid.NewString()
	login, err := bob.install.LogIn(within(t, slow), bob.number, false)
	check(t, err)
	if login.NewUser || login.Device.UserID != old.UserID || login.Device.ID == old.ID {
		t.Error("the login on a new phone is not a new device of the same account")
	}
	bob.Device = login.Device
	watch(t, bob.Device)
	connect(t, bob.Device)
	arrives(t, bob.Device, waiting)
	if n := len(bob.Timeline(toAlice)); n != 1 {
		t.Errorf("the new phone shows %d messages, want only the one that waited", n)
	}
	arrives(t, alice.Device, say(t, bob.Device, toAlice))
	if err := old.Refresh(within(t, slow)); !refused(err, http.StatusUnauthorized, "session_ended") {
		t.Errorf("the old phone gets new tokens: %v", err)
	}
}
