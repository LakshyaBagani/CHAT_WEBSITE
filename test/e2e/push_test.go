//go:build e2e

package e2e

import (
	"net/http"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/stack"
)

// withPush gives the phone a push token.
func withPush(t testing.TB, p *person, hideText bool) (token app.Secret) {
	t.Helper()
	token = app.Secret("e2e-" + uuid.NewString())
	do(t, p.Device, "PUT", "/v1/push/token", map[string]any{"platform": "android", "token": string(token), "hide_text": hideText}, nil)
	return token
}

// pushed returns the pushes of one type about one message or call.
func pushed(token app.Secret, kind, id string) []stack.Push {
	return slices.DeleteFunc(pushes.For(token), func(p stack.Push) bool {
		return p.Data["type"] != kind || id != "" && p.Data["message_id"] != id && p.Data["call_id"] != id
	})
}

func TestPushes(t *testing.T) {
	t.Parallel()
	alice, bob, carol := trio(t)
	toBob := app.Direct(bob.UserID)
	do(t, alice.Device, "PATCH", "/v1/me", map[string]any{"display_name": "Alice"}, nil)
	token := withPush(t, bob, false)

	// Connected and working: no push. The next message shows that it would have
	// been there, because it is connected but does not confirm.
	seen := say(t, alice.Device, toBob)
	arrives(t, bob.Device, seen)
	ticked(t, alice.Device, toBob, bob.UserID, app.Delivered, seen)
	bob.Freeze(true)
	unconfirmed := say(t, alice.Device, toBob)
	eventually(t, "a push for a phone that does not confirm", func() bool { return len(pushed(token, "message", unconfirmed)) == 1 })
	if len(pushed(token, "message", seen)) != 0 {
		t.Error("a push for a message that the phone had confirmed")
	}
	bob.Close()
	bob.Freeze(false)

	// Offline: one push with the text, none for changes.
	id := send(t, alice.Device, toBob, app.Say("are you there?"))
	eventually(t, "the push for an offline phone", func() bool { return len(pushed(token, "message", id)) == 1 })
	p := pushed(token, "message", id)[0]
	if p.Title != "Alice" || p.Body != "are you there?" || p.Tag != id || p.Kind != "alert" || p.Data["chat_id"] != alice.UserID {
		t.Errorf("the push has title %q, text %q, kind %q", p.Title, p.Body, p.Kind)
	}
	edit := send(t, alice.Device, toBob, app.Content{Edit: &app.Edit{TargetID: id, Text: "hello?"}})
	like := send(t, alice.Device, toBob, app.Content{Reaction: &app.Reaction{TargetID: id, Emoji: "👍"}})
	send(t, alice.Device, toBob, app.Content{Delete: &app.Delete{TargetID: id}})
	eventually(t, "the text to be taken back", func() bool { return len(pushed(token, "retract", id)) == 1 })
	if r := pushed(token, "retract", id)[0]; r.Kind != "silent" || r.Body != "" {
		t.Errorf("the push that takes a text back has kind %q", r.Kind)
	}

	// Muted: nothing from Alice, but from Carol.
	var mute struct {
		Until int64 `json:"muted_until_ms"`
	}
	do(t, bob.Device, "PUT", "/v1/mutes/direct/"+alice.UserID, map[string]any{"for": "always"}, &mute)
	if mute.Until != -1 {
		t.Errorf("muted until %d", mute.Until)
	}
	muted := say(t, alice.Device, toBob)
	other := say(t, carol.Device, toBob)
	eventually(t, "the push of another chat", func() bool { return len(pushed(token, "message", other)) == 1 })
	do(t, bob.Device, "DELETE", "/v1/mutes/direct/"+alice.UserID, nil, nil)
	loud := say(t, alice.Device, toBob)
	eventually(t, "the push after the mute", func() bool { return len(pushed(token, "message", loud)) == 1 })
	for _, none := range []string{muted, edit, like} {
		if len(pushed(token, "message", none)) != 0 {
			t.Error("a push for a muted chat, an edit or a reaction")
		}
	}

	// Read on the website: the phone takes its notifications away. The mute has
	// reached the devices.
	web := link(t, bob)
	connect(t, web)
	latest := say(t, alice.Device, toBob)
	read(t, web, app.Direct(alice.UserID), latest)
	eventually(t, "the notifications to be removed", func() bool { return len(pushed(token, "dismiss", "")) > 0 })
	connect(t, bob.Device)
	arrives(t, bob.Device, latest)
	eventually(t, "the mute on the phone", func() bool { until, ok := bob.Log().Settings[app.Direct(alice.UserID)]; return ok && until == 0 })

	// A phone that is logged out gets nothing and cannot come back.
	do(t, bob.Device, "POST", "/v1/auth/logout", nil, nil)
	eventually(t, "the logout", func() bool { return bob.Ended() != "" })
	eventually(t, "the token to be refused", func() bool {
		return refused(try(t, bob.Device, "PUT", "/v1/push/token", map[string]any{"platform": "android", "token": string(token)}), http.StatusUnauthorized)
	})
	carolToken := withPush(t, carol, true)
	carol.Close()
	none := say(t, alice.Device, toBob)
	hidden := say(t, alice.Device, app.Direct(carol.UserID))
	eventually(t, "a push without text", func() bool {
		list := pushed(carolToken, "message", hidden)
		return len(list) == 1 && list[0].Body == "New message"
	})
	if len(pushed(token, "message", none)) != 0 {
		t.Error("a phone that was logged out got a push")
	}
}
