//go:build e2e

package e2e

import (
	"net/http"
	"testing"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/stack"
)

// What is left of a deleted account in every other service.
func TestDeletedAccount(t *testing.T) {
	t.Parallel()
	alice, bob, carol := trio(t)
	toBob, toAlice := app.Direct(bob.UserID), app.Direct(alice.UserID)
	do(t, bob.Device, "PATCH", "/v1/me", map[string]any{"display_name": "Bob"}, nil)
	web := link(t, bob)
	connect(t, web)
	token := withPush(t, bob, false)
	g := newGroup(t, bob, alice, carol)
	kept := say(t, bob.Device, toAlice)
	arrives(t, alice.Device, kept)
	arrives(t, bob.Device, say(t, alice.Device, toBob))
	unsent := uploadFile(t, bob.Device, "photo", randomFile(1000))
	access := bob.AccessToken()

	check(t, bob.deleteAccount(within(t, slow)))
	eventually(t, "both devices to be logged out", func() bool { return bob.Ended() != "" && web.Ended() != "" }) // Connection
	if len(bob.Timeline(toAlice))+len(web.Timeline(toAlice)) != 0 {
		t.Error("the app kept messages of a deleted account")
	}
	if _, ok := alice.Message(kept); !ok {
		t.Error("a message on someone else's phone is gone")
	}

	// User: no login, no profile, no contact.
	wantRefused(t, "new tokens", web.Refresh(within(t, slow)), http.StatusUnauthorized, "session_ended")
	var users struct {
		Profiles []struct {
			DisplayName string `json:"display_name"`
		} `json:"profiles"`
	}
	do(t, alice.Device, "GET", "/v1/users?ids="+bob.UserID, nil, &users)
	for _, p := range users.Profiles {
		if p.DisplayName != "" {
			t.Error("the profile is still there")
		}
	}
	var match struct {
		Matches []struct {
			UserID string `json:"user_id"`
		} `json:"matches"`
	}
	do(t, alice.Device, "POST", "/v1/contacts/match", map[string]any{"phones": []string{string(bob.number), string(carol.number)}}, &match)
	if len(match.Matches) != 1 || match.Matches[0].UserID != carol.UserID {
		t.Errorf("%d of two numbers have an account, want only Carol's", len(match.Matches))
	}
	// Chat, Presence and Call.
	wantReject(t, alice.Device, toBob, app.Say("hello?"), "unknown_chat")
	if w := openChat(t, alice.Device, toBob); w.Allowed && w.Current != nil && w.Current.Online {
		t.Error("a deleted user is online")
	}
	if s := startCall(t, alice.Device, app.NewID(), toBob); s.Result != "not_allowed" {
		t.Errorf("a call to a deleted user: %q", s.Result)
	}
	// Group: the admin has left, and another member took over.
	eventually(t, "the group without him", func() bool {
		var now group
		do(t, alice.Device, "GET", g.path(""), nil, &now)
		return now.MemberCount == 2
	})
	arrives(t, carol.Device, say(t, alice.Device, g.chat()))
	// Media: a file that no message uses is deleted an hour later. TestSendFile
	// shows the deletion itself.
	if stack.Local() {
		eventually(t, "his file to be given up", func() bool {
			gone, err := stack.AgeUnlinkedFile(within(t, soon), unsent)
			check(t, err)
			return gone
		})
	} else {
		t.Log("NOT CHECKED: that his unused file is deleted after an hour")
	}
	// Notification: the token is gone, and the old login cannot bring it back.
	old := app.Request{Method: "PUT", Path: "/v1/push/token", Header: bearer(access), Body: map[string]any{"platform": "android", "token": string(token)}}
	eventually(t, "the push token to be refused", func() bool {
		_, err := backend.Do(within(t, soon), old, nil)
		return refused(err, http.StatusUnauthorized)
	})

	// Signing up again with the number would need a fourth login code in an hour
	// to clean up, and three are allowed. The tests of User cover it.
}
