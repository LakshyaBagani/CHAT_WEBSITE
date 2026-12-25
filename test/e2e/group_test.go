//go:build e2e

package e2e

import (
	"net/http"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
)

func TestGroupMessages(t *testing.T) {
	t.Parallel()
	all := people(t, 4)
	alice, bob, carol, dave := all[0], all[1], all[2], all[3]
	g := newGroup(t, alice, bob, carol)
	chat := g.chat()
	for _, p := range all[:3] {
		eventually(t, "the news about the group", func() bool {
			return slices.ContainsFunc(p.Log().Groups, func(e app.GroupEvent) bool { return e.GroupID == g.GroupID && e.Change.Created != nil })
		})
	}

	// Everybody writes at once.
	for range 8 {
		for _, p := range all[:3] {
			p.Send(chat, app.Say("hello"))
		}
	}
	for _, from := range all[:3] {
		eventually(t, "the answers", func() bool { return from.Unsent() == 0 })
		want := from.Confirmed(chat)
		for _, to := range all[:3] {
			eventually(t, "the messages of the group", func() bool { return len(shownIDs(to.Device, chat, from.ID)) >= len(want) })
			if got := shownIDs(to.Device, chat, from.ID); !slices.Equal(got, want) || len(got) != 8 {
				t.Errorf("someone sees %d messages of a member, want %d in order", len(got), len(want))
			}
		}
	}

	// Ticks of every member; an edit and a delete reach all.
	id := say(t, alice.Device, chat)
	for _, p := range all[1:3] {
		read(t, p.Device, chat, id)
		ticked(t, alice.Device, chat, p.UserID, app.Delivered, id)
		ticked(t, alice.Device, chat, p.UserID, app.Read, id)
	}
	send(t, alice.Device, chat, app.Content{Edit: &app.Edit{TargetID: id, Text: "changed"}})
	send(t, bob.Device, chat, app.Content{Reaction: &app.Reaction{TargetID: id, Emoji: "👍"}})
	eventually(t, "the edit and the reaction", func() bool { m, _ := carol.Message(id); return m.Edited && m.Reactions[bob.UserID] == "👍" })

	// A new member sees only what comes later.
	do(t, alice.Device, "POST", g.path("/members"), map[string]any{"user_ids": []string{dave.UserID}}, nil)
	later := say(t, bob.Device, chat)
	arrives(t, dave.Device, later)
	if n := len(dave.Timeline(chat)); n != 1 {
		t.Errorf("a new member sees %d messages, want 1", n)
	}
	arrives(t, carol.Device, say(t, dave.Device, chat))
	send(t, alice.Device, chat, app.Content{Delete: &app.Delete{TargetID: id}})
	eventually(t, "the delete", func() bool { m, _ := carol.Message(id); return m.Deleted })
}

func TestRemovedMember(t *testing.T) {
	t.Parallel()
	alice, bob, eve := trio(t)
	g := newGroup(t, alice, bob, eve)
	chat := g.chat()
	arrives(t, eve.Device, say(t, alice.Device, chat))
	for range 4 {
		removeMember(t, alice, g, eve)
		after := say(t, alice.Device, chat) // at once: the removal is confirmed
		arrives(t, bob.Device, after)
		barrier(t, alice, eve.Device)
		if eve.Has(after) {
			t.Fatal("someone who was removed got a message")
		}
		wantReject(t, eve.Device, chat, app.Say("still here"), "not_member")
		wantRefused(t, "a removed member reads the group", try(t, eve.Device, "GET", g.path(""), nil), http.StatusNotFound, "not_found")
		do(t, alice.Device, "POST", g.path("/members"), map[string]any{"user_ids": []string{eve.UserID}}, nil)
		arrives(t, eve.Device, say(t, bob.Device, chat))
	}
	eventually(t, "the news about the removal", func() bool {
		return slices.ContainsFunc(eve.Log().Groups, func(e app.GroupEvent) bool {
			return e.Change.MembersRemoved != nil && slices.Contains(e.Change.MembersRemoved.UserIDs, eve.UserID)
		})
	})

	// Removed while offline: the phone gets what was sent before, and no more.
	eve.Close()
	before := say(t, alice.Device, chat)
	arrives(t, bob.Device, before)
	ticked(t, alice.Device, chat, bob.UserID, app.Delivered, before)
	removeMember(t, alice, g, eve)
	after := say(t, alice.Device, chat)
	arrives(t, bob.Device, after)
	connect(t, eve.Device)
	barrier(t, alice, eve.Device)
	if eve.Has(after) {
		t.Error("a removed phone got a message after it came back")
	}
}

func TestGroupRoles(t *testing.T) {
	t.Parallel()
	alice, bob, carol := trio(t)
	g := newGroup(t, alice, bob, carol)
	chat := g.chat()

	// What only admins may do.
	wantRefused(t, "a member removes someone", try(t, bob.Device, "DELETE", g.path("/members/"+carol.UserID), nil), http.StatusForbidden)
	wantRefused(t, "a member changes the rules", try(t, bob.Device, "PATCH", g.path("/policies"), map[string]any{"send_policy": "admins"}), http.StatusForbidden)
	wantRefused(t, "a member becomes admin", try(t, bob.Device, "PUT", g.path("/members/"+bob.UserID+"/role"), map[string]any{"role": "admin"}), http.StatusForbidden)
	theirs := say(t, carol.Device, chat)
	arrives(t, bob.Device, theirs)
	arrives(t, alice.Device, theirs)
	wantReject(t, bob.Device, chat, app.Content{Delete: &app.Delete{TargetID: theirs}}, "not_allowed")
	send(t, alice.Device, chat, app.Content{Delete: &app.Delete{TargetID: theirs}})
	eventually(t, "the delete by an admin", func() bool { m, _ := carol.Message(theirs); return m.Deleted && m.ByAdmin })

	do(t, alice.Device, "PATCH", g.path("/policies"), map[string]any{"send_policy": "admins"}, nil)
	wantReject(t, bob.Device, chat, app.Say("may I?"), "admins_only")
	do(t, alice.Device, "PUT", g.path("/members/"+bob.UserID+"/role"), map[string]any{"role": "admin"}, nil)
	arrives(t, carol.Device, say(t, bob.Device, chat))
	do(t, alice.Device, "PUT", g.path("/members/"+bob.UserID+"/role"), map[string]any{"role": "member"}, nil)
	wantReject(t, bob.Device, chat, app.Say("and now?"), "admins_only")
	wantRefused(t, "the last admin becomes a member",
		try(t, alice.Device, "PUT", g.path("/members/"+alice.UserID+"/role"), map[string]any{"role": "member"}), http.StatusConflict, "last_admin")

	// The last admin leaves: the member who joined first takes over.
	removeMember(t, alice, g, alice)
	wantReject(t, alice.Device, chat, app.Say("gone"), "not_member")
	var list struct {
		Members []struct {
			UserID string `json:"user_id"`
			Role   string `json:"role"`
		} `json:"members"`
	}
	do(t, bob.Device, "GET", g.path("/members"), nil, &list)
	admins := []string{}
	for _, m := range list.Members {
		if m.Role == "admin" {
			admins = append(admins, m.UserID)
		}
	}
	if len(list.Members) != 2 || len(admins) != 1 {
		t.Fatalf("after the admin left: %d members, %d admins", len(list.Members), len(admins))
	}
	next, other := bob, carol
	if admins[0] == carol.UserID {
		next, other = carol, bob
	}
	arrives(t, other.Device, say(t, next.Device, chat))
	wantReject(t, other.Device, chat, app.Say("not me"), "admins_only")

	// The last member leaves: the group is gone.
	removeMember(t, other, g, other)
	removeMember(t, next, g, next)
	if err := try(t, next.Device, "GET", g.path(""), nil); !refused(err, http.StatusNotFound) && !refused(err, http.StatusForbidden) {
		t.Errorf("a deleted group can be read: %v", err)
	}
	for _, p := range []*person{alice, bob, carol} {
		var mine struct {
			Groups []group `json:"groups"`
		}
		do(t, p.Device, "GET", "/v1/groups", nil, &mine)
		if len(mine.Groups) != 0 {
			t.Error("someone still has the deleted group")
		}
		wantReject(t, p.Device, chat, app.Say("anybody?"), "not_member", "unknown_chat")
	}
}

// A repeated request makes one group.
func TestGroupIsCreatedOnce(t *testing.T) {
	t.Parallel()
	alice, bob := pair(t)
	r := app.Request{
		Method: "POST", Path: "/v1/groups", Header: http.Header{"Idempotency-Key": {uuid.NewString()}},
		Body: map[string]any{"name": "Once", "member_ids": []string{bob.UserID}},
	}
	var one, two group
	check(t, alice.DoWith(within(t, soon), r, &one))
	check(t, alice.DoWith(within(t, soon), r, &two))
	if one.GroupID != two.GroupID {
		t.Error("one request made two groups")
	}
	err := alice.DoWith(within(t, soon), app.Request{
		Method: "POST", Path: "/v1/groups", Header: http.Header{"Idempotency-Key": {uuid.NewString()}},
		Body: map[string]any{"name": "Nobody", "member_ids": []string{uuid.NewString()}},
	}, nil)
	wantRefused(t, "a group with an unknown user", err, http.StatusBadRequest, "unknown_user")
}
