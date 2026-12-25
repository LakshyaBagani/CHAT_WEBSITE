package group_test

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

var start = time.UnixMilli(1_700_000_000_000).UTC()

// The people of the rule tests. They joined in this order.
var admin, second, member, outsider = storetest.NewUser(), storetest.NewUser(), storetest.NewUser(), storetest.NewUser()

func names(text string) string {
	return strings.NewReplacer(admin.String(), "admin", second.String(), "second", member.String(), "member",
		outsider.String(), "outsider").Replace(text)
}

// room has one admin and two members.
func room(change func(*group.Snapshot)) group.Snapshot {
	g := storetest.NewGroup(admin)
	s, _ := g.Start()
	for i, u := range []group.UserID{second, member} {
		s.Members = append(s.Members, group.Member{User: u, Role: group.RoleMember, JoinedAt: start.Add(time.Duration(i+1) * time.Hour)})
	}
	if change != nil {
		change(&s)
	}
	return s
}

func describe(events []*group.Event) string {
	var out []string
	for _, e := range events {
		text := "by " + e.ActorId + ": "
		switch {
		case e.GetCreated() != nil:
			text += "created with " + strings.Join(e.GetCreated().MemberIds, "+")
		case e.GetMembersAdded() != nil:
			text += "added " + strings.Join(e.GetMembersAdded().UserIds, "+")
		case e.GetMembersRemoved() != nil:
			text += fmt.Sprintf("removed %s left=%t", strings.Join(e.GetMembersRemoved().UserIds, "+"), e.GetMembersRemoved().Left)
		case e.GetRoleChanged() != nil:
			text += e.GetRoleChanged().UserId + " is " + e.GetRoleChanged().Role.String()
		case e.GetInfoChanged() != nil:
			text += "info " + e.GetInfoChanged().Name + "/" + e.GetInfoChanged().Description
		case e.GetPolicyChanged() != nil:
			p := e.GetPolicyChanged()
			text += fmt.Sprintf("policies %v %v %v", p.SendPolicy, p.EditInfoPolicy, p.AddMembersPolicy)
		case e.GetDeleted() != nil:
			text += "deleted"
		}
		out = append(out, names(text))
	}
	return strings.Join(out, ", ")
}

func TestRules(t *testing.T) {
	type action func(*group.Snapshot) ([]*group.Event, error)
	add := func(actor group.UserID, users ...group.UserID) action {
		return func(s *group.Snapshot) ([]*group.Event, error) { return s.Add(actor, users, 4, start.Add(time.Hour*9)) }
	}
	remove := func(actor, target group.UserID) action {
		return func(s *group.Snapshot) ([]*group.Event, error) { return s.Remove(actor, target) }
	}
	role := func(actor, target group.UserID, r group.Role) action {
		return func(s *group.Snapshot) ([]*group.Event, error) { return s.SetRole(actor, target, r) }
	}
	rename := func(actor group.UserID, name string) action {
		return func(s *group.Snapshot) ([]*group.Event, error) {
			n := logging.NewSecret(name)
			return s.SetInfo(actor, group.InfoChange{Name: &n})
		}
	}
	silence := func(actor group.UserID) action {
		return func(s *group.Snapshot) ([]*group.Event, error) {
			p := group.PolicyAdmins
			return s.SetPolicies(actor, group.PolicyChange{Send: &p})
		}
	}
	openAdding := func(s *group.Snapshot) { s.AddMembersPolicy = group.PolicyAll }
	closeInfo := func(s *group.Snapshot) { s.EditInfoPolicy = group.PolicyAdmins }
	twoAdmins := func(s *group.Snapshot) { s.Members[2].Role = group.RoleAdmin }
	alone := func(s *group.Snapshot) { s.Members = s.Members[:1] }
	const policies = "by admin: policies POLICY_ADMINS POLICY_ALL_MEMBERS POLICY_ADMINS"

	for name, tt := range map[string]struct {
		room    func(*group.Snapshot)
		do      action
		refused group.Code
		events  string
	}{
		"admin adds":                      {nil, add(admin, outsider), "", "by admin: added outsider"},
		"member adds":                     {nil, add(member, outsider), group.Forbidden, ""},
		"member adds when all may":        {openAdding, add(member, outsider), "", "by member: added outsider"},
		"outsider adds when all may":      {openAdding, add(outsider, outsider), group.NotFound, ""},
		"adding twice":                    {nil, add(admin, outsider, outsider, member), "", "by admin: added outsider"},
		"adding members":                  {nil, add(admin, second, member), "", ""},
		"no room for both":                {nil, add(admin, outsider, storetest.NewUser()), group.GroupFull, ""},
		"admin removes":                   {nil, remove(admin, member), "", "by admin: removed member left=false"},
		"member removes":                  {nil, remove(member, second), group.Forbidden, ""},
		"outsider removes":                {nil, remove(outsider, second), group.NotFound, ""},
		"removing someone gone":           {nil, remove(admin, outsider), "", ""},
		"member leaves":                   {nil, remove(member, member), "", "by member: removed member left=true"},
		"leaving twice":                   {nil, remove(outsider, outsider), "", ""},
		"last admin leaves":               {nil, remove(admin, admin), "", "by admin: removed admin left=true, by : second is ROLE_ADMIN"},
		"one of two admins leaves":        {twoAdmins, remove(admin, admin), "", "by admin: removed admin left=true"},
		"last member leaves":              {alone, remove(admin, admin), "", "by admin: removed admin left=true, by admin: deleted"},
		"admin promotes":                  {nil, role(admin, member, group.RoleAdmin), "", "by admin: member is ROLE_ADMIN"},
		"admin demotes":                   {twoAdmins, role(admin, member, group.RoleMember), "", "by admin: member is ROLE_MEMBER"},
		"same role":                       {nil, role(admin, member, group.RoleMember), "", ""},
		"member promotes":                 {nil, role(member, member, group.RoleAdmin), group.Forbidden, ""},
		"outsider promotes":               {nil, role(outsider, outsider, group.RoleAdmin), group.NotFound, ""},
		"promoting an outsider":           {nil, role(admin, outsider, group.RoleAdmin), group.NotFound, ""},
		"last admin steps back":           {nil, role(admin, admin, group.RoleMember), group.LastAdmin, ""},
		"admin steps back":                {twoAdmins, role(admin, admin, group.RoleMember), "", "by admin: admin is ROLE_MEMBER"},
		"stepping back twice":             {nil, role(member, member, group.RoleMember), "", ""},
		"member renames":                  {nil, rename(member, "Goa"), "", "by member: info Goa/Two\nlines"},
		"member renames, admins only":     {closeInfo, rename(member, "Goa"), group.Forbidden, ""},
		"admin renames, admins only":      {closeInfo, rename(admin, "Goa"), "", "by admin: info Goa/Two\nlines"},
		"outsider renames":                {nil, rename(outsider, "Goa"), group.NotFound, ""},
		"same name":                       {nil, rename(admin, "Trip"), "", ""},
		"admin sets policies":             {nil, silence(admin), "", policies},
		"member sets policies":            {nil, silence(member), group.Forbidden, ""},
		"outsider sets policies":          {nil, silence(outsider), group.NotFound, ""},
		"same policies":                   {func(s *group.Snapshot) { s.SendPolicy = group.PolicyAdmins }, silence(admin), "", ""},
		"account of the admin deleted":    {nil, func(s *group.Snapshot) ([]*group.Event, error) { return s.RemoveDeletedUser(admin), nil }, "", "by : removed admin left=true, by : second is ROLE_ADMIN"},
		"account of an outsider gone":     {nil, func(s *group.Snapshot) ([]*group.Event, error) { return s.RemoveDeletedUser(outsider), nil }, "", ""},
		"account of the last one is gone": {alone, func(s *group.Snapshot) ([]*group.Event, error) { return s.RemoveDeletedUser(admin), nil }, "", "by : removed admin left=true, by : deleted"},
	} {
		t.Run(name, func(t *testing.T) {
			before := room(tt.room)
			after := before.Clone()
			events, err := tt.do(&after)
			var refusal *group.Refusal
			if errors.As(err, &refusal) != (tt.refused != "") || refusal != nil && refusal.Code != tt.refused {
				t.Fatalf("got %v, want %q", err, tt.refused)
			}
			if got := describe(events); got != tt.events {
				t.Errorf("events: %q, want %q", got, tt.events)
			}
			if len(events) == 0 && !reflect.DeepEqual(before, after) {
				t.Error("changed without an event")
			}
			if len(events) > 0 && reflect.DeepEqual(before, after) {
				t.Error("an event without a change")
			}
			admins := slices.ContainsFunc(after.Members, func(m group.Member) bool { return m.Role == group.RoleAdmin })
			if !admins && !after.Deleted {
				t.Error("no admin is left")
			}
		})
	}
}

func TestStart(t *testing.T) {
	s, event := storetest.NewGroup(member, second, admin).Start()
	if got := describe([]*group.Event{event}); got != "by member: created with admin+second+member" {
		t.Error(got)
	}
	if role, err := s.RoleOf(member); role != group.RoleAdmin || err != nil {
		t.Errorf("creator: %v, %v", role, err)
	}
	if role, _ := s.RoleOf(admin); role != group.RoleMember {
		t.Errorf("another: %v", role)
	}
}

// Nothing that a group is printed with may show its texts.
func TestTextsAreHidden(t *testing.T) {
	s := room(nil)
	g := storetest.NewGroup(admin)
	if out := fmt.Sprintf("%v %+v %#v %+v", s, s, s, g); strings.Contains(out, "Trip") || strings.Contains(out, "lines") {
		t.Errorf("shows the name or description: %s", out)
	}
}
