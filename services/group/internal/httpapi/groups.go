package httpapi

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	maxName        = 100 // characters
	maxDescription = 512
	maxListed      = 100
	maxAdded       = 256
)

type groupAnswer struct {
	GroupID          string       `json:"group_id"`
	Name             string       `json:"name"`
	Description      string       `json:"description"`
	SendPolicy       group.Policy `json:"send_policy"`
	EditInfoPolicy   group.Policy `json:"edit_info_policy"`
	AddMembersPolicy group.Policy `json:"add_members_policy"`
	Version          int64        `json:"version"`
	MemberCount      int          `json:"member_count"`
	CreatedAtMS      int64        `json:"created_at_ms"`
}

func writeGroup(w http.ResponseWriter, status int, s group.Snapshot, err error) error {
	if err == nil {
		writeJSON(w, status, groupAnswer{s.ID.String(), s.Name.Reveal(), s.Description.Reveal(), s.SendPolicy, s.EditInfoPolicy,
			s.AddMembersPolicy, s.Version, len(s.Members), s.CreatedAt.UnixMilli()})
	}
	return err
}

func readName(text string) (logging.Content, error) {
	name := strings.TrimSpace(text)
	if n := utf8.RuneCountInString(name); n < 1 || n > maxName || strings.ContainsFunc(name, unicode.IsControl) {
		return logging.Content{}, group.Refuse(group.Invalid, "name must have 1 to 100 characters.")
	}
	return logging.NewSecret(name), nil
}

// readDescription allows line breaks.
func readDescription(text string) (logging.Content, error) {
	description := strings.TrimSpace(text)
	bad := func(r rune) bool { return unicode.IsControl(r) && r != '\n' }
	if utf8.RuneCountInString(description) > maxDescription || strings.ContainsFunc(description, bad) {
		return logging.Content{}, group.Refuse(group.Invalid, "description can have up to 512 characters.")
	}
	return logging.NewSecret(description), nil
}

func readUsers(texts []string, field string, limit int) ([]group.UserID, error) {
	if len(texts) < 1 || len(texts) > limit {
		return nil, group.Refuse(group.Invalid, fmt.Sprintf("%s must have 1 to %d ids.", field, limit))
	}
	ids := make([]group.UserID, len(texts))
	for i, text := range texts {
		var err error
		if ids[i], err = parse[group.UserID](text, field); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

func (a *api) create(w http.ResponseWriter, r *http.Request, caller group.UserID) error {
	request, err := parse[group.RequestID](r.Header.Get("Idempotency-Key"), "The header Idempotency-Key")
	if err != nil {
		return err
	}
	var body struct {
		Name        string   `json:"name"`
		Description string   `json:"description"`
		MemberIDs   []string `json:"member_ids"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	name, err := readName(body.Name)
	if err != nil {
		return err
	}
	description, err := readDescription(body.Description)
	if err != nil {
		return err
	}
	members, err := readUsers(body.MemberIDs, "member_ids", group.MaxMembers-1)
	if err != nil {
		return err
	}
	s, err := a.groups.Create(r.Context(), caller, group.CreateRequest{Request: request, Name: name, Description: description, Members: members})
	return writeGroup(w, http.StatusCreated, s, err)
}

func (a *api) list(w http.ResponseWriter, r *http.Request, caller group.UserID) error {
	limit, after := maxListed, group.ID{}
	if text := r.URL.Query().Get("limit"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil || n < 1 || n > maxListed {
			return group.Refuse(group.Invalid, "limit must be 1 to 100.")
		}
		limit = n
	}
	if text := r.URL.Query().Get("after"); text != "" {
		var err error
		if after, err = parse[group.ID](text, "after"); err != nil {
			return err
		}
	}
	list, err := a.groups.List(r.Context(), caller, after, limit+1) // one more tells whether there is a next page
	if err != nil {
		return err
	}
	type summary struct {
		GroupID     string     `json:"group_id"`
		Name        string     `json:"name"`
		Version     int64      `json:"version"`
		MemberCount int        `json:"member_count"`
		Role        group.Role `json:"role"`
	}
	var answer struct {
		Groups []summary `json:"groups"`
		Next   string    `json:"next,omitempty"` // absent on the last page
	}
	if len(list) > limit {
		list = list[:limit]
		answer.Next = list[limit-1].ID.String()
	}
	answer.Groups = make([]summary, len(list))
	for i, g := range list {
		answer.Groups[i] = summary{g.ID.String(), g.Name.Reveal(), g.Version, g.MemberCount, g.Role}
	}
	writeJSON(w, http.StatusOK, answer)
	return nil
}

func (a *api) get(w http.ResponseWriter, r *http.Request, caller group.UserID, id group.ID) error {
	s, err := a.groups.Get(r.Context(), caller, id)
	return writeGroup(w, http.StatusOK, s, err)
}

func (a *api) members(w http.ResponseWriter, r *http.Request, caller group.UserID, id group.ID) error {
	s, err := a.groups.Get(r.Context(), caller, id)
	if err != nil {
		return err
	}
	type member struct {
		UserID   string     `json:"user_id"`
		Role     group.Role `json:"role"`
		JoinedAt int64      `json:"joined_at_ms,omitempty"` // the messages before that did not go to the member
	}
	members := make([]member, len(s.Members))
	for i, m := range s.Members {
		members[i] = member{UserID: m.User.String(), Role: m.Role}
		if a.options.JoinTimes {
			members[i].JoinedAt = m.JoinedAt.UnixMilli()
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": s.Version, "members": members})
	return nil
}

func (a *api) setInfo(w http.ResponseWriter, r *http.Request, caller group.UserID, id group.ID) error {
	var body struct {
		Name        *string `json:"name"`
		Description *string `json:"description"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	var change group.InfoChange
	if body.Name != nil {
		name, err := readName(*body.Name)
		if err != nil {
			return err
		}
		change.Name = &name
	}
	if body.Description != nil {
		description, err := readDescription(*body.Description)
		if err != nil {
			return err
		}
		change.Description = &description
	}
	s, err := a.groups.SetInfo(r.Context(), caller, id, change)
	return writeGroup(w, http.StatusOK, s, err)
}

func (a *api) setPolicies(w http.ResponseWriter, r *http.Request, caller group.UserID, id group.ID) error {
	var body struct {
		Send       *group.Policy `json:"send_policy"`
		EditInfo   *group.Policy `json:"edit_info_policy"`
		AddMembers *group.Policy `json:"add_members_policy"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	for _, p := range []*group.Policy{body.Send, body.EditInfo, body.AddMembers} {
		if p != nil && *p != group.PolicyAll && *p != group.PolicyAdmins {
			return group.Refuse(group.Invalid, "A policy must be all or admins.")
		}
	}
	s, err := a.groups.SetPolicies(r.Context(), caller, id, group.PolicyChange(body))
	return writeGroup(w, http.StatusOK, s, err)
}

func (a *api) addMembers(w http.ResponseWriter, r *http.Request, caller group.UserID, id group.ID) error {
	var body struct {
		UserIDs []string `json:"user_ids"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	users, err := readUsers(body.UserIDs, "user_ids", maxAdded)
	if err != nil {
		return err
	}
	s, err := a.groups.Add(r.Context(), caller, id, users)
	return writeGroup(w, http.StatusOK, s, err)
}

func (a *api) removeMember(w http.ResponseWriter, r *http.Request, caller group.UserID, id group.ID) error {
	target, err := parse[group.UserID](r.PathValue("user_id"), "user_id")
	if err != nil {
		return err
	}
	return noContent(w, a.groups.Remove(r.Context(), caller, id, target))
}

func (a *api) setRole(w http.ResponseWriter, r *http.Request, caller group.UserID, id group.ID) error {
	target, err := parse[group.UserID](r.PathValue("user_id"), "user_id")
	if err != nil {
		return err
	}
	var body struct {
		Role group.Role `json:"role"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	if body.Role != group.RoleMember && body.Role != group.RoleAdmin {
		return group.Refuse(group.Invalid, "role must be member or admin.")
	}
	return noContent(w, a.groups.SetRole(r.Context(), caller, id, target, body.Role))
}
