package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/account"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/user/internal/user"
)

const (
	maxProfiles = 100
	maxContacts = 1000
)

type profileAnswer struct {
	UserID       string       `json:"user_id"`
	DisplayName  string       `json:"display_name"`
	About        string       `json:"about"`
	AvatarFileID *user.FileID `json:"avatar_file_id"`
	Phone        string       `json:"phone,omitempty"` // only in the user's own
}

func newProfile(p user.Profile) profileAnswer {
	return profileAnswer{UserID: p.ID.String(), DisplayName: p.DisplayName, About: p.About, AvatarFileID: p.Avatar}
}

func writeMe(w http.ResponseWriter, a user.Account, n user.Number) {
	body := newProfile(a.Profile())
	body.Phone = n.Reveal()
	writeJSON(w, http.StatusOK, body)
}

func (a *api) me(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	account, number, err := a.Accounts.Me(r.Context(), c.User)
	if err != nil {
		return err
	}
	writeMe(w, account, number)
	return nil
}

func (a *api) updateMe(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	var body struct {
		DisplayName  *string         `json:"display_name"`
		About        *string         `json:"about"`
		AvatarFileID json.RawMessage `json:"avatar_file_id"` // absent and null differ
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	change := account.ProfileChange{DisplayName: body.DisplayName, About: body.About}
	if body.AvatarFileID != nil {
		var text *string
		if json.Unmarshal(body.AvatarFileID, &text) != nil {
			return user.Refuse(user.Invalid, "avatar_file_id must be a UUID or null.")
		}
		var avatar *user.FileID
		if text != nil {
			id, err := parse[user.FileID](*text, "avatar_file_id")
			if err != nil {
				return err
			}
			avatar = &id
		}
		change.Avatar = &avatar
	}
	account, number, err := a.Accounts.UpdateProfile(r.Context(), c.User, change)
	if err != nil {
		return err
	}
	writeMe(w, account, number)
	return nil
}

func (a *api) profiles(w http.ResponseWriter, r *http.Request, _ user.Caller) error {
	texts := strings.Split(r.URL.Query().Get("ids"), ",")
	if len(texts) > maxProfiles {
		return user.Refuse(user.Invalid, "ids can have up to 100 ids.")
	}
	ids := make([]user.ID, len(texts))
	for i, text := range texts {
		var err error
		if ids[i], err = parse[user.ID](text, "ids"); err != nil {
			return err
		}
	}
	list, err := a.Accounts.ProfilesOf(r.Context(), ids)
	if err != nil {
		return err
	}
	answer := make([]profileAnswer, len(list))
	for i, p := range list {
		answer[i] = newProfile(p)
	}
	writeJSON(w, http.StatusOK, map[string]any{"profiles": answer})
	return nil
}

func (a *api) devices(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	list, err := a.Devices.List(r.Context(), c.User)
	if err != nil {
		return err
	}
	type deviceAnswer struct {
		DeviceID       string          `json:"device_id"`
		Kind           user.DeviceKind `json:"kind"`
		Name           string          `json:"name"`
		LinkedAtMS     int64           `json:"linked_at_ms"`
		LastActiveAtMS int64           `json:"last_active_at_ms"`
		Current        bool            `json:"current"`
	}
	answer := make([]deviceAnswer, len(list))
	for i, d := range list {
		answer[i] = deviceAnswer{d.ID.String(), d.Kind, d.Name, d.CreatedAt.UnixMilli(), d.LastActiveAt.UnixMilli(), d.ID == c.Device}
	}
	writeJSON(w, http.StatusOK, map[string]any{"devices": answer})
	return nil
}

func (a *api) removeDevice(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	id, err := parse[user.DeviceID](r.PathValue("device_id"), "device_id")
	if err != nil {
		return err
	}
	err = a.Devices.Remove(r.Context(), c, id)
	if err == nil && c.Kind == user.Web {
		a.clearCookies(w) // it can only have removed itself
	}
	return noContent(w, err)
}

func (a *api) requestDeletion(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	sent, err := a.Accounts.RequestDeletion(r.Context(), c)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusAccepted, challengeAnswer{sent.Challenge.String(), sent.ExpiresAt.UnixMilli()})
	return nil
}

func (a *api) deleteAccount(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	var body struct {
		ChallengeID string `json:"challenge_id"`
		Code        string `json:"code"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	challenge, err := parse[user.ChallengeID](body.ChallengeID, "challenge_id")
	if err != nil {
		return err
	}
	code, err := readCode(body.Code)
	if err != nil {
		return err
	}
	return noContent(w, a.Accounts.Delete(r.Context(), c, challenge, code))
}

func (a *api) blocks(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	blocked, err := a.Accounts.Blocks(r.Context(), c.User)
	if err != nil {
		return err
	}
	if blocked == nil {
		blocked = []user.ID{} // [] and not null
	}
	writeJSON(w, http.StatusOK, map[string]any{"blocked": blocked})
	return nil
}

func (a *api) block(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	return a.setBlocked(w, r, c, true)
}

func (a *api) unblock(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	return a.setBlocked(w, r, c, false)
}

func (a *api) setBlocked(w http.ResponseWriter, r *http.Request, c user.Caller, blocked bool) error {
	other, err := parse[user.ID](r.PathValue("user_id"), "user_id")
	if err != nil {
		return err
	}
	return noContent(w, a.Accounts.SetBlocked(r.Context(), c.User, other, blocked))
}

func (a *api) matchContacts(w http.ResponseWriter, r *http.Request, c user.Caller) error {
	var body struct {
		Phones []string `json:"phones"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	if len(body.Phones) > maxContacts {
		return user.Refuse(user.Invalid, "phones can have up to 1000 numbers.")
	}
	found, left, err := a.Accounts.MatchContacts(r.Context(), c.User, body.Phones)
	if err != nil {
		return err
	}
	type match struct {
		Phone        string       `json:"phone"`
		UserID       string       `json:"user_id"`
		AvatarFileID *user.FileID `json:"avatar_file_id"`
	}
	matches := make([]match, len(found))
	for i, f := range found {
		matches[i] = match{f.Sent, f.User.String(), f.Avatar}
	}
	writeJSON(w, http.StatusOK, map[string]any{"matches": matches, "checks_left": left})
	return nil
}
