package httpapi_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/livekit/protocol/auth"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/calltest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	key        = "chatapp"
	secret     = "secret-7f3k-not-for-logs-0123456789"
	credential = "credential-9x2-not-for-logs"
	rubbish    = "rubbish-4q8-not-for-logs"
)

type service struct {
	err    error
	active *call.Active
	events []string
}

func (s *service) Active(context.Context, call.UserID, call.GroupID) (*call.Active, error) {
	return s.active, s.err
}

func (s *service) Renew(context.Context, call.Device, call.ID) (*call.Access, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &call.Access{ICE: &call.ICE{URLs: []string{"turn:x"}, Username: "name", Credential: logging.NewSecret(credential), Expires: time.UnixMilli(5)}}, nil
}

func (s *service) ParticipantJoined(_ context.Context, id call.ID, v call.Participant) error {
	s.events = append(s.events, "joined "+id.String()+" "+v.User.String()+" "+v.Session)
	return s.err
}

func (s *service) ParticipantLeft(_ context.Context, id call.ID, v call.Participant) error {
	s.events = append(s.events, "left "+id.String()+" "+v.User.String()+" "+v.Session)
	return s.err
}

func (s *service) RoomFinished(_ context.Context, id call.ID) error {
	s.events = append(s.events, "finished "+id.String())
	return s.err
}

func setup(t *testing.T) (*service, http.Handler) {
	s, logs := &service{}, &bytes.Buffer{}
	t.Cleanup(func() {
		for _, private := range []string{secret, credential, rubbish} {
			if strings.Contains(logs.String(), private) {
				t.Errorf("the logs show %q", private)
			}
		}
	})
	return s, httpapi.New(s, key, logging.NewSecret(secret), logging.New(logs, logging.Options{}))
}

func TestAnswers(t *testing.T) {
	t.Parallel()
	s, h := setup(t)
	d, id, u := calltest.NewDevice(calltest.NewUser()), calltest.NewCall(), calltest.NewUser()
	running := &call.Active{Call: id, Caller: d.User, Video: true, Participants: []call.UserID{u}}
	login := http.Header{"X-User-Id": {d.User.String()}, "X-Device-Id": {d.ID.String()}}
	twice := http.Header{"X-User-Id": {u.String(), d.User.String()}, "X-Device-Id": {d.ID.String()}}
	active, access := "/v1/calls/active?group_id="+uuid.NewString(), "/v1/calls/"+id.String()+"/access"
	for name, tt := range map[string]struct {
		path   string
		header http.Header
		active *call.Active
		err    error
		status int
		body   string
	}{
		"no call": {path: active, header: login, status: 200, body: `{"call":null}`},
		"a call": {path: active, header: login, active: running, status: 200,
			body: `{"call":{"call_id":"` + id.String() + `","caller_id":"` + d.User.String() + `","video":true,"participants":["` + u.String() + `"]}}`},
		"nobody in it yet": {path: active, header: login, active: &call.Active{}, status: 200, body: `"participants":[]`},
		"not a member":     {path: active, header: login, err: call.ErrNotAllowed, status: 403, body: `"code":"forbidden"`},
		"no group":         {path: "/v1/calls/active", header: login, status: 400, body: `"code":"invalid"`},
		"access": {path: access, header: login, status: 200,
			body: `{"access":{"ice":{"servers":[{"urls":["turn:x"],"username":"name","credential":"` + credential + `"}],"expires_at_ms":5}}}`},
		"not in the call": {path: access, header: login, err: call.ErrNotFound, status: 404, body: `"code":"not_found"`},
		"bad id":          {path: "/v1/calls/x/access", header: login, status: 400, body: `"code":"invalid"`},
		"no login":        {path: access, status: 401, body: `"code":"unauthenticated"`},
		"two logins":      {path: access, header: twice, status: 401, body: `"code":"unauthenticated"`},
		"down":            {path: access, header: login, err: errors.New("redis is away"), status: 503, body: `"retry_after_ms":1000`},
		"another path":    {path: "/v1/calls", header: login, status: 404, body: `"code":"not_found"`},
	} {
		s.err, s.active = tt.err, tt.active
		r := httptest.NewRequest("GET", tt.path, nil)
		r.Header = tt.header.Clone()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tt.status || !strings.Contains(w.Body.String(), tt.body) || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("%s: %d %s", name, w.Code, w.Body)
		}
	}
}

func sign(t *testing.T, secret, body string, valid time.Duration) string {
	t.Helper()
	sum := sha256.Sum256([]byte(body))
	token, err := auth.NewAccessToken(key, secret).SetValidFor(valid).SetSha256(base64.StdEncoding.EncodeToString(sum[:])).ToJWT()
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func TestWebhook(t *testing.T) {
	t.Parallel()
	s, h := setup(t)
	post := func(body, token string) int {
		s.events = nil
		r := httptest.NewRequest("POST", "/internal/livekit/webhook", strings.NewReader(body))
		r.Header.Set("Authorization", token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	id, u := calltest.NewCall().String(), calltest.NewUser().String()
	event := func(kind, room, identity string) string {
		return `{"event":"` + kind + `","room":{"name":"` + room + `"},"participant":{"sid":"PA_1","identity":"` + identity + `","joinedAtMs":"5"},"newField":1}`
	}
	for name, tt := range map[string]struct{ body, want string }{
		"joined":       {event("participant_joined", id, u), "joined " + id + " " + u + " PA_1"},
		"left":         {event("participant_left", id, u), "left " + id + " " + u + " PA_1"},
		"finished":     {`{"event":"room_finished","room":{"name":"` + id + `"}}`, "finished " + id},
		"other event":  {event("track_published", id, u), ""},
		"other room":   {event("participant_joined", "lobby", u), ""},
		"other person": {event("participant_joined", id, "robot"), ""},
	} {
		if status := post(tt.body, sign(t, secret, tt.body, time.Minute)); status != 200 || strings.Join(s.events, ",") != tt.want {
			t.Errorf("%s: status %d, events %v", name, status, s.events)
		}
	}
	body := event("participant_joined", id, u)
	s.err = errors.New("redis is away")
	if status := post(body, sign(t, secret, body, time.Minute)); status != 503 {
		t.Errorf("a failure must be repeated: %d", status)
	}
	s.err = nil

	// Everybody in a call has a token that is signed with the same key.
	yes := true
	guest, err := auth.NewAccessToken(key, secret).SetIdentity(u).SetVideoGrant(&auth.VideoGrant{RoomJoin: true, Room: id, CanPublish: &yes}).ToJWT()
	if err != nil {
		t.Fatal(err)
	}
	for name, token := range map[string]string{
		"no token":            "",
		"rubbish":             rubbish,
		"another secret":      sign(t, rubbish+rubbish, body, time.Minute),
		"another body":        sign(t, secret, body+" ", time.Minute),
		"a token for joining": guest,
	} {
		if status := post(body, token); status != 401 || s.events != nil {
			t.Errorf("%s: status %d, events %v", name, status, s.events)
		}
	}
	if status := post(rubbish, sign(t, secret, rubbish, time.Minute)); status != 401 {
		t.Errorf("not JSON: %d", status)
	}
	large := strings.Repeat(" ", 1<<20) + body
	if status := post(large, sign(t, secret, large, time.Minute)); status != 401 {
		t.Errorf("large: %d", status)
	}
}
