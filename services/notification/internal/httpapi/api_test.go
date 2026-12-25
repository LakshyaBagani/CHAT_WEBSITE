package httpapi_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/storetest"
)

func TestAPI(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	store := &storetest.Fake{}
	var logs bytes.Buffer
	clock := func() time.Time { return now }
	api := httpapi.New(notification.NewSettings(store, func() {}, clock), slog.New(slog.NewTextHandler(&logs, nil)), clock)
	user, chat := uuid.NewString(), uuid.NewString()
	phone := http.Header{"X-User-Id": {user}, "X-Device-Id": {uuid.NewString()}, "X-Device-Kind": {"phone"}}
	web := http.Header{"X-User-Id": {user}, "X-Device-Id": {uuid.NewString()}, "X-Device-Kind": {"web"}}
	device := storetest.NewID[notification.DeviceID]()
	removed := http.Header{"X-User-Id": {user}, "X-Device-Id": {device.String()}, "X-Device-Kind": {"phone"}}
	owner, err := notification.ParseID[notification.UserID](user)
	if err == nil {
		err = store.RemoveDevice(t.Context(), owner, device, now)
	}
	if err != nil {
		t.Fatal(err)
	}
	twice := phone.Clone()
	twice.Add("X-User-Id", uuid.NewString())
	mute := func(ms int64) string {
		return fmt.Sprintf(`{"mutes":[{"chat":{"kind":"group","id":"%s"},"muted_until_ms":%d}]}`, chat, ms)
	}
	const token = "token-5d20f7"
	set := `{"platform":"android","token":"` + token + `","hide_text":true}`
	hours, week := now.Add(8*time.Hour).UnixMilli(), now.Add(168*time.Hour).UnixMilli()

	for _, step := range []struct {
		who          http.Header
		method, path string
		body         string
		status       int
		want         string // the body, or the error's code
	}{
		{phone, "PUT", "/v1/push/token", set, 204, ""},
		{phone, "PUT", "/v1/push/token", set, 204, ""},
		{web, "PUT", "/v1/push/token", set, 403, "phone_only"},
		{web, "DELETE", "/v1/push/token", "", 403, "phone_only"},
		{phone, "PUT", "/v1/push/token", `{"platform":"android"}`, 400, "invalid"},
		{phone, "PUT", "/v1/push/token", `{"token":"` + token, 400, "invalid"},
		{phone, "PUT", "/v1/push/token", `{"token":"` + strings.Repeat("x", 20<<10) + `"}`, 400, "invalid"},
		{nil, "PUT", "/v1/push/token", set, 401, "unauthenticated"},
		{twice, "GET", "/v1/mutes", "", 401, "unauthenticated"},
		{web, "GET", "/v1/mutes", "", 200, `{"mutes":[]}`},
		{web, "PUT", "/v1/mutes/group/" + chat, `{"for":"8h"}`, 200, fmt.Sprintf(`{"muted_until_ms":%d}`, hours)},
		{phone, "GET", "/v1/mutes", "", 200, mute(hours)},
		{web, "PUT", "/v1/mutes/group/" + chat, `{"for":"1w"}`, 200, fmt.Sprintf(`{"muted_until_ms":%d}`, week)},
		{web, "PUT", "/v1/mutes/group/" + chat, `{"for":"always"}`, 200, `{"muted_until_ms":-1}`},
		{phone, "GET", "/v1/mutes", "", 200, mute(-1)},
		{web, "PUT", "/v1/mutes/group/" + chat, `{"for":"2h"}`, 400, "invalid"},
		{web, "PUT", "/v1/mutes/channel/" + chat, `{"for":"8h"}`, 400, "invalid"},
		{web, "PUT", "/v1/mutes/direct/x", `{"for":"8h"}`, 400, "invalid"},
		{phone, "DELETE", "/v1/mutes/group/" + chat, "", 204, ""},
		{phone, "DELETE", "/v1/mutes/group/" + chat, "", 204, ""},
		{phone, "GET", "/v1/mutes", "", 200, `{"mutes":[]}`},
		{phone, "DELETE", "/v1/push/token", "", 204, ""},
		{phone, "DELETE", "/v1/push/token", "", 204, ""},
		{phone, "GET", "/v1/push", "", 404, "not_found"},
		{removed, "PUT", "/v1/push/token", set, 401, "unauthenticated"},
		{phone, "PUT", "/v1/push/token", set, 503, "unavailable"}, // the last one: the database is down
	} {
		if step.status == 503 {
			store.Fail(errors.New("is down"))
		}
		r := httptest.NewRequest(step.method, step.path, strings.NewReader(step.body))
		for name, values := range step.who {
			r.Header[name] = values
		}
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		got := strings.TrimSpace(w.Body.String())
		if step.status >= 400 {
			var answer struct{ Error struct{ Code string } }
			_ = json.Unmarshal(w.Body.Bytes(), &answer)
			got = answer.Error.Code
		}
		if w.Code != step.status || got != step.want {
			t.Errorf("%s %s %.60s: %d %s, want %d %s", step.method, step.path, step.body, w.Code, got, step.status, step.want)
		}
		if strings.Contains(w.Body.String(), token) {
			t.Error("the answer shows the token")
		}
	}
	if out := logs.String(); out == "" || strings.Contains(out, token) {
		t.Errorf("logs: %s", out)
	}
}
