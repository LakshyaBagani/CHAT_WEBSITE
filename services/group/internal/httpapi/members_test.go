package httpapi_test

import (
	"fmt"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/httpapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/storetest"
)

// The list of members says when they joined, but only if this is turned on.
func TestMembersSayWhenTheyJoined(t *testing.T) {
	at := time.UnixMilli(1_800_000_000_123).UTC()
	creator, member := group.UserID{UUID: uuid.New()}, group.UserID{UUID: uuid.New()}
	store := &storetest.Fake{}
	s, err := store.Create(t.Context(), group.NewGroup{ID: group.ID{UUID: uuid.New()}, Creator: creator, Others: []group.UserID{member}, CreatedAt: at})
	if err != nil {
		t.Fatal(err)
	}
	for on, joined := range map[bool]string{false: "", true: `,"joined_at_ms":1800000000123`} {
		h := httpapi.New(group.NewService(group.Deps{Store: store}), httpapi.Options{JoinTimes: on}, slog.New(slog.DiscardHandler))
		r := httptest.NewRequest("GET", "/v1/groups/"+s.ID.String()+"/members", nil)
		r.Header.Set("X-User-Id", member.String())
		r.Header.Set("X-Device-Id", uuid.NewString())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var list []string
		for _, m := range s.Members {
			list = append(list, fmt.Sprintf(`{"user_id":"%s","role":"%s"%s}`, m.User, m.Role, joined))
		}
		want := fmt.Sprintf(`{"members":[%s],"version":%d}`, strings.Join(list, ","), s.Version)
		if got := strings.TrimSpace(w.Body.String()); w.Code != 200 || got != want {
			t.Errorf("with join times %v: %d %s, want %s", on, w.Code, got, want)
		}
	}
}
