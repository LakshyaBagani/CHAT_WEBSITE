package access

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGuard(t *testing.T) {
	const good = Token("a-secret-for-the-tests")
	inside := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	for name, c := range map[string]struct {
		guard, signed Token
		want          int
	}{
		"right":        {good, good, http.StatusNoContent},
		"wrong":        {good, "another-secret-token", http.StatusUnauthorized},
		"none":         {good, "", http.StatusUnauthorized},
		"no secret":    {"", "", http.StatusUnauthorized},
		"short secret": {"short", "short", http.StatusUnauthorized},
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		if c.signed != "" {
			c.signed.Sign(r)
		}
		w := httptest.NewRecorder()
		if c.guard.Guard(inside).ServeHTTP(w, r); w.Code != c.want {
			t.Errorf("%s: got %d, want %d", name, w.Code, c.want)
		}
	}
	if good.Check() != nil || Token("short").Check() == nil {
		t.Error("the check of the length is wrong")
	}
}
