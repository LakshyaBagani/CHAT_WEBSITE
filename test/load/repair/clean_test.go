package repair

import (
	"strings"
	"testing"
)

func TestClean(t *testing.T) {
	jwt := "eyJ" + strings.Repeat("a", 20) + "." + strings.Repeat("b", 30) + "." + strings.Repeat("c", 20)
	for _, x := range []struct{ name, in, want string }{
		{"plain", "chat: exited (137) 12 seconds ago", "chat: exited (137) 12 seconds ago"},
		{"settings", "REDIS_PASSWORD=hunter2 LEVEL=info", "REDIS_PASSWORD=[removed] LEVEL=info"},
		{"JSON", `{"api_key": "abc def", "msg": "ok"}`, `{"api_key": [removed], "msg": "ok"}`},
		{"a flag", "run --token abc123 --level info", "run --token [removed] --level info"},
		{"a header", "Authorization: Bearer abc.def", "Authorization: Bearer [removed]"},
		{"a word that is no secret", "the token expired", "the token expired"},
		{"an address", "postgres://admin:pw@db:5432/x", "postgres://[removed]db:5432/x"},
		{"a key of AWS", "AKIA" + strings.Repeat("Q", 16) + " used", "[removed] used"},
		{"an account of AWS", "arn:aws:iam::123456789012:role/x", "arn:aws:iam::[removed]:role/x"},
		{"a token of a user", "got " + jwt, "got [removed]"},
		{"a person", "someone@example.com +4915112345678", "[removed] [removed]"},
		{"a private key", "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----\nend", "[removed]\nend"},
		{"half a private key", "x -----BEGIN RSA PRIVATE KEY-----\nabc", "x [removed]"},
		{"an image", "sha256:" + strings.Repeat("ab", 32), "sha256:abababababab[removed]"},
		{"something random", strings.Repeat("0123abcd", 8), "[removed]"},
		{"colours and bells", "\x1b[31mred\x1b[0m\a\x00\x1b]0;title\a end\xff", "red end?"},
	} {
		if got := clean(x.in); got != x.want {
			t.Errorf("%s: %q", x.name, got)
		}
	}
	long := clean(strings.Repeat("ä line\n", 5000) + "the end")
	if len(long) > longestText+5 || !strings.HasSuffix(long, "the end") || !strings.HasPrefix(long, "…") {
		t.Errorf("%d bytes: %q", len(long), long[:20])
	}
}
