package turn_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/turn"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

func TestAccess(t *testing.T) {
	t.Parallel()
	u := call.UserID(uuid.MustParse("0197a1b2-0000-7000-8000-000000000001"))
	got := turn.New([]string{"turn:relay"}, logging.NewSecret("secret")).Access(u, time.Unix(1_800_000_000, 5))
	// echo -n <name> | openssl dgst -sha1 -hmac secret -binary | base64
	const name, password = "1800003600:0197a1b2-0000-7000-8000-000000000001", "QOxo26dWcyNX9A/TdfKF7pmrkao="
	if got.Username != name || got.Credential.Reveal() != password || !got.Expires.Equal(time.Unix(1_800_003_600, 0)) || got.URLs[0] != "turn:relay" {
		t.Errorf("got %+v, password %s", got, got.Credential.Reveal())
	}
	if text := fmt.Sprintf("%v %+v", got, got); strings.Contains(text, password) {
		t.Error("the password is printed")
	}
}
