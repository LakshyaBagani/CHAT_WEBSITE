package devpush

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

func TestTheLast100PushesAreShown(t *testing.T) {
	o := NewOutbox(time.Now)
	for i := range 105 {
		platform := notification.Android
		if i%2 == 1 {
			platform = notification.IOS
		}
		if err := o.For(platform).Send(t.Context(), notification.Push{Token: logging.NewSecret(fmt.Sprint(i)), Kind: notification.Alert}); err != nil {
			t.Fatal(err)
		}
	}
	w := httptest.NewRecorder()
	o.ServeHTTP(w, httptest.NewRequest("GET", "/dev/pushes", nil))
	var answer struct{ Pushes []sent }
	if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	if n := len(answer.Pushes); n != 100 || answer.Pushes[0].Token != "5" || answer.Pushes[0].Platform != notification.IOS || answer.Pushes[99].Token != "104" {
		t.Errorf("%d pushes: %v", n, answer.Pushes)
	}
}
