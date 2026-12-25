package notification_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

func TestWhichTokensAreTaken(t *testing.T) {
	for name, tt := range map[string]struct {
		platform    notification.Platform
		token, voip string
		ok          bool
	}{
		"android":              {notification.Android, "abc:DEF_1-2", "", true},
		"android empty":        {notification.Android, "", "", false},
		"android with spaces":  {notification.Android, "a b", "", false},
		"android too long":     {notification.Android, strings.Repeat("a", 4097), "", false},
		"iphone":               {notification.IOS, "00ffAA", "12", true},
		"iphone without calls": {notification.IOS, "00ff", "", true},
		"iphone other path":    {notification.IOS, "../x", "", false},
		"iphone bad voip":      {notification.IOS, "00ff", "zz", false},
		"other phone":          {"web", "00ff", "", false},
	} {
		t.Run(name, func(t *testing.T) {
			s := notification.NewSettings(&storetest.Fake{}, func() {}, time.Now)
			err := s.SetPhone(t.Context(), storetest.NewID[notification.UserID](), notification.Phone{
				Device: storetest.NewID[notification.DeviceID](), Platform: tt.platform,
				Token: logging.NewSecret(tt.token), Voip: logging.NewSecret(tt.voip)})
			var refusal *notification.Refusal
			if (err == nil) != tt.ok || err != nil && (!errors.As(err, &refusal) || refusal.Code != notification.Invalid) {
				t.Errorf("got %v", err)
			}
		})
	}
}

// chatLog plays Chat.
type chatLog struct {
	mu      sync.Mutex
	down    bool
	refuse  map[notification.UserID]bool // RETRY for these
	entries []notification.MuteEntry
}

func (l *chatLog) Append(_ context.Context, list []notification.MuteEntry) ([]bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.down {
		return nil, errors.New("chat is down")
	}
	saved := make([]bool, len(list))
	for i, e := range list {
		if saved[i] = !l.refuse[e.User]; saved[i] {
			l.entries = append(l.entries, e)
		}
	}
	return saved, nil
}

func TestMutesReachChat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, chat := &storetest.Fake{}, &chatLog{down: true, refuse: map[notification.UserID]bool{}}
		sync := notification.NewMuteSync(store, chat, slog.New(slog.DiscardHandler), time.Now)
		settings := notification.NewSettings(store, sync.Wake, time.Now)
		ctx, stop := context.WithCancel(t.Context())
		stopped := make(chan struct{})
		go func() { sync.Run(ctx); close(stopped) }()
		u, c := storetest.NewID[notification.UserID](), notification.Chat{Kind: notification.Group, ID: storetest.NewID[notification.ChatID]()}

		until, err := settings.Mute(ctx, u, c, notification.EightHours)
		if err != nil || until.Sub(time.Now()) != 8*time.Hour {
			t.Fatal(until, err) // it works although Chat is down
		}
		synctest.Wait()
		chat.mu.Lock()
		chat.down = false
		chat.mu.Unlock()
		time.Sleep(6 * time.Second)
		if err := settings.Unmute(ctx, u, c); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // at once, not after 5 seconds
		if _, err := settings.Mute(ctx, u, c, notification.Always); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(chat.entries) != 3 {
			t.Fatalf("%d entries", len(chat.entries))
		}
		ids := map[uuid.UUID]bool{}
		for i, want := range []int64{until.UnixMilli(), 0, -1} {
			e := chat.entries[i]
			ids[e.ID] = true
			if e.Until != want || e.User != u || e.Chat != c {
				t.Errorf("entry %d is %+v, want %d", i, e, want)
			}
		}
		if len(ids) != 3 {
			t.Error("changes share an id")
		}

		// One user whose shard is down does not hold up the others.
		chat.entries = nil // Run waits, so this is safe
		chat.refuse[u] = true
		if _, err := settings.Mute(ctx, u, c, notification.OneWeek); err != nil {
			t.Fatal(err)
		}
		for range 600 {
			if _, err := settings.Mute(ctx, storetest.NewID[notification.UserID](), c, notification.OneWeek); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(chat.entries) != 600 {
			t.Errorf("%d of 600 entries", len(chat.entries))
		}
		stop()
		<-stopped
	})
}
