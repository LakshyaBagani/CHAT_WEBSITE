package notification_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/storetest"
)

func TestCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &storetest.Fake{}
		ctx, stop := context.WithCancel(t.Context())
		stopped := make(chan struct{})
		go func() {
			notification.NewCleanup(store, slog.New(slog.DiscardHandler), time.Now).Run(ctx)
			close(stopped)
		}()
		u := storetest.NewID[notification.UserID]()
		phone := storetest.NewPhone(notification.Android)
		for range 2500 { // more than one batch
			if err := store.RemoveDevice(ctx, u, storetest.NewID[notification.DeviceID](), time.Now()); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.RemoveDevice(ctx, u, phone.Device, time.Now()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Hour) // as long as an access token can live, and an hour more
		synctest.Wait()
		if err := store.SetPhone(ctx, u, phone, time.Now()); !errors.Is(err, notification.ErrLoggedOut) {
			t.Errorf("forgotten too early: %v", err)
		}
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		if n, _ := store.ForgetRemoved(ctx, time.Now(), 9999); n != 0 {
			t.Errorf("%d are still remembered", n)
		}
		stop()
		<-stopped
	})
}
