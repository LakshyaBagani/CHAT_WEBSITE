package storetest

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// NewID makes an id of any type.
func NewID[T notification.AnyID]() T { return T(struct{ uuid.UUID }{uuid.Must(uuid.NewV7())}) }

// NewPhone makes a phone with new tokens.
func NewPhone(platform notification.Platform) notification.Phone {
	p := notification.Phone{Device: NewID[notification.DeviceID](), Platform: platform, Token: logging.NewSecret(hexID())}
	if platform == notification.IOS {
		p.Voip = logging.NewSecret(hexID())
	}
	return p
}

func hexID() string {
	a := uuid.New()
	return uuid.NewSHA1(a, nil).String()[:8] + a.String()[:8]
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s = %+v, want %+v", what, got, want)
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Run checks that an empty store behaves as the interfaces say.
func Run(t *testing.T, s Store) {
	t.Run("phones", func(t *testing.T) { runPhones(t, s) })
	t.Run("mutes", func(t *testing.T) { runMutes(t, s) })
	t.Run("removed", func(t *testing.T) { runRemoved(t, s) })
}

func refused(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, notification.ErrLoggedOut) {
		t.Fatalf("got %v, want a refusal", err)
	}
}

func runRemoved(t *testing.T, s Store) {
	ctx, now := t.Context(), time.UnixMilli(1_800_000_000_000) // after the other tests
	u, chat := NewID[notification.UserID](), notification.Chat{}
	phones := func() int {
		t.Helper()
		list, err := s.Recipients(ctx, u, chat, now)
		check(t, err)
		return len(list)
	}
	forget := func(before time.Time, limit, want int) {
		t.Helper()
		n, err := s.ForgetRemoved(ctx, before, limit)
		check(t, err)
		equal(t, "forgotten", n, want)
	}
	if _, err := s.ForgetRemoved(ctx, now, 1000); err != nil { // of the other tests
		t.Fatal(err)
	}

	first, second := NewPhone(notification.Android), NewPhone(notification.IOS)
	check(t, s.SetPhone(ctx, u, first, now)) // the request, then the event
	check(t, s.RemoveDevice(ctx, u, first.Device, now))
	equal(t, "phones after the removal", phones(), 0)
	refused(t, s.SetPhone(ctx, u, first, now))

	check(t, s.RemoveDevice(ctx, u, second.Device, now)) // the event, then the request
	refused(t, s.SetPhone(ctx, u, second, now))
	equal(t, "phones after the late request", phones(), 0)

	third := NewPhone(notification.Android)
	third.Token = first.Token // the same phone, logged in again
	check(t, s.SetPhone(ctx, u, third, now))
	check(t, s.DeletePhone(ctx, u, third.Device)) // only switched off
	check(t, s.SetPhone(ctx, u, third, now))
	equal(t, "phones after a new login", phones(), 1)

	check(t, s.RemoveDevice(ctx, u, second.Device, now.Add(time.Hour))) // the event again
	check(t, s.RemoveDevice(ctx, u, second.Device, now))
	forget(now, 10, 0)
	forget(now.Add(time.Second), 10, 1)
	refused(t, s.SetPhone(ctx, u, second, now))
	forget(now.Add(2*time.Hour), 0, 0)
	forget(now.Add(2*time.Hour), 10, 1)
}

func runPhones(t *testing.T, s Store) {
	ctx, now := t.Context(), time.UnixMilli(1_700_000_000_000)
	a, b := NewID[notification.UserID](), NewID[notification.UserID]()
	chat := notification.Chat{Kind: notification.Direct, ID: NewID[notification.ChatID]()}
	phones := func(u notification.UserID) []notification.Phone {
		t.Helper()
		list, err := s.Recipients(ctx, u, chat, now)
		check(t, err)
		var out []notification.Phone
		for _, r := range list {
			out = append(out, r.Phone)
		}
		return out
	}
	none := []notification.Phone(nil)

	equal(t, "phones at first", phones(a), none)
	android, iphone := NewPhone(notification.Android), NewPhone(notification.IOS)
	check(t, s.SetPhone(ctx, a, android, now))
	android.HideText = true
	check(t, s.SetPhone(ctx, a, android, now)) // again, with a change
	check(t, s.SetPhone(ctx, a, iphone, now))
	equal(t, "two phones", phones(a), []notification.Phone{android, iphone})

	again := android
	again.Device = NewID[notification.DeviceID]()
	check(t, s.SetPhone(ctx, b, again, now))
	equal(t, "old owner of the token", phones(a), []notification.Phone{iphone})
	equal(t, "new owner of the token", phones(b), []notification.Phone{again})
	check(t, s.DeletePhone(ctx, a, android.Device)) // the old device logs out late
	check(t, s.DeletePhone(ctx, a, again.Device))   // someone else's device
	equal(t, "the new device", phones(b), []notification.Phone{again})

	check(t, s.DropToken(ctx, iphone.Device, logging.NewSecret("00")))
	equal(t, "after an old token was refused", phones(a), []notification.Phone{iphone})
	check(t, s.DropToken(ctx, iphone.Device, iphone.Voip))
	iphone.Voip = logging.Token{}
	equal(t, "after the token for calls was refused", phones(a), []notification.Phone{iphone})
	check(t, s.DropToken(ctx, iphone.Device, iphone.Token))
	equal(t, "after the token was refused", phones(a), none)

	check(t, s.DeletePhone(ctx, b, again.Device))
	check(t, s.DeletePhone(ctx, b, again.Device))
	equal(t, "after the logout", phones(b), none)
}

func runMutes(t *testing.T, s Store) {
	ctx, now := t.Context(), time.UnixMilli(1_700_000_000_000).UTC()
	a, b := NewID[notification.UserID](), NewID[notification.UserID]()
	id := NewID[notification.ChatID]()
	direct, group := notification.Chat{Kind: notification.Direct, ID: id}, notification.Chat{Kind: notification.Group, ID: id}
	for _, u := range []notification.UserID{a, b} {
		check(t, s.SetPhone(ctx, u, NewPhone(notification.Android), now))
	}
	muted := func(u notification.UserID, chat notification.Chat, at time.Time) bool {
		t.Helper()
		list, err := s.Recipients(ctx, u, chat, at)
		check(t, err)
		equal(t, "phones", len(list), 1)
		return list[0].Muted
	}
	inUTC := func(list []notification.Mute, err error) []notification.Mute {
		t.Helper()
		check(t, err)
		for i := range list {
			list[i].Until = list[i].Until.UTC()
		}
		return list
	}

	until := now.Add(8 * time.Hour)
	check(t, s.EndMute(ctx, a, direct, now)) // there is none
	check(t, s.SetMute(ctx, a, direct, until))
	check(t, s.SetMute(ctx, a, group, notification.Forever))
	check(t, s.SetMute(ctx, b, group, until))
	equal(t, "muted", muted(a, direct, until.Add(-time.Millisecond)), true)
	equal(t, "muted at the end", muted(a, direct, until), false)
	equal(t, "muted always", muted(a, group, now.AddDate(100, 0, 0)), true)
	equal(t, "muted by someone else", muted(b, direct, now), false)

	first := notification.Mute{User: a, Chat: direct, Until: until, Version: 1}
	second := notification.Mute{User: a, Chat: group, Until: notification.Forever, Version: 1}
	third := notification.Mute{User: b, Chat: group, Until: until, Version: 1}
	equal(t, "mutes", inUTC(s.Mutes(ctx, a, now)), []notification.Mute{first, second})
	equal(t, "mutes later", inUTC(s.Mutes(ctx, a, until)), []notification.Mute{second})

	equal(t, "unsynced", inUTC(s.Unsynced(ctx, nil, 2)), []notification.Mute{first, second})
	equal(t, "next unsynced", inUTC(s.Unsynced(ctx, &second, 2)), []notification.Mute{third})
	check(t, s.EndMute(ctx, a, direct, now)) // while version 1 is on its way
	check(t, s.EndMute(ctx, a, direct, now.Add(time.Second)))
	check(t, s.MarkSynced(ctx, []notification.Mute{first, second, third}))
	check(t, s.MarkSynced(ctx, nil))
	first.Version, first.Until = 2, now
	equal(t, "unsynced after a change", inUTC(s.Unsynced(ctx, nil, 9)), []notification.Mute{first})
	check(t, s.MarkSynced(ctx, []notification.Mute{first}))
	equal(t, "unsynced at the end", len(inUTC(s.Unsynced(ctx, nil, 9))), 0)

	ran := false
	check(t, s.Alone(ctx, func(context.Context) error { ran = true; return nil }))
	equal(t, "ran alone", ran, true)

	check(t, s.DeleteUser(ctx, a, now))
	check(t, s.DeleteUser(ctx, a, now))
	refused(t, s.SetMute(ctx, a, group, until))
	refused(t, s.SetPhone(ctx, a, NewPhone(notification.Android), now))
	list, err := s.Recipients(ctx, a, group, now)
	check(t, err)
	equal(t, "phones of a deleted user", len(list), 0)
	equal(t, "mutes of a deleted user", len(inUTC(s.Mutes(ctx, a, now))), 0)
	equal(t, "mute of the other user", muted(b, group, now), true)
}
