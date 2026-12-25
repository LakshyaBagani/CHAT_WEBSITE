// Package storetest has a store in memory, and the tests that it and the real
// store must both pass.
package storetest

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

// Store is everything that the service keeps in its database.
type Store interface {
	notification.Phones
	notification.SettingsStore
	notification.UnsyncedMutes
	notification.RemovedLogins
}

type muteKey struct {
	user notification.UserID
	chat notification.Chat
}

type muteRow struct {
	notification.Mute
	synced int64
}

type phoneRow struct {
	notification.Phone
	user notification.UserID
}

// Fake is a Store in memory. The zero value is empty and ready.
type Fake struct {
	mu     sync.Mutex
	err    error
	phones []phoneRow
	mutes  map[muteKey]*muteRow
	gone   map[uuid.UUID]time.Time // removed devices and deleted users
}

// Fail makes every call fail with err, until it is called with nil.
func (f *Fake) Fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *Fake) Recipients(_ context.Context, u notification.UserID, chat notification.Chat, now time.Time) (list []notification.Recipient, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.mutes[muteKey{u, chat}]
	for _, p := range f.phones {
		if p.user == u {
			list = append(list, notification.Recipient{Phone: p.Phone, Muted: m != nil && m.Until.After(now)})
		}
	}
	slices.SortFunc(list, func(a, b notification.Recipient) int { return bytes.Compare(a.Device.UUID[:], b.Device.UUID[:]) })
	if f.err != nil {
		return nil, f.err
	}
	return list, nil
}

func (f *Fake) deletePhones(gone func(phoneRow) bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.phones = slices.DeleteFunc(f.phones, gone)
	}
	return f.err
}

func (f *Fake) SetPhone(_ context.Context, u notification.UserID, p notification.Phone, _ time.Time) error {
	if err := f.refuseRemoved(u.UUID, p.Device.UUID); err != nil {
		return err
	}
	err := f.deletePhones(func(old phoneRow) bool {
		return old.Device == p.Device || old.Platform == p.Platform && old.Token == p.Token
	})
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.phones = append(f.phones, phoneRow{p, u})
	return nil
}

func (f *Fake) DeletePhone(_ context.Context, u notification.UserID, d notification.DeviceID) error {
	return f.deletePhones(func(p phoneRow) bool { return p.user == u && p.Device == d })
}

func (f *Fake) refuseRemoved(ids ...uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		if _, gone := f.gone[id]; gone && f.err == nil {
			return notification.ErrLoggedOut
		}
	}
	return f.err
}

func (f *Fake) remember(id uuid.UUID, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gone == nil {
		f.gone = map[uuid.UUID]time.Time{}
	}
	if f.err == nil && now.After(f.gone[id]) {
		f.gone[id] = now
	}
}

func (f *Fake) RemoveDevice(ctx context.Context, u notification.UserID, d notification.DeviceID, now time.Time) error {
	f.remember(d.UUID, now)
	return f.DeletePhone(ctx, u, d)
}

func (f *Fake) ForgetRemoved(_ context.Context, before time.Time, limit int) (n int, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, at := range f.gone {
		if f.err == nil && n < limit && at.Before(before) {
			delete(f.gone, id)
			n++
		}
	}
	return n, f.err
}

func (f *Fake) DropToken(_ context.Context, d notification.DeviceID, token logging.Token) error {
	if err := f.deletePhones(func(p phoneRow) bool { return p.Device == d && p.Token == token }); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, p := range f.phones {
		if p.Device == d && p.Voip == token {
			f.phones[i].Voip = logging.Token{}
		}
	}
	return nil
}

func (f *Fake) DeleteUser(_ context.Context, u notification.UserID, now time.Time) error {
	f.remember(u.UUID, now)
	if err := f.deletePhones(func(p phoneRow) bool { return p.user == u }); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for key := range f.mutes {
		if key.user == u {
			delete(f.mutes, key)
		}
	}
	return nil
}

func compare(a, b notification.Mute) int {
	return cmp.Or(bytes.Compare(a.User.UUID[:], b.User.UUID[:]), cmp.Compare(a.Chat.Kind, b.Chat.Kind), bytes.Compare(a.Chat.ID.UUID[:], b.Chat.ID.UUID[:]))
}

func (f *Fake) list(want func(*muteRow) bool) (list []notification.Mute, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.mutes {
		if want(m) {
			list = append(list, m.Mute)
		}
	}
	slices.SortFunc(list, compare)
	return list, f.err
}

func (f *Fake) Mutes(_ context.Context, u notification.UserID, now time.Time) ([]notification.Mute, error) {
	return f.list(func(m *muteRow) bool { return m.User == u && m.Until.After(now) })
}

func (f *Fake) SetMute(_ context.Context, u notification.UserID, chat notification.Chat, until time.Time) error {
	if err := f.refuseRemoved(u.UUID); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	if f.mutes == nil {
		f.mutes = map[muteKey]*muteRow{}
	}
	m := f.mutes[muteKey{u, chat}]
	if m == nil {
		m = &muteRow{Mute: notification.Mute{User: u, Chat: chat}}
		f.mutes[muteKey{u, chat}] = m
	}
	m.Until = until
	m.Version++
	return nil
}

func (f *Fake) EndMute(_ context.Context, u notification.UserID, chat notification.Chat, now time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if m := f.mutes[muteKey{u, chat}]; f.err == nil && m != nil && m.Until.After(now) {
		m.Until = now
		m.Version++
	}
	return f.err
}

// Alone always runs fn: there is only one server.
func (f *Fake) Alone(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

func (f *Fake) Unsynced(_ context.Context, after *notification.Mute, limit int) ([]notification.Mute, error) {
	list, err := f.list(func(m *muteRow) bool {
		return m.synced < m.Version && (after == nil || compare(m.Mute, *after) > 0)
	})
	return list[:min(limit, len(list))], err
}

func (f *Fake) MarkSynced(_ context.Context, list []notification.Mute) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range list {
		if row := f.mutes[muteKey{m.User, m.Chat}]; f.err == nil && row != nil {
			row.synced = max(row.synced, m.Version)
		}
	}
	return f.err
}
