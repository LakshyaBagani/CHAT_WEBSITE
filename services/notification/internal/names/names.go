// Package names finds the names of people and groups for the titles of pushes.
package names

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/remote"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	keepFor  = 10 * time.Minute
	maxNames = 20_000 // about 4 MB
)

// Directory asks User and Group, and remembers the answers for 10 minutes.
type Directory struct {
	users  userv1.UserServiceClient
	groups groupv1.GroupServiceClient
	user   *remote.Service
	group  *remote.Service
	log    *slog.Logger
	now    func() time.Time
	calls  singleflight.Group // many members get the same message at once

	mu    sync.Mutex
	known map[notification.Chat]entry // a person is found under their direct chat
}

type entry struct {
	name  logging.Content
	until time.Time
}

// New makes a directory.
func New(users userv1.UserServiceClient, groups groupv1.GroupServiceClient, t *telemetry.Telemetry, log *slog.Logger, now func() time.Time) *Directory {
	return &Directory{users: users, groups: groups, user: remote.New("user", t), group: remote.New("group", t),
		log: log, now: now, known: map[notification.Chat]entry{}}
}

// Names returns the names of the sender and, for a group chat, of the group. A
// name that cannot be found in time is empty.
func (d *Directory) Names(ctx context.Context, sender notification.UserID, chat notification.Chat) (n notification.Names) {
	person := notification.Chat{Kind: notification.Direct, ID: notification.ChatID(sender)}
	if chat.Kind != notification.Group {
		n.Sender = d.name(ctx, person)
		return n
	}
	var wg sync.WaitGroup
	wg.Go(func() { n.Sender = d.name(ctx, person) })
	wg.Go(func() { n.Group = d.name(ctx, chat) })
	wg.Wait()
	return n
}

func (d *Directory) name(ctx context.Context, of notification.Chat) logging.Content {
	if name, ok := d.lookup(of); ok {
		return name
	}
	// The call goes on for the others if this caller leaves. It has its own limit.
	result := d.calls.DoChan(string(of.Kind)+of.ID.String(), func() (any, error) {
		if name, ok := d.lookup(of); ok { // found since then
			return name, nil
		}
		name, err := d.ask(context.WithoutCancel(ctx), of)
		if err != nil {
			d.log.WarnContext(ctx, "a push goes out without a name", "chat_kind", of.Kind, "err", err)
			return logging.Content{}, nil
		}
		d.remember(of, name)
		return name, nil
	})
	select {
	case r := <-result:
		name, _ := r.Val.(logging.Content)
		return name
	case <-ctx.Done():
		return logging.Content{}
	}
}

func (d *Directory) ask(ctx context.Context, of notification.Chat) (logging.Content, error) {
	var name string
	id := of.ID.String()
	if of.Kind == notification.Group {
		err := d.group.Call(ctx, func(ctx context.Context) error {
			resp, err := d.groups.GetGroupNames(ctx, &groupv1.GetGroupNamesRequest{GroupIds: []string{id}})
			name = resp.GetNames()[id]
			return err
		})
		return logging.NewSecret(name), err
	}
	err := d.user.Call(ctx, func(ctx context.Context) error {
		resp, err := d.users.GetProfiles(ctx, &userv1.GetProfilesRequest{UserIds: []string{id}})
		for _, p := range resp.GetProfiles() {
			if p.GetUserId() == id {
				name = p.GetDisplayName()
			}
		}
		return err
	})
	return logging.NewSecret(name), err
}

func (d *Directory) lookup(of notification.Chat) (logging.Content, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.known[of]
	return e.name, ok && d.now().Before(e.until)
}

func (d *Directory) remember(of notification.Chat, name logging.Content) {
	if name.IsZero() {
		return // a new user may choose one soon
	}
	now := d.now()
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.known) >= maxNames {
		for key, e := range d.known {
			if !now.Before(e.until) {
				delete(d.known, key)
			}
		}
		for key := range d.known { // all are fresh: any of them can go
			if len(d.known) < maxNames*9/10 {
				break
			}
			delete(d.known, key)
		}
	}
	d.known[of] = entry{name, now.Add(keepFor)}
}
