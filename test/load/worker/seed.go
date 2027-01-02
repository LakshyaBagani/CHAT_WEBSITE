package worker

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
)

const (
	atOnce    = 64              // requests while preparing
	patience  = 5 * time.Minute // for one account or group, with all repeats
	keptQuiet = 256             // HTTP connections to each gateway
)

// each does something for n things, a number of them each second.
func (w *Worker) each(ctx context.Context, n int, perSecond float64, do func(ctx context.Context, i int) error) error {
	limit := rate.NewLimiter(rate.Limit(perSecond), 1)
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(atOnce)
	var done atomic.Int64
	w.progress(0, n)
	for i := range n {
		if limit.Wait(ctx) != nil {
			break // the reason is in g
		}
		g.Go(func() error {
			ctx, cancel := context.WithTimeout(ctx, patience)
			defer cancel()
			if err := do(ctx, i); err != nil {
				return err
			}
			w.progress(int(done.Add(1)), n)
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	if int(done.Load()) != n {
		return fmt.Errorf("stopped after %d of %d: %w", done.Load(), n, context.Cause(ctx))
	}
	return nil
}

func (w *Worker) signUp(ctx context.Context, s Setup) error {
	users := owned(s.Shape, s.Worker)
	sessions := make([]*phone.Session, len(users))
	backend := phone.NewBackend(s.Gateways, s.Codes, keptQuiet)
	backend.Failed = w.failed
	err := w.each(ctx, len(users), s.PerSecond, func(ctx context.Context, i int) (err error) {
		u := int(users[i])
		sessions[i], err = backend.SignUp(ctx, u, phone.Number(s.FirstNumber, u))
		if err != nil {
			return fmt.Errorf("account %d: %w", u, err)
		}
		// Real people have a name. Without one, the Notification service asks the User
		// service again for nearly every push.
		err = phone.Persist(ctx, func() error {
			return backend.Do(ctx, sessions[i], http.MethodPatch, "/v1/me", map[string]any{"display_name": fmt.Sprintf("Test person %d", u)}, nil)
		})
		if err != nil {
			return fmt.Errorf("name of account %d: %w", u, err)
		}
		if !s.Shape.Offline(users[i]) {
			return nil
		}
		// Those who stay away get notifications. The backend must be set up so
		// that they go nowhere.
		err = phone.Persist(ctx, func() error {
			return backend.Do(ctx, sessions[i], http.MethodPut, "/v1/push/token", map[string]any{"platform": "android", "token": "load-" + uuid.NewString(), "hide_text": true}, nil)
		})
		if err != nil {
			return fmt.Errorf("push token of account %d: %w", u, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.setup, w.sessions, w.backend, w.play = s, sessions, backend, nil
	return nil
}

func (w *Worker) makeGroups(ctx context.Context, users []uuid.UUID) error {
	shape := w.setup.Shape
	sessions := map[fleet.User]*phone.Session{}
	for i, u := range owned(shape, w.setup.Worker) {
		sessions[u] = w.sessions[i]
	}
	// One admin makes its groups one after the other: they share a login.
	var admins []fleet.User
	groups := map[fleet.User][]fleet.Group{}
	for g := range shape.Groups() {
		admin := shape.Members(fleet.Group(g))[0]
		if sessions[admin] == nil {
			continue
		}
		if groups[admin] == nil {
			admins = append(admins, admin)
		}
		groups[admin] = append(groups[admin], fleet.Group(g))
	}
	var mu sync.Mutex
	made := map[int]uuid.UUID{}
	err := w.each(ctx, len(admins), w.setup.PerSecond, func(ctx context.Context, i int) error {
		for _, g := range groups[admins[i]] {
			members := shape.Members(g)
			others := make([]string, 0, len(members))
			for _, u := range members[1:] {
				others = append(others, users[u].String())
			}
			kind, n := shape.Find(g)
			key := uuid.New()
			var id uuid.UUID
			err := phone.Persist(ctx, func() (err error) {
				id, err = w.backend.NewGroup(ctx, sessions[admins[i]], key, fmt.Sprintf("Load test %s %d", kind, n), others)
				return err
			})
			if err != nil {
				return fmt.Errorf("%s group %d with %d people: %w", kind, n, len(members), err)
			}
			mu.Lock()
			made[int(g)] = id
			mu.Unlock()
		}
		return nil
	})
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.users, w.made = users, made
	return nil
}
