package presence

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
)

const (
	maxAtOnce = 32 // sends, and loads of missing ACLs, within one request
	// updateWait limits the work on updates when the caller has no deadline.
	updateWait = 500 * time.Millisecond
	// answerReserve is kept from the caller's deadline: a slow neighbour must
	// not make a request fail that has done its own work.
	answerReserve = 50 * time.Millisecond
)

// ErrACLUnknown means that blocks or members could not be read. Try again.
var ErrACLUnknown = errors.New("presence: blocks or members are not known")

// Deps are the parts that a Service uses.
type Deps struct {
	Store  Store
	ACLs   ACLs
	Owners Owners
	Sender Sender
}

// Service has the rules of presence. Updates are sent inside each request and
// are never worth an error: the next refresh sends the state again.
type Service struct {
	Deps
	now     func() time.Time
	typing  chan struct{} // one slot for each typing call that runs
	metrics *Metrics
	log     *slog.Logger
}

// NewService makes a service that runs at most maxTyping typing calls at once.
func NewService(d Deps, now func() time.Time, maxTyping int, m *Metrics, log *slog.Logger) *Service {
	return &Service{Deps: d, now: now, typing: make(chan struct{}, maxTyping), metrics: m, log: log}
}

// SetAppState notes that the app was opened or closed on a device, and tells
// those who watch when that changes whether the user is online.
func (s *Service) SetAppState(ctx context.Context, d Device, c ConnID, open bool) error {
	now := s.now()
	change, state, k := s.Store.Close, State{LastSeen: now}, kindOffline
	if open {
		change, state, k = s.Store.Open, State{Online: true}, kindOnline
	}
	changed, err := change(ctx, d, c, now)
	if err != nil {
		return fmt.Errorf("set app state: %w", err)
	}
	if changed {
		ctx, cancel := forUpdates(ctx)
		defer cancel()
		s.announce(ctx, d.User, state, k, now)
	}
	return nil
}

// announce sends the state of a user to those who watch and are not blocked.
func (s *Service) announce(ctx context.Context, u UserID, state State, k kind, now time.Time) {
	watchers, err := s.Store.Watchers(ctx, DirectWith(u), now)
	if err != nil {
		s.drop(ctx, reasonRedis, err)
		return
	}
	s.metrics.watchers.Observe(float64(len(watchers)))
	if len(watchers) == 0 {
		return
	}
	acls, err := s.users(ctx, []UserQuery{{u, usersOf(watchers)}})
	if err != nil {
		s.drop(ctx, reasonRedis, err)
		return
	}
	if !acls[0].Known {
		s.drop(ctx, reasonACL, ErrACLUnknown)
		return
	}
	to := slices.DeleteFunc(watchers, func(w Device) bool { return acls[0].Blocked[w.User] })
	s.send(ctx, k, []update{{to, presenceEvent(u, state)}})
}

// Watch notes that a device opened a chat, instead of the one before. current
// is nil for groups, and when the other person blocked the user.
func (s *Service) Watch(ctx context.Context, d Device, c Chat) (allowed bool, current *State, err error) {
	allowed, visible, err := s.mayWatch(ctx, d.User, c)
	if err != nil {
		return false, nil, fmt.Errorf("watch: %w", err)
	}
	if !allowed {
		// The app has left the chat before in any case.
		return false, nil, s.Unwatch(ctx, d)
	}
	now := s.now()
	if err := s.Store.Watch(ctx, d, c, now); err != nil {
		return false, nil, fmt.Errorf("watch: %w", err)
	}
	if !visible {
		return true, nil, nil
	}
	// Read after the device was added, so that no change falls in between.
	states, err := s.Store.States(ctx, []UserID{c.Person()}, now)
	if err != nil {
		return false, nil, fmt.Errorf("watch: %w", err)
	}
	return true, &states[0], nil
}

// mayWatch says whether the user may see the chat, and whether they may see if
// the other person is online.
func (s *Service) mayWatch(ctx context.Context, u UserID, c Chat) (allowed, visible bool, err error) {
	if c.Kind == Group {
		acl, err := s.group(ctx, c.GroupID(), []UserID{u})
		return acl.Members[u], false, err
	}
	other := c.Person()
	if other == u {
		return false, false, nil
	}
	acls, err := s.users(ctx, []UserQuery{{User: u}, {other, []UserID{u}}})
	if err != nil {
		return false, false, err
	}
	me, them := acls[0], acls[1]
	if !me.Known || !them.Known {
		return false, false, ErrACLUnknown
	}
	return me.Active && them.Active, !them.Blocked[u], nil
}

// Unwatch notes that a device has no chat open.
func (s *Service) Unwatch(ctx context.Context, d Device) error {
	if err := s.Store.Unwatch(ctx, d); err != nil {
		return fmt.Errorf("unwatch: %w", err)
	}
	return nil
}

// Typing tells the other people who have the chat open. It is dropped when too
// many run, and when anything fails: the app repeats it every 5 seconds.
func (s *Service) Typing(ctx context.Context, d Device, c Chat, k connectionv1.TypingKind) {
	select {
	case s.typing <- struct{}{}:
		defer func() { <-s.typing }()
	default:
		s.metrics.dropped.WithLabelValues(string(reasonBusy)).Inc()
		return
	}
	ctx, cancel := forUpdates(ctx)
	defer cancel()

	// The other person sees the chat as the one with this user.
	seenAs := c
	if c.Kind == Direct {
		seenAs = DirectWith(d.User)
	}
	watchers, err := s.Store.Watchers(ctx, seenAs, s.now())
	if err != nil {
		s.drop(ctx, reasonRedis, err)
		return
	}
	watchers = slices.DeleteFunc(watchers, func(w Device) bool {
		return w.User == d.User || c.Kind == Direct && w.User != c.Person()
	})
	s.metrics.watchers.Observe(float64(len(watchers)))
	if len(watchers) == 0 {
		return
	}
	to, err := s.mayReadTyping(ctx, d.User, c, watchers)
	switch {
	case errors.Is(err, ErrACLUnknown):
		s.drop(ctx, reasonACL, err)
		return
	case err != nil:
		s.drop(ctx, reasonRedis, err)
		return
	}
	s.send(ctx, kindTyping, []update{{to, typingEvent(d.User, seenAs, k)}})
}

// mayReadTyping returns the watchers who may know that the user types.
func (s *Service) mayReadTyping(ctx context.Context, u UserID, c Chat, watchers []Device) ([]Device, error) {
	if c.Kind == Group {
		acl, err := s.group(ctx, c.GroupID(), append(usersOf(watchers), u))
		if err != nil || !acl.Members[u] {
			return nil, err
		}
		return slices.DeleteFunc(watchers, func(w Device) bool { return !acl.Members[w.User] }), nil
	}
	other := c.Person()
	acls, err := s.users(ctx, []UserQuery{{u, []UserID{other}}, {other, []UserID{u}}})
	if err != nil {
		return nil, err
	}
	me, them := acls[0], acls[1]
	switch {
	case !me.Known || !them.Known:
		return nil, ErrACLUnknown
	case !me.Active || !them.Active || me.Blocked[other] || them.Blocked[u]:
		return nil, nil
	}
	return watchers, nil
}

// Refresh extends what the devices of one Connection server have open. Each one
// with a direct chat open gets the present state again, which corrects
// everything that was lost.
func (s *Service) Refresh(ctx context.Context, ds []DeviceState) error {
	now := s.now()
	watching, err := s.Store.Refresh(ctx, ds, now)
	if err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	watchers := map[UserID][]Device{} // by the person they watch
	for i, d := range ds {
		if watching[i] && d.Watching.Kind == Direct {
			person := d.Watching.Person()
			watchers[person] = append(watchers[person], d.Device)
		}
	}
	if len(watchers) == 0 {
		return nil
	}
	ctx, cancel := forUpdates(ctx)
	defer cancel()
	s.repeatStates(ctx, watchers, now)
	return nil
}

func (s *Service) repeatStates(ctx context.Context, watchers map[UserID][]Device, now time.Time) {
	people := slices.Collect(maps.Keys(watchers))
	states, err := s.Store.States(ctx, people, now)
	if err != nil {
		s.drop(ctx, reasonRedis, err)
		return
	}
	queries := make([]UserQuery, len(people))
	for i, p := range people {
		queries[i] = UserQuery{p, usersOf(watchers[p])}
	}
	acls, err := s.users(ctx, queries)
	if err != nil {
		s.drop(ctx, reasonRedis, err)
		return
	}
	var updates []update
	for i, p := range people {
		switch {
		case !acls[i].Known:
			s.drop(ctx, reasonACL, ErrACLUnknown)
			continue
		case !acls[i].Active:
			states[i] = State{} // the account is gone
		case states[i] == State{}:
			// Redis lost its data and this person's own refresh is still to
			// come. "Offline" would be a guess.
			continue
		}
		to := slices.DeleteFunc(watchers[p], func(w Device) bool { return acls[i].Blocked[w.User] })
		updates = append(updates, update{to, presenceEvent(p, states[i])})
	}
	s.send(ctx, kindRefresh, updates)
}

// Forget deletes what is kept about a deleted account.
func (s *Service) Forget(ctx context.Context, u UserID) error {
	if err := s.Store.Forget(ctx, u); err != nil {
		return fmt.Errorf("forget a user: %w", err)
	}
	return nil
}

// users reads blocks from the copy, and asks the owner for what is missing.
// What stays unknown has Known false.
func (s *Service) users(ctx context.Context, qs []UserQuery) ([]UserACL, error) {
	acls, err := s.ACLs.Users(ctx, qs)
	if err != nil {
		return nil, err
	}
	var g errgroup.Group
	g.SetLimit(maxAtOnce)
	for i := range acls {
		if acls[i].Known {
			continue
		}
		g.Go(func() error {
			acl, err := s.Owners.LoadUser(ctx, qs[i].User)
			if err != nil {
				s.log.DebugContext(ctx, "cannot load blocks", "err", err)
				return nil
			}
			acls[i] = acl
			return nil
		})
	}
	_ = g.Wait() // the functions return no error
	return acls, nil
}

// group is users for the members of a group, or ErrACLUnknown.
func (s *Service) group(ctx context.Context, id GroupID, of []UserID) (GroupACL, error) {
	acl, err := s.ACLs.Group(ctx, id, of)
	if err != nil || acl.Known {
		return acl, err
	}
	acl, err = s.Owners.LoadGroup(ctx, id)
	if err != nil {
		return GroupACL{}, fmt.Errorf("%w: %w", ErrACLUnknown, err)
	}
	return acl, nil
}

func (s *Service) drop(ctx context.Context, r reason, err error) {
	s.metrics.dropped.WithLabelValues(string(r)).Inc()
	s.log.DebugContext(ctx, "update dropped", "reason", string(r), "err", err)
}

func forUpdates(ctx context.Context) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok {
		return context.WithDeadline(ctx, deadline.Add(-answerReserve))
	}
	return context.WithTimeout(ctx, updateWait)
}

// usersOf returns each user of the devices once.
func usersOf(ds []Device) []UserID {
	seen := make(map[UserID]bool, len(ds))
	users := make([]UserID, 0, len(ds)+1)
	for _, d := range ds {
		if !seen[d.User] {
			seen[d.User] = true
			users = append(users, d.User)
		}
	}
	return users
}
