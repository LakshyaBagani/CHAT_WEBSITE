// Package connectiontest has a list of routes in memory, and the tests that
// both this list and the real one in Redis must pass.
package connectiontest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
)

// TTL is how long a route lasts without a refresh.
const TTL = 90 * time.Second

// ErrDown is returned while the list is switched off.
var ErrDown = errors.New("routes are down")

type entry struct {
	route   connection.Route
	expires time.Time
}

// Routes is a list of routes in memory.
type Routes struct {
	now func() time.Time

	mu      sync.Mutex
	down    bool
	entries map[connection.DeviceID]entry
}

// NewRoutes makes an empty list.
func NewRoutes(now func() time.Time) *Routes {
	return &Routes{now: now, entries: map[connection.DeviceID]entry{}}
}

// SetDown makes every call fail, or work again.
func (r *Routes) SetDown(down bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.down = down
}

// Clear loses all data.
func (r *Routes) Clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.entries)
}

func (r *Routes) Put(_ context.Context, route connection.Route) (*connection.Route, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return nil, ErrDown
	}
	old, ok := r.entries[route.Device]
	r.entries[route.Device] = entry{route, r.now().Add(TTL)}
	if ok && old.route.Conn != route.Conn && old.expires.After(r.now()) {
		return &old.route, nil
	}
	return nil, nil
}

func (r *Routes) Refresh(_ context.Context, routes []connection.Route) ([]connection.RefreshState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return nil, ErrDown
	}
	var states []connection.RefreshState
	for _, route := range routes {
		old, ok := r.entries[route.Device]
		switch {
		case ok && old.route.Conn == route.Conn:
			states = append(states, connection.RouteKept)
		case ok && old.expires.After(r.now()):
			states = append(states, connection.RouteTaken)
			continue
		default:
			states = append(states, connection.RouteMissing)
		}
		r.entries[route.Device] = entry{route, r.now().Add(TTL)}
	}
	return states, nil
}

func (r *Routes) Remove(_ context.Context, route connection.Route) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return ErrDown
	}
	if r.entries[route.Device].route.Conn == route.Conn {
		delete(r.entries, route.Device)
	}
	return nil
}

func (r *Routes) Of(_ context.Context, users []connection.UserID) (map[connection.UserID][]connection.Route, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return nil, ErrDown
	}
	found := map[connection.UserID][]connection.Route{}
	for _, e := range r.entries {
		if slices.Contains(users, e.route.User) && e.expires.After(r.now()) {
			found[e.route.User] = append(found[e.route.User], e.route)
		}
	}
	return found, nil
}

// NewRoute returns a route with new ids.
func NewRoute(server string) connection.Route {
	return connection.Route{
		User: connection.UserID(uuid.New()), Device: connection.DeviceID(uuid.New()),
		Conn: connection.ConnID(uuid.New()), Server: server, Kind: connection.Phone,
	}
}

// CheckRoutes tests a list of routes. advance moves the clock that it uses.
func CheckRoutes(t *testing.T, routes connection.Routes, advance func(time.Duration)) {
	put := func(t *testing.T, r connection.Route) *connection.Route {
		t.Helper()
		old, err := routes.Put(t.Context(), r)
		if err != nil {
			t.Fatalf("Put: %v", err)
		}
		return old
	}
	refresh := func(t *testing.T, rs ...connection.Route) []connection.RefreshState {
		t.Helper()
		states, err := routes.Refresh(t.Context(), rs)
		if err != nil {
			t.Fatalf("Refresh: %v", err)
		}
		return states
	}
	want := func(t *testing.T, u connection.UserID, rs ...connection.Route) {
		t.Helper()
		found, err := routes.Of(t.Context(), []connection.UserID{u, connection.UserID(uuid.New())})
		if err != nil {
			t.Fatalf("Of: %v", err)
		}
		if len(found[u]) != len(rs) {
			t.Fatalf("Of = %v, want %v", found[u], rs)
		}
		for _, r := range rs {
			if !slices.Contains(found[u], r) {
				t.Errorf("Of = %v, want also %v", found[u], r)
			}
		}
	}

	t.Run("new connection replaces the old one", func(t *testing.T) {
		first := NewRoute("a:9090")
		if old := put(t, first); old != nil {
			t.Errorf("replaced %v, want nothing", old)
		}
		second := first
		second.Server, second.Conn = "b:9090", connection.ConnID(uuid.New())
		if old := put(t, second); old == nil || *old != first {
			t.Errorf("replaced %v, want %v", old, first)
		}
		if old := put(t, second); old != nil { // a retry
			t.Errorf("replaced itself: %v", old)
		}
		// The late close of the old one changes nothing.
		if err := routes.Remove(t.Context(), first); err != nil {
			t.Fatal(err)
		}
		want(t, first.User, second)
		if got := refresh(t, first); got[0] != connection.RouteTaken {
			t.Errorf("refresh of the old connection = %v, want taken", got)
		}
		want(t, first.User, second)
	})

	t.Run("all devices of a user", func(t *testing.T) {
		phone := NewRoute("a:9090")
		web := NewRoute("b:9090")
		web.User, web.Kind = phone.User, connection.Web
		put(t, phone)
		put(t, web)
		want(t, phone.User, phone, web)
		if err := routes.Remove(t.Context(), phone); err != nil {
			t.Fatal(err)
		}
		want(t, phone.User, web)
	})

	t.Run("refresh keeps, restores and reports", func(t *testing.T) {
		kept, missing := NewRoute("a:9090"), NewRoute("a:9090")
		put(t, kept)
		got := refresh(t, kept, missing)
		if !slices.Equal(got, []connection.RefreshState{connection.RouteKept, connection.RouteMissing}) {
			t.Errorf("states %v", got)
		}
		want(t, missing.User, missing)
	})

	t.Run("routes end", func(t *testing.T) {
		stays, ends := NewRoute("a:9090"), NewRoute("b:9090")
		ends.User = stays.User
		put(t, stays)
		put(t, ends)
		advance(60 * time.Second)
		refresh(t, stays)
		advance(31 * time.Second)
		want(t, stays.User, stays)
		// An ended route is not a connection that must be closed.
		again := ends
		again.Conn = connection.ConnID(uuid.New())
		if old := put(t, again); old != nil {
			t.Errorf("replaced the ended route %v", old)
		}
	})

	t.Run("ended route of another connection can be taken", func(t *testing.T) {
		old := NewRoute("a:9090")
		put(t, old)
		advance(TTL + time.Second)
		now := old
		now.Conn = connection.ConnID(uuid.New())
		if got := refresh(t, now); got[0] != connection.RouteMissing {
			t.Errorf("state %v, want missing", got)
		}
		want(t, old.User, now)
	})
}
