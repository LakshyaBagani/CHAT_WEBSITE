package connection

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	"google.golang.org/grpc/status"

	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
)

const (
	refreshEvery = 30 * time.Second
	refreshBatch = 500
)

// RunRefresher keeps the routes and Presence alive and closes connections whose
// token has ended, every 30 seconds until ctx ends.
func (s *Server) RunRefresher(ctx context.Context) error {
	// Servers that start together should not refresh together.
	timer := time.NewTimer(refreshEvery/2 + rand.N(refreshEvery/2))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			timer.Reset(refreshEvery) // before the work, which must not add to the time
			s.refresh(ctx)
		}
	}
}

func (s *Server) refresh(ctx context.Context) {
	now := time.Now().UnixMilli()
	var live []*Conn
	for _, c := range s.registry.devices() {
		switch {
		case c.expiry.Load() <= now:
			c.close(errTokenExpired)
		case c.isRouted() && !c.ended(): // before that, the first write is still running
			live = append(live, c)
		}
	}
	for batch := range slices.Chunk(live, refreshBatch) {
		s.refreshRoutes(ctx, batch)
		s.refreshPresence(ctx, batch)
	}
}

func (s *Server) refreshRoutes(ctx context.Context, batch []*Conn) {
	routes := make([]Route, len(batch))
	for i, c := range batch {
		routes[i] = c.route(s.cfg.Advertise)
	}
	states, err := s.Routes.Refresh(ctx, routes)
	if err != nil {
		if ctx.Err() == nil {
			s.log.WarnContext(ctx, "cannot refresh routes", "err", err)
		}
		return
	}
	for i, c := range batch {
		switch states[i] {
		case RouteKept:
		case RouteTaken:
			// The device has connected to another server, which could not tell
			// us. If the app does use this connection, it comes back with a
			// new one; "connected again" would keep it away for good.
			c.close(errMoved)
		case RouteMissing:
			c.askAttach() // Redis was empty, so Chat may have lost the route too
		}
	}
	// A connection that ended in the meantime may have deleted its route
	// before the refresh wrote it again.
	for i, c := range batch {
		if states[i] == RouteMissing && s.registry.conn(c.id) == nil {
			if err := s.Routes.Remove(ctx, routes[i]); err != nil {
				s.log.WarnContext(ctx, "cannot delete a route; it ends by itself", "err", err)
			}
		}
	}
}

func (s *Server) refreshPresence(ctx context.Context, batch []*Conn) {
	req := &presencev1.RefreshRequest{}
	for _, c := range batch {
		open, _, watching := c.presence()
		req.Devices = append(req.Devices, &presencev1.DevicePresence{
			UserId: c.who.User.String(), DeviceId: c.who.Device.String(), ConnId: c.id.String(),
			Open: open, Watching: watching,
		})
	}
	if err := s.Presence.Refresh(ctx, req); err != nil && ctx.Err() == nil {
		s.log.DebugContext(ctx, "cannot refresh Presence", "code", status.Code(err))
	}
}
