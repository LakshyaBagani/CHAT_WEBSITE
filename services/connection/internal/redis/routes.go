package redis

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
)

// RouteTTL is how long a route lasts without a refresh.
const RouteTTL = 90 * time.Second

// Routes keeps conn:user:{user id}: a hash with the field <device id> and the
// value <server>|<conn id>|<kind>|<expires ms>.
type Routes struct {
	client *Client
	now    func() time.Time
}

// NewRoutes makes the list of routes.
func NewRoutes(c *Client, now func() time.Time) *Routes { return &Routes{client: c, now: now} }

func routeKey(u connection.UserID) string { return "conn:user:" + u.String() }

// All scripts get: device, conn id, value, now in ms, time to live in ms.
const connOf = `
local function connOf(v) return string.match(v, '^[^|]*|([^|]*)|') end
local function alive(v) return (tonumber(string.match(v, '|(%d+)$')) or 0) > tonumber(ARGV[4]) end
`

var (
	// putRoute writes the route and returns the one it replaced. It also
	// removes routes of the user's other devices that have ended, because the
	// hash as a whole lasts as long as its newest route.
	putRoute = redis.NewScript(connOf + `
local old = redis.call('HGET', KEYS[1], ARGV[1])
local all = redis.call('HGETALL', KEYS[1])
for i = 1, #all, 2 do
  if not alive(all[i + 1]) then redis.call('HDEL', KEYS[1], all[i]) end
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
redis.call('PEXPIRE', KEYS[1], ARGV[5])
if old and connOf(old) ~= ARGV[2] and alive(old) then return old end
return ''
`)

	// refreshRoute returns 0: kept, 1: was missing, 2: another connection.
	refreshRoute = redis.NewScript(connOf + `
local old = redis.call('HGET', KEYS[1], ARGV[1])
if old and connOf(old) ~= ARGV[2] and alive(old) then return 2 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
redis.call('PEXPIRE', KEYS[1], ARGV[5])
if old and connOf(old) == ARGV[2] then return 0 end
return 1
`)

	removeRoute = redis.NewScript(connOf + `
local old = redis.call('HGET', KEYS[1], ARGV[1])
if old and connOf(old) == ARGV[2] then return redis.call('HDEL', KEYS[1], ARGV[1]) end
return 0
`)
)

func (r *Routes) args(route connection.Route, now time.Time) []any {
	expires := now.Add(RouteTTL).UnixMilli()
	value := strings.Join([]string{route.Server, route.Conn.String(), string(route.Kind), strconv.FormatInt(expires, 10)}, "|")
	return []any{route.Device.String(), route.Conn.String(), value, now.UnixMilli(), RouteTTL.Milliseconds()}
}

// Put writes a route and returns the living route of another connection that it
// replaced.
func (r *Routes) Put(ctx context.Context, route connection.Route) (*connection.Route, error) {
	var old string
	err := r.client.do(ctx, "put_route", tries, tryFor, func(ctx context.Context) (err error) {
		old, err = putRoute.Run(ctx, r.client.rdb, []string{routeKey(route.User)}, r.args(route, r.now())...).Text()
		return err
	})
	if err != nil || old == "" {
		return nil, err
	}
	replaced, _, err := parseRoute(route.User, route.Device.String(), old)
	if err != nil {
		return nil, err
	}
	return &replaced, nil
}

// Refresh extends the routes in one pipeline.
func (r *Routes) Refresh(ctx context.Context, routes []connection.Route) ([]connection.RefreshState, error) {
	states := make([]connection.RefreshState, len(routes))
	err := r.client.do(ctx, "refresh_routes", tries, tryBatchFor, func(ctx context.Context) error {
		now := r.now()
		run := func() ([]redis.Cmder, error) {
			return r.client.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
				for _, route := range routes {
					refreshRoute.EvalSha(ctx, p, []string{routeKey(route.User)}, r.args(route, now)...)
				}
				return nil
			})
		}
		cmds, err := run()
		if redis.HasErrorPrefix(err, "NOSCRIPT") { // after a restart of Redis
			if err := refreshRoute.Load(ctx, r.client.rdb).Err(); err != nil {
				return err
			}
			cmds, err = run()
		}
		if err != nil {
			return err
		}
		for i, cmd := range cmds {
			n, err := cmd.(*redis.Cmd).Int()
			if err != nil {
				return err
			}
			states[i] = [...]connection.RefreshState{connection.RouteKept, connection.RouteMissing, connection.RouteTaken}[n]
		}
		return nil
	})
	return states, err
}

// Remove deletes the route if it still names this connection.
func (r *Routes) Remove(ctx context.Context, route connection.Route) error {
	return r.client.do(ctx, "remove_route", tries, tryFor, func(ctx context.Context) error {
		return removeRoute.Run(ctx, r.client.rdb, []string{routeKey(route.User)}, route.Device.String(), route.Conn.String()).Err()
	})
}

// Of returns the living routes of the users.
func (r *Routes) Of(ctx context.Context, users []connection.UserID) (map[connection.UserID][]connection.Route, error) {
	found := make(map[connection.UserID][]connection.Route, len(users))
	if len(users) == 0 {
		return found, nil
	}
	cmds := make([]*redis.MapStringStringCmd, len(users))
	err := r.client.do(ctx, "read_routes", tries, tryBatchFor, func(ctx context.Context) error {
		_, err := r.client.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			for i, u := range users {
				cmds[i] = p.HGetAll(ctx, routeKey(u))
			}
			return nil
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	now := r.now()
	for i, u := range users {
		for device, value := range cmds[i].Val() {
			route, expires, err := parseRoute(u, device, value)
			if err != nil || !expires.After(now) {
				continue // nobody can be reached with it
			}
			found[u] = append(found[u], route)
		}
	}
	return found, nil
}

func parseRoute(u connection.UserID, device, value string) (r connection.Route, expires time.Time, err error) {
	parts := strings.Split(value, "|")
	if len(parts) != 4 {
		return r, expires, fmt.Errorf("redis: route has %d parts, want 4", len(parts))
	}
	deviceID, err := uuid.Parse(device)
	if err != nil {
		return r, expires, fmt.Errorf("redis: device of a route: %w", err)
	}
	conn, err := uuid.Parse(parts[1])
	if err != nil {
		return r, expires, fmt.Errorf("redis: connection of a route: %w", err)
	}
	ms, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil {
		return r, expires, fmt.Errorf("redis: end of a route: %w", err)
	}
	return connection.Route{
		User: u, Device: connection.DeviceID(deviceID), Server: parts[0],
		Conn: connection.ConnID(conn), Kind: connection.DeviceKind(parts[2]),
	}, time.UnixMilli(ms), nil
}
