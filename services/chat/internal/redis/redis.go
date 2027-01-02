// Package redis reads the keys that other services write: members and blocks,
// and where devices are connected. docs/contracts/redis.md describes them.
package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/sony/gobreaker/v2"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	tryFor     = 100 * time.Millisecond
	tryListFor = 250 * time.Millisecond // for all members of a group
	tries      = 2
	poolSize   = 64

	breakAfter = 5
	// Every message needs an answer from here, and there is no other Redis to ask. When this
	// server itself stands still for a moment, all its calls fail at once, and a longer stop
	// would add to it.
	breakFor = 500 * time.Millisecond
)

// Dependency measures one call; see telemetry.Telemetry.
type Dependency func(ctx context.Context, dependency, operation string) (done func(error))

// Store is a pool of connections.
type Store struct {
	rdb     *redis.Client
	breaker *gobreaker.CircuitBreaker[struct{}]
	measure Dependency
	now     func() time.Time
}

// Open makes a store. It connects when it is used. tlsConfig is nil for a Redis
// without TLS.
func Open(addr string, password logging.Secret, tlsConfig *tls.Config, measure Dependency, setBreaker func(string, bool)) *Store {
	return &Store{
		rdb: redis.NewClient(&redis.Options{
			Addr: addr, Password: password.Reveal(), TLSConfig: tlsConfig,
			PoolSize:                 poolSize,
			MaxRetries:               -1, // repeated here
			DialerRetries:            1,
			DialTimeout:              time.Second, // each command has a shorter limit of its own
			ContextTimeoutEnabled:    true,
			DisableIdentity:          true, // this and the next are for a paid Redis
			MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		}),
		breaker: gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
			Name:        "redis",
			Timeout:     breakFor,
			MaxRequests: 1,
			ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= breakAfter },
			IsExcluded:  func(err error) bool { return errors.Is(err, context.Canceled) },
			OnStateChange: func(_ string, _, to gobreaker.State) {
				setBreaker("redis", to == gobreaker.StateOpen)
			},
		}),
		measure: measure,
		now:     time.Now,
	}
}

// Close closes all connections.
func (s *Store) Close() error {
	if err := s.rdb.Close(); err != nil {
		return fmt.Errorf("redis: close: %w", err)
	}
	return nil
}

func (s *Store) read(ctx context.Context, operation string, within time.Duration, f func(context.Context) error) error {
	var err error
	for range tries {
		_, err = s.breaker.Execute(func() (struct{}, error) {
			ctx, cancel := context.WithTimeout(ctx, within)
			defer cancel()
			done := s.measure(ctx, "redis", operation)
			err := f(ctx)
			done(err)
			return struct{}{}, err
		})
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
			break
		}
	}
	return fmt.Errorf("redis: %s: %w", operation, err)
}

func text(v any) string {
	s, _ := v.(string)
	return s
}

// Pair implements access.Copies.
func (s *Store) Pair(ctx context.Context, a, b string) (ofA, ofB access.UserAcl, err error) {
	err = s.read(ctx, "acl_users", tryFor, func(ctx context.Context) error {
		var replies [2]*redis.SliceCmd
		_, err := s.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			replies[0] = p.HMGet(ctx, "acl:user:"+a, "_v", "_s", b)
			replies[1] = p.HMGet(ctx, "acl:user:"+b, "_v", "_s", a)
			return nil
		})
		if err != nil {
			return err
		}
		ofA, ofB = userAcl(replies[0].Val()), userAcl(replies[1].Val())
		return nil
	})
	return ofA, ofB, err
}

func userAcl(v []any) access.UserAcl {
	return access.UserAcl{Known: v[0] != nil, Active: text(v[1]) == "active", Blocked: v[2] != nil}
}

// Members implements access.Copies.
func (s *Store) Members(ctx context.Context, group string, users []string) (g access.GroupAcl, err error) {
	fields := append([]string{"_v", "_send"}, users...)
	err = s.read(ctx, "acl_group", tryFor, func(ctx context.Context) error {
		v, err := s.rdb.HMGet(ctx, "acl:group:"+group, fields...).Result()
		if err != nil {
			return err
		}
		all := map[string]string{}
		for i, field := range fields {
			if v[i] != nil {
				all[field] = text(v[i])
			}
		}
		g = groupAcl(all)
		return nil
	})
	return g, err
}

// AllMembers implements access.Copies.
func (s *Store) AllMembers(ctx context.Context, group string) (g access.GroupAcl, err error) {
	err = s.read(ctx, "acl_members", tryListFor, func(ctx context.Context) error {
		all, err := s.rdb.HGetAll(ctx, "acl:group:"+group).Result()
		if err != nil {
			return err
		}
		g = groupAcl(all)
		return nil
	})
	return g, err
}

// Member implements access.Copies.
func (s *Store) Member(ctx context.Context, group, user string) (access.GroupAcl, error) {
	return s.Members(ctx, group, []string{user, "_j:" + user, "_n:" + user})
}

func groupAcl(fields map[string]string) access.GroupAcl {
	g := access.GroupAcl{Roles: map[string]access.Role{}, JoinedMs: map[string]int64{}, JoinedVersion: map[string]int64{}}
	version, exists := fields["_v"]
	if !exists {
		return g
	}
	n, err := strconv.ParseInt(version, 10, 64)
	if err != nil {
		return g // damaged: load it again
	}
	g.Known, g.Version, g.AdminsOnly = true, n, fields["_send"] == "admins"
	for user, role := range fields {
		if joined, ok := strings.CutPrefix(user, "_j:"); ok {
			if ms, err := strconv.ParseInt(role, 10, 64); err == nil {
				g.JoinedMs[joined] = ms
			}
			continue
		}
		if joined, ok := strings.CutPrefix(user, "_n:"); ok {
			if n, err := strconv.ParseInt(role, 10, 64); err == nil {
				g.JoinedVersion[joined] = n
			}
			continue
		}
		switch {
		case strings.HasPrefix(user, "_"):
		case role == "a":
			g.Roles[user] = access.Admin
		default:
			g.Roles[user] = access.Member
		}
	}
	return g
}

// Routes implements actor.RouteSource.
func (s *Store) Routes(ctx context.Context, u userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	var routes map[userlog.DeviceID]actor.Route
	err := s.read(ctx, "routes", tryFor, func(ctx context.Context) error {
		all, err := s.rdb.HGetAll(ctx, "conn:user:"+u.String()).Result()
		if err != nil {
			return err
		}
		routes = map[userlog.DeviceID]actor.Route{}
		for device, value := range all {
			id, err := userlog.ParseID[userlog.DeviceID](device)
			parts := strings.Split(value, "|") // server, connection, kind, end
			if err != nil || len(parts) != 4 {
				continue
			}
			ends, err := strconv.ParseInt(parts[3], 10, 64)
			if err != nil || ends <= s.now().UnixMilli() {
				continue
			}
			routes[id] = actor.Route{Server: parts[0], Conn: parts[1]}
		}
		return nil
	})
	return routes, err
}
