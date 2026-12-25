//go:build integration

package redis_test

import (
	"context"
	"crypto/tls"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connectiontest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/redis"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func unmeasured(context.Context, string, string) func(error) { return func(error) {} }

func setup(t *testing.T) (*redis.Client, *goredis.Client, *testkit.Clock) {
	t.Helper()
	addr := testkit.Redis(t)
	client := redis.New(addr, "", nil, unmeasured, func(string, bool) {})
	raw := goredis.NewClient(&goredis.Options{Addr: addr})
	t.Cleanup(func() {
		_ = client.Close()
		_ = raw.Close()
	})
	return client, raw, testkit.NewClock(time.Now())
}

func TestRoutes(t *testing.T) {
	t.Parallel()
	client, raw, clock := setup(t)
	routes := redis.NewRoutes(client, clock.Now)
	connectiontest.CheckRoutes(t, routes, clock.Advance)

	t.Run("form of the key", func(t *testing.T) {
		r := connectiontest.NewRoute("a:9090")
		if _, err := routes.Put(t.Context(), r); err != nil {
			t.Fatal(err)
		}
		key := "conn:user:" + r.User.String()
		got, err := raw.HGetAll(t.Context(), key).Result()
		want := "a:9090|" + r.Conn.String() + "|phone|"
		if err != nil || len(got) != 1 || !strings.HasPrefix(got[r.Device.String()], want) {
			t.Errorf("stored %v, %v; want %s", got, err, want)
		}
		if ttl := raw.PTTL(t.Context(), key).Val(); ttl <= 80*time.Second || ttl > 90*time.Second {
			t.Errorf("time to live %v", ttl)
		}
	})

	t.Run("ended routes of other devices are removed", func(t *testing.T) {
		ended, fresh := connectiontest.NewRoute("a:9090"), connectiontest.NewRoute("a:9090")
		fresh.User = ended.User
		if _, err := routes.Put(t.Context(), ended); err != nil {
			t.Fatal(err)
		}
		clock.Advance(2 * time.Minute)
		if _, err := routes.Put(t.Context(), fresh); err != nil {
			t.Fatal(err)
		}
		if n := raw.HLen(t.Context(), "conn:user:"+ended.User.String()).Val(); n != 1 {
			t.Errorf("%d routes are stored, want 1", n)
		}
	})

	t.Run("after Redis lost data and scripts", func(t *testing.T) {
		var rs []connection.Route
		for range 500 {
			rs = append(rs, connectiontest.NewRoute("a:9090"))
		}
		if err := raw.FlushAll(t.Context()).Err(); err != nil {
			t.Fatal(err)
		}
		if err := raw.ScriptFlush(t.Context()).Err(); err != nil {
			t.Fatal(err)
		}
		for _, want := range []connection.RefreshState{connection.RouteMissing, connection.RouteKept} {
			states, err := routes.Refresh(t.Context(), rs)
			if err != nil {
				t.Fatal(err)
			}
			for i, got := range states {
				if got != want {
					t.Fatalf("route %d: state %v, want %v", i, got, want)
				}
			}
		}
	})
}

func TestLimiter(t *testing.T) {
	t.Parallel()
	client, raw, clock := setup(t)
	limiter := redis.NewLimiter(client, clock.Now, 60, 20)
	user := connection.UserID(uuid.New())

	var allowed atomic.Int32
	var wg sync.WaitGroup
	for range 60 {
		wg.Go(func() {
			wait, err := limiter.Take(t.Context(), user)
			if err != nil {
				t.Error(err)
			}
			if wait == 0 {
				allowed.Add(1)
			} else if wait != time.Second {
				t.Errorf("wait %v, want 1s", wait)
			}
		})
	}
	wg.Wait()
	if n := allowed.Load(); n != 20 {
		t.Errorf("%d messages at once, want 20", n)
	}
	clock.Advance(999 * time.Millisecond)
	if wait, err := limiter.Take(t.Context(), user); err != nil || wait != time.Millisecond {
		t.Errorf("after 999 ms: wait %v, %v", wait, err)
	}
	clock.Advance(time.Millisecond)
	if wait, err := limiter.Take(t.Context(), user); err != nil || wait != 0 {
		t.Errorf("after 1 s: wait %v, %v", wait, err)
	}
	if wait, err := limiter.Take(t.Context(), connection.UserID(uuid.New())); err != nil || wait != 0 {
		t.Errorf("another user: wait %v, %v", wait, err)
	}
	if ttl := raw.PTTL(t.Context(), "rl:msg:"+user.String()).Val(); ttl <= 0 || ttl > 2*time.Minute {
		t.Errorf("time to live %v", ttl)
	}
}

func TestTLS(t *testing.T) {
	t.Parallel()
	testkit.CheckRedisTLS(t, func(ctx context.Context, addr, password string, tlsConfig *tls.Config) error {
		client := redis.New(addr, password, tlsConfig, unmeasured, func(string, bool) {})
		defer client.Close()
		_, err := redis.NewRoutes(client, time.Now).Put(ctx, connectiontest.NewRoute("a:9090"))
		return err
	})
}

func TestRedisAway(t *testing.T) {
	t.Parallel()
	var opened atomic.Bool
	client := redis.New("127.0.0.1:1", "", nil, unmeasured, func(_ string, open bool) { opened.Store(open) })
	defer client.Close()
	routes := redis.NewRoutes(client, time.Now)
	start := time.Now()
	for range 5 {
		if _, err := routes.Put(context.Background(), connectiontest.NewRoute("a:9090")); err == nil {
			t.Fatal("no error")
		}
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("took %v", took)
	}
	if !opened.Load() {
		t.Error("the breaker did not open")
	}
}
