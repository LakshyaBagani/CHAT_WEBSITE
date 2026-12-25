//go:build integration

package redis_test

import (
	"context"
	"crypto/tls"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/presencetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/presence/internal/redis"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func unmeasured(context.Context, string, string) func(error) { return func(error) {} }

func itoa(at time.Time) string { return strconv.FormatInt(at.UnixMilli(), 10) }

func setup(t *testing.T) (*redis.Client, *goredis.Client) {
	t.Helper()
	addr := testkit.Redis(t)
	client := redis.New(addr, "", nil, unmeasured, func(string, bool) {})
	raw := goredis.NewClient(&goredis.Options{Addr: addr})
	t.Cleanup(func() {
		_ = client.Close()
		_ = raw.Close()
	})
	return client, raw
}

func TestStore(t *testing.T) {
	t.Parallel()
	client, raw := setup(t)
	store := redis.NewStore(client, presencetest.TTL)
	presencetest.CheckStore(t, store)
	ctx, now := t.Context(), time.Now().Truncate(time.Millisecond)
	ends := func(key string) {
		t.Helper()
		if ttl := raw.PTTL(ctx, key).Val(); ttl <= 80*time.Second || ttl > 90*time.Second {
			t.Errorf("%s: time to live %v", key, ttl)
		}
	}

	t.Run("form of the keys", func(t *testing.T) {
		d, conn, group := presencetest.NewDevice(presencetest.NewUser()), presencetest.NewConn(), presence.InGroup(presence.GroupID(uuid.New()))
		if _, err := store.Open(ctx, d, conn, now); err != nil {
			t.Fatal(err)
		}
		if err := store.Watch(ctx, d, group, now); err != nil {
			t.Fatal(err)
		}
		expires := now.Add(90 * time.Second)
		if got := raw.HGet(ctx, "pres:open:"+d.User.String(), d.ID.String()).Val(); got != conn.String()+"|"+itoa(expires) {
			t.Errorf("open %q", got)
		}
		if got := raw.Get(ctx, "pres:seen:"+d.User.String()).Val(); got != itoa(now) {
			t.Errorf("seen %q", got)
		}
		watch, field := "pres:watch:g:"+group.ID(), d.User.String()+":"+d.ID.String()
		if got := raw.HGet(ctx, watch, field).Val(); got != itoa(expires) {
			t.Errorf("watch %q", got)
		}
		if got := raw.Get(ctx, "pres:watching:"+d.ID.String()).Val(); got != "g:"+group.ID() {
			t.Errorf("watching %q", got)
		}
		for _, key := range []string{"pres:open:" + d.User.String(), watch, "pres:watching:" + d.ID.String()} {
			ends(key)
		}
		if ttl := raw.HPTTL(ctx, watch, field).Val(); len(ttl) != 1 || ttl[0] <= 0 {
			t.Errorf("a watcher does not end by itself: %v", ttl)
		}
	})

	t.Run("devices that ended are removed", func(t *testing.T) {
		old := presencetest.NewDevice(presencetest.NewUser())
		for i, d := range []presence.Device{old, presencetest.NewDevice(old.User)} {
			if _, err := store.Open(ctx, d, presencetest.NewConn(), now.Add(time.Duration(i)*2*time.Minute)); err != nil {
				t.Fatal(err)
			}
		}
		if n := raw.HLen(ctx, "pres:open:"+old.User.String()).Val(); n != 1 {
			t.Errorf("%d devices, want 1", n)
		}
	})

	t.Run("a deleted account stays forgotten", func(t *testing.T) {
		d := presencetest.NewDevice(presencetest.NewUser())
		raw.HSet(ctx, "acl:user:"+d.User.String(), "_v", 2, "_s", "deleted")
		if came, err := store.Open(ctx, d, presencetest.NewConn(), now); err != nil || came {
			t.Errorf("open: %v, %v", came, err)
		}
		if _, err := store.Refresh(ctx, []presence.DeviceState{{Device: d, Conn: presencetest.NewConn(), Open: true}}, now); err != nil {
			t.Error(err)
		}
		if n := raw.Exists(ctx, "pres:open:"+d.User.String(), "pres:seen:"+d.User.String()).Val(); n != 0 {
			t.Error("keys were written")
		}
	})

	t.Run("one of many devices is the last", func(t *testing.T) {
		u := presencetest.NewUser()
		var came, went atomic.Int32
		all := func(f func(presence.Device, presence.ConnID)) {
			var wg sync.WaitGroup
			for i := range 20 {
				d := presence.Device{User: u, ID: presence.DeviceID{byte(i + 1)}}
				wg.Go(func() { f(d, presence.ConnID{byte(i + 1)}) })
			}
			wg.Wait()
		}
		count := func(n *atomic.Int32) func(bool, error) {
			return func(yes bool, err error) {
				if err != nil {
					t.Error(err)
				}
				if yes {
					n.Add(1)
				}
			}
		}
		all(func(d presence.Device, c presence.ConnID) { count(&came)(store.Open(ctx, d, c, now)) })
		all(func(d presence.Device, c presence.ConnID) {
			count(&went)(store.Close(ctx, d, c, now.Add(time.Second)))
		})
		if came.Load() != 1 || went.Load() != 1 {
			t.Errorf("came online %d times and went offline %d times", came.Load(), went.Load())
		}
	})
}

func TestRedisLosesEverything(t *testing.T) {
	t.Parallel()
	client, raw := setup(t)
	store := redis.NewStore(client, presencetest.TTL)
	now := time.Now()
	person := presencetest.NewUser()
	var ds []presence.DeviceState
	for range 500 {
		ds = append(ds, presence.DeviceState{Device: presencetest.NewDevice(presencetest.NewUser()), Conn: presencetest.NewConn(),
			Open: true, Watching: presence.DirectWith(person)})
	}
	for range 2 {
		if err := raw.FlushAll(t.Context()).Err(); err != nil {
			t.Fatal(err)
		}
		if err := raw.ScriptFlush(t.Context()).Err(); err != nil {
			t.Fatal(err)
		}
		watching, err := store.Refresh(t.Context(), ds, now)
		if err != nil {
			t.Fatal(err)
		}
		for i, yes := range watching {
			if !yes {
				t.Fatalf("device %d is not restored", i)
			}
		}
		if got, err := store.Watchers(t.Context(), presence.DirectWith(person), now); err != nil || len(got) != 500 {
			t.Errorf("%d watchers, %v", len(got), err)
		}
	}
}

func TestACLs(t *testing.T) {
	t.Parallel()
	client, raw := setup(t)
	acls := redis.NewACLs(client)
	a, b, c, missing := presencetest.NewUser(), presencetest.NewUser(), presencetest.NewUser(), presencetest.NewUser()
	raw.HSet(t.Context(), "acl:user:"+a.String(), "_v", 1, "_s", "active", b.String(), "1")
	raw.HSet(t.Context(), "acl:user:"+b.String(), "_v", 3, "_s", "deleted")
	got, err := acls.Users(t.Context(), []presence.UserQuery{{User: a, Others: []presence.UserID{b, c}}, {User: b}, {User: missing}})
	if err != nil {
		t.Fatal(err)
	}
	if x := got[0]; !x.Known || !x.Active || !x.Blocked[b] || x.Blocked[c] {
		t.Errorf("a: %+v", x)
	}
	if x := got[1]; !x.Known || x.Active {
		t.Errorf("b: %+v", x)
	}
	if got[2].Known {
		t.Error("a missing copy counts as known")
	}
	g := presence.GroupID(uuid.New())
	if acl, err := acls.Group(t.Context(), g, []presence.UserID{a}); err != nil || acl.Known {
		t.Errorf("missing group: %+v, %v", acl, err)
	}
	raw.HSet(t.Context(), "acl:group:"+g.String(), "_v", 1, "_send", "all", a.String(), "a", b.String(), "m")
	acl, err := acls.Group(t.Context(), g, []presence.UserID{a, b, c})
	if err != nil || !acl.Known || !acl.Members[a] || !acl.Members[b] || acl.Members[c] {
		t.Errorf("group: %+v, %v", acl, err)
	}
}

func TestTLS(t *testing.T) {
	t.Parallel()
	testkit.CheckRedisTLS(t, func(ctx context.Context, addr, password string, tlsConfig *tls.Config) error {
		client := redis.New(addr, password, tlsConfig, unmeasured, func(string, bool) {})
		defer client.Close()
		return client.Ping(ctx)
	})
}

func TestRedisAway(t *testing.T) {
	t.Parallel()
	const password = "pw-7f3k-not-for-logs"
	var opened atomic.Bool
	client := redis.New("127.0.0.1:1", password, nil, unmeasured, func(_ string, open bool) { opened.Store(open) })
	defer client.Close()
	store := redis.NewStore(client, presencetest.TTL)
	for range 5 {
		_, err := store.Open(t.Context(), presencetest.NewDevice(presencetest.NewUser()), presencetest.NewConn(), time.Now())
		if err == nil || strings.Contains(err.Error(), password) {
			t.Fatalf("error %v", err)
		}
	}
	if !opened.Load() {
		t.Error("the breaker did not open")
	}
}
