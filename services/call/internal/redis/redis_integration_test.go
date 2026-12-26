//go:build integration

package redis_test

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/call"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/calltest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/call/internal/redis"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func unmeasured(context.Context, string, string) func(error) { return func(error) {} }

func TestRedis(t *testing.T) {
	t.Parallel()
	addr := testkit.Redis(t)
	client := redis.New(addr, "", nil, unmeasured, func(string, bool) {})
	raw := goredis.NewClient(&goredis.Options{Addr: addr})
	t.Cleanup(func() { _, _ = client.Close(), raw.Close() })
	store, ctx := redis.NewStore(client), t.Context()
	calltest.CheckStore(t, store)

	t.Run("form of the keys", func(t *testing.T) {
		now := time.Now().Truncate(time.Millisecond)
		caller, other, g := calltest.NewDevice(calltest.NewUser()), calltest.NewUser(), calltest.NewGroup()
		c := call.Call{ID: calltest.NewCall(), Kind: call.Group, Group: g, Caller: caller, State: call.Ringing, StartedAt: now,
			RingUntil: now.Add(time.Minute), LookAt: now.Add(time.Minute), People: map[call.UserID]call.Person{other: {State: call.Rung}}}
		if _, _, err := store.Create(ctx, c); err != nil {
			t.Fatal(err)
		}
		key, groupKey := "call:"+c.ID.String(), "call:group:"+g.String()
		got := raw.HGetAll(ctx, key).Val()
		if got["kind"] != "group" || got["chat_id"] != g.String() || got["state"] != "ringing" || got["caller"] != caller.User.String() ||
			got["caller_device"] != caller.ID.String() || got["video"] != "0" || got["blocked"] != "0" ||
			!strings.HasPrefix(got["p:"+other.String()], "ringing|") {
			t.Errorf("fields %v", got)
		}
		for _, k := range []string{key, groupKey} {
			// The clock of Docker's machine can be a little behind.
			if ttl := raw.PTTL(ctx, k).Val(); ttl < 12*time.Hour-time.Minute || ttl > 12*time.Hour+time.Second {
				t.Errorf("%s ends in %v", k, ttl)
			}
		}
		if score := raw.ZScore(ctx, "call:timers", c.ID.String()).Val(); int64(score) != c.LookAt.UnixMilli() {
			t.Errorf("timer at %v", score)
		}
		// A person who is gone leaves no field behind.
		c, err := store.Load(ctx, c.ID)
		if err != nil {
			t.Fatal(err)
		}
		c.People = nil
		if saved, err := store.Save(ctx, c); !saved || err != nil {
			t.Fatal(saved, err)
		}
		if raw.HExists(ctx, key, "p:"+other.String()).Val() {
			t.Error("the person is still there")
		}
		raw.HSet(ctx, key, "state", "?")
		if _, err := store.Load(ctx, c.ID); !errors.Is(err, call.ErrDamaged) {
			t.Errorf("damaged call: %v", err)
		}
	})

	t.Run("blocks and members", func(t *testing.T) {
		acls := redis.NewACLs(client)
		a, b, g := calltest.NewUser(), calltest.NewUser(), calltest.NewGroup()
		raw.HSet(ctx, "acl:user:"+a.String(), "_v", 1, "_s", "active", b.String(), "1")
		raw.HSet(ctx, "acl:user:"+b.String(), "_v", 3, "_s", "deleted")
		got, err := acls.Users(ctx, []call.UserQuery{{User: a, Other: b}, {User: b, Other: a}, {User: calltest.NewUser()}})
		if err != nil || got[0] != (call.UserACL{Known: true, Active: true, Blocked: true}) || got[1] != (call.UserACL{Known: true}) || got[2].Known {
			t.Errorf("users: %+v, %v", got, err)
		}
		if acl, err := acls.Group(ctx, g); err != nil || acl.Known {
			t.Errorf("missing group: %+v, %v", acl, err)
		}
		raw.HSet(ctx, "acl:group:"+g.String(), "_v", 7, "_send", "all", a.String(), "a", b.String(), "m")
		if acl, err := acls.Group(ctx, g); err != nil || !acl.Known || acl.Version != 7 || len(acl.Members) != 2 || !acl.Members[a] {
			t.Errorf("everybody: %+v, %v", acl, err)
		}
		if acl, err := acls.Group(ctx, g, a, calltest.NewUser()); err != nil || !acl.Known || acl.Version != 7 || len(acl.Members) != 1 || !acl.Members[a] {
			t.Errorf("one: %+v, %v", acl, err)
		}
	})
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
	for range 5 {
		_, err := redis.NewStore(client).Load(t.Context(), calltest.NewCall())
		if err == nil || errors.Is(err, call.ErrNotFound) || strings.Contains(err.Error(), password) {
			t.Fatalf("error %v", err)
		}
	}
	if !opened.Load() {
		t.Error("the breaker did not open")
	}
}
