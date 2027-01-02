//go:build chaos

package e2e

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/stack"
)

const (
	// soon is the limit for what works again after a failure. An app waits up
	// to a minute before it tries again.
	soon = 100 * time.Second

	crowdSize   = 10
	groupSize   = 5
	writeEvery  = 1800 * time.Millisecond // 60 a minute are allowed, and repeats count
	maxUnsent   = 12
	repairLimit = 4 * time.Minute
)

// crowd is a set of users who write to each other while something fails.
type crowd struct {
	people []*person
	webs   []*app.Device // of the first people
	groups map[string][]*person
	chats  map[*app.Device][]app.Chat // where each device writes

	// Eve is removed from this group and blocked by Bob right before each
	// failure. They do not take part in the traffic.
	admin, bob, eve *person
	guarded         group

	reported map[*app.Device]int // problems that an earlier test has shown
}

func newCrowd(t *testing.T) *crowd {
	c := &crowd{people: people(t, crowdSize), groups: map[string][]*person{}, chats: map[*app.Device][]app.Chat{}, reported: map[*app.Device]int{}}
	for i, p := range c.people {
		for _, step := range []int{1, 2, crowdSize - 1} {
			c.chats[p.Device] = append(c.chats[p.Device], app.Direct(c.people[(i+step)%crowdSize].UserID))
		}
	}
	for first := range 3 {
		var members []*person
		for i := range groupSize {
			members = append(members, c.people[(first*3+i)%crowdSize])
		}
		g := newGroup(t, members[0], members[1:]...)
		c.groups[g.GroupID] = members
		for _, m := range members {
			c.chats[m.Device] = append(c.chats[m.Device], g.chat())
		}
	}
	for _, p := range c.people[:3] {
		web := link(t, p)
		connect(t, web)
		c.webs = append(c.webs, web)
		c.chats[web] = c.chats[p.Device]
	}
	c.admin, c.bob, c.eve = trio(t)
	c.guarded = newGroup(t, c.admin, c.bob, c.eve)
	return c
}

func (c *crowd) devices() []*app.Device {
	var all []*app.Device
	for _, p := range c.people {
		all = append(all, p.Device)
	}
	return append(all, c.webs...)
}

// persist repeats a request until the backend confirms it, as an app does.
func persist(t testing.TB, d *app.Device, method, path string, body any) {
	t.Helper()
	ctx := within(t, soon)
	check(t, app.Persist(ctx, func() error { return d.Do(ctx, method, path, body, nil) }))
}

// shutEveOut ends with a removal and a block that were confirmed just now.
func (c *crowd) shutEveOut(t *testing.T) {
	t.Helper()
	member := c.guarded.path("/members/" + c.eve.UserID)
	persist(t, c.admin.Device, "POST", c.guarded.path("/members"), map[string]any{"user_ids": []string{c.eve.UserID}})
	persist(t, c.bob.Device, "DELETE", "/v1/blocks/"+c.eve.UserID, nil)
	arrives(t, c.bob.Device, say(t, c.eve.Device, c.guarded.chat()))
	arrives(t, c.bob.Device, say(t, c.eve.Device, app.Direct(c.bob.UserID)))
	persist(t, c.admin.Device, "DELETE", member, nil)
	persist(t, c.bob.Device, "PUT", "/v1/blocks/"+c.eve.UserID, nil)
}

// eveIsOut checks that the removal and the block hold.
func (c *crowd) eveIsOut(t *testing.T) {
	t.Helper()
	wantReject(t, c.eve.Device, c.guarded.chat(), app.Say("let me in"), "not_member")
	hidden := say(t, c.eve.Device, app.Direct(c.bob.UserID))
	wantReject(t, c.bob.Device, app.Direct(c.eve.UserID), app.Say("no"), "you_blocked_user")
	inGroup := say(t, c.admin.Device, c.guarded.chat())
	arrives(t, c.bob.Device, inGroup)
	barrier(t, c.admin, c.bob.Device)
	barrier(t, c.admin, c.eve.Device)
	if c.bob.Has(hidden) {
		t.Error("a message of someone who is blocked arrived")
	}
	if c.eve.Has(inGroup) {
		t.Error("someone who was removed got a message")
	}
}

// traffic lets everybody write until stop is called.
func (c *crowd) traffic(ctx context.Context) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, d := range c.devices() {
		wg.Go(func() {
			every := writeEvery
			if d.Kind == app.Website {
				every *= 4 // it shares the limit with the phone
			}
			chats := c.chats[d]
			for i := 0; ; i++ {
				select {
				case <-ctx.Done():
					return
				case <-time.After(every/2 + rand.N(every)):
				}
				if d.Unsent() < maxUnsent {
					d.Send(chats[rand.IntN(len(chats))], app.Say(fmt.Sprint("message ", i)))
				}
			}
		})
	}
	return func() { cancel(); wg.Wait() }
}

// receivers are the devices on which a message to chat must arrive, and the name
// of the chat there.
func (c *crowd) receivers(from *app.Device, chat app.Chat) map[*app.Device]app.Chat {
	to := map[*app.Device]app.Chat{}
	for _, d := range c.devices() {
		switch {
		case d == from:
		case d.UserID == from.UserID:
			to[d] = chat
		case chat.Kind == app.DirectChat && d.UserID == chat.ID:
			to[d] = app.Direct(from.UserID)
		case chat.Kind == app.GroupChat && slices.ContainsFunc(c.groups[chat.ID], func(p *person) bool { return p.UserID == d.UserID }):
			to[d] = chat
		}
	}
	return to
}

// verify compares every message that was confirmed with what each device shows:
// none is missing, none is there twice, and all are in order.
func (c *crowd) verify(t *testing.T) {
	t.Helper()
	all := c.devices()
	eventually(t, "an answer to every message", func() bool {
		return !slices.ContainsFunc(all, func(d *app.Device) bool { return d.Unsent() > 0 })
	})
	confirmed, copies := 0, 0
	deadline := time.Now().Add(soon)
	for _, from := range all {
		for _, chat := range c.chats[from] {
			want := from.Confirmed(chat)
			confirmed += len(want)
			for to, name := range c.receivers(from, chat) {
				got := shownIDs(to, name, from.ID)
				for ; len(got) < len(want) && time.Now().Before(deadline); got = shownIDs(to, name, from.ID) {
					time.Sleep(50 * time.Millisecond)
				}
				copies += len(got)
				if !slices.Equal(got, want) {
					missing := 0
					for _, id := range want {
						if !slices.Contains(got, id) {
							missing++
						}
					}
					t.Errorf("a %s shows %d messages of a sender in a %s chat, want %d; %d are missing", to.Kind, len(got), chat.Kind, len(want), missing)
				}
			}
		}
	}
	repeated, twice := 0, 0
	for _, d := range append(all, c.admin.Device, c.bob.Device, c.eve.Device) {
		problems := d.Problems()
		for _, problem := range problems[c.reported[d]:] {
			t.Errorf("a %s saw a mistake: %s", d.Kind, problem)
		}
		c.reported[d] = len(problems)
		repeated += d.Log().Repeated
		twice += d.Log().Twice
		for reason, n := range d.Answers() {
			if !slices.Contains([]string{"unavailable", "busy", "rate_limited", "prev_missing", "not_member", "you_blocked_user"}, reason) {
				t.Errorf("%d messages got the answer %q", n, reason)
			}
		}
	}
	t.Logf("so far %d messages were confirmed and %d copies are right; %d entries came again and were ignored, %d of them ticks with a new number", confirmed, copies, repeated, twice)
}

// confirmed counts the messages that somebody believes to be sent.
func (c *crowd) confirmed() (n int) {
	for _, d := range append(c.devices(), c.admin.Device) {
		chats := append([]app.Chat{app.Direct(c.bob.UserID), c.guarded.chat()}, c.chats[d]...)
		for _, chat := range chats {
			n += len(d.Confirmed(chat))
		}
	}
	return n
}

// during runs a failure in the middle of traffic, puts everything back, and
// checks the result.
func (c *crowd) during(t *testing.T, failure func(t *testing.T)) {
	t.Cleanup(func() { // also after a failure of the test
		ctx, cancel := context.WithTimeout(context.Background(), repairLimit)
		defer cancel()
		if err := docker.Restore(ctx); err != nil {
			t.Errorf("the containers are not as they were: %v", err)
		}
	})
	stop := c.traffic(t.Context())
	defer stop()
	c.shutEveOut(t)
	failure(t)
	c.eveIsOut(t)
	pause(t, 3*time.Second) // some traffic after the repair
	stop()
	c.verify(t)
	c.eveIsOut(t)
}

// pause lets the traffic go on for a while. There is nothing to wait for.
func pause(t testing.TB, d time.Duration) {
	select {
	case <-t.Context().Done():
	case <-time.After(d):
	}
}

func start(t testing.TB, service string) {
	t.Helper()
	check(t, docker.Start(t.Context(), service))
	check(t, stack.WaitHealthy(within(t, repairLimit), service))
}

// newMaster waits until another server is the master of a shard.
func newMaster(t testing.TB, shard, old string) {
	t.Helper()
	begin := time.Now()
	eventually(t, "a new master", func() bool {
		now := stack.Masters(t.Context())[shard]
		return now != "" && now != old
	})
	t.Logf("another server was the master of %s after %v", shard, time.Since(begin).Round(100*time.Millisecond))
}

func master(t testing.TB, shard string) string {
	t.Helper()
	var name string
	eventually(t, "the masters", func() bool {
		masters := stack.Masters(t.Context())
		name = masters[shard]
		return len(masters) == 2
	})
	return name
}

// works sends a message that has to arrive while something is down.
func (c *crowd) works(t *testing.T, chat app.Chat, to *person) {
	t.Helper()
	begin := time.Now()
	arrives(t, to.Device, say(t, c.admin.Device, chat))
	t.Logf("a %s message arrived after %v", chat.Kind, time.Since(begin).Round(time.Millisecond))
}

func TestChaos(t *testing.T) {
	c := newCrowd(t)
	toBob := app.Direct(c.bob.UserID)

	t.Run("KillChatMaster", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			old := master(t, "s0")
			check(t, docker.Kill(t.Context(), old))
			newMaster(t, "s0", old)
			start(t, old)
		})
	})
	t.Run("StopChatMaster", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			old := master(t, "s1")
			check(t, docker.Stop(t.Context(), old))
			newMaster(t, "s1", old)
			start(t, old)
		})
	})
	t.Run("PauseChatMaster", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			old := master(t, "s0")
			check(t, docker.Pause(t.Context(), old))
			newMaster(t, "s0", old) // its session has ended
			pause(t, 3*time.Second) // the new master works for the same users
			check(t, docker.Unpause(t.Context(), old))
			pause(t, 3*time.Second) // the old one tries to go on
			check(t, stack.WaitHealthy(within(t, repairLimit), old))
		})
	})
	t.Run("KillConnection", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			check(t, docker.Kill(t.Context(), "connection-1"))
			eventually(t, "all devices on the other server", func() bool {
				return !slices.ContainsFunc(c.devices(), func(d *app.Device) bool { return !d.Online() })
			})
			c.works(t, toBob, c.bob)
			start(t, "connection-1")
		})
	})
	t.Run("RestartRedis", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			check(t, docker.Kill(t.Context(), "redis"))
			pause(t, 2*time.Second)
			check(t, docker.Start(t.Context(), "redis"))
			c.eveIsOut(t) // at once, while the lists are still being loaded
			check(t, stack.WaitHealthy(within(t, repairLimit), "redis"))
		})
	})
	t.Run("StopKafka", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			check(t, docker.Stop(t.Context(), "kafka"))
			begin := time.Now()
			c.works(t, toBob, c.bob)
			say(t, c.admin.Device, c.guarded.chat()) // confirmed, and copied later
			pause(t, 30*time.Second-time.Since(begin))
			start(t, "kafka")
		})
	})
	t.Run("RestartPostgres", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			check(t, docker.Kill(t.Context(), "postgres"))
			c.works(t, toBob, c.bob)
			c.works(t, c.guarded.chat(), c.bob)
			start(t, "postgres")
			c.shutEveOut(t) // changes are possible again
		})
	})
	t.Run("RestartServices", func(t *testing.T) { c.during(t, c.restartServices) })
	t.Run("RestartGatewayZooKeeperAndStorage", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			for _, service := range []string{"gateway", "zookeeper", "minio"} {
				check(t, docker.Kill(t.Context(), service))
				start(t, service)
				c.works(t, toBob, c.bob)
			}
		})
	})
	bookies := []string{"bookie-1", "bookie-2", "bookie-3", "bookie-4"}
	bridges := []string{"bridge-1", "bridge-2", "bridge-3"}
	// There is no other store: without this one nobody gets a tick, and afterwards every
	// message that was waiting arrives once.
	t.Run("NothingIsConfirmedWithoutBookKeeper", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			for _, away := range [][]string{bookies, bridges} {
				for _, service := range away {
					check(t, docker.Pause(t.Context(), service))
				}
				pause(t, 3*time.Second) // for answers that were on their way
				before := c.confirmed()
				waits := c.admin.Send(toBob, app.Say("later"))
				pause(t, 15*time.Second)
				if n := c.confirmed() - before; n > 0 {
					t.Errorf("%d messages were confirmed without %v", n, away)
				}
				for _, service := range away {
					check(t, docker.Unpause(t.Context(), service))
				}
				for _, service := range away {
					check(t, stack.WaitHealthy(within(t, repairLimit), service))
				}
				arrives(t, c.bob.Device, final(t, waits).ID)
				c.works(t, toBob, c.bob)
			}
		})
	})
	t.Run("RestartBookKeeper", func(t *testing.T) {
		c.during(t, func(t *testing.T) {
			for _, service := range bookies {
				check(t, docker.Kill(t.Context(), service))
			}
			for _, service := range bookies {
				start(t, service)
			}
			c.works(t, toBob, c.bob)
			for _, service := range bridges {
				check(t, docker.Kill(t.Context(), service))
				start(t, service)
				c.works(t, toBob, c.bob)
			}
		})
	})
}

// restartServices restarts one service after the other. Chat goes on without
// it, and afterwards it works again.
func (c *crowd) restartServices(t *testing.T) {
	bob, toBob := c.bob.Device, app.Direct(c.bob.UserID)
	token := app.Secret("chaos-" + uuid.NewString())
	persist(t, bob, "PUT", "/v1/push/token", map[string]any{"platform": "android", "token": string(token)})
	again := func(kind string, data map[string]any) {
		t.Helper()
		eventually(t, kind, func() bool {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, err := bob.Request(ctx, kind, uuid.NewString(), data)
			return err == nil
		})
	}
	for _, test := range []struct {
		service string
		works   func()
	}{
		{"user", func() { check(t, app.Persist(t.Context(), func() error { return bob.Refresh(t.Context()) })) }},
		{"group", func() { persist(t, bob, "GET", c.guarded.path(""), nil) }},
		{"presence", func() { again("presence.watch", map[string]any{"chat": c.guarded.chat()}) }},
		{"media", func() {
			var u struct {
				FileID string `json:"file_id"`
			}
			key := http.Header{"Idempotency-Key": {uuid.NewString()}}
			ctx := within(t, soon)
			check(t, app.Persist(ctx, func() error {
				return bob.DoWith(ctx, app.Request{Method: "POST", Path: "/v1/media", Header: key, Body: map[string]any{"kind": "photo", "size_bytes": 10}}, &u)
			}))
			persist(t, bob, "GET", "/v1/media/"+u.FileID+"/parts", nil)
		}},
		{"notification", func() {
			bob.Close()
			id := say(t, c.admin.Device, toBob)
			eventually(t, "a push", func() bool {
				return slices.ContainsFunc(pushes.For(token), func(p stack.Push) bool { return p.Data["message_id"] == id })
			})
			connect(t, bob)
		}},
		{"call", func() {
			again("call.start", map[string]any{"call_id": app.NewID(), "chat": app.Direct(c.admin.UserID), "video": false})
		}},
	} {
		check(t, docker.Kill(t.Context(), test.service))
		c.works(t, toBob, c.bob)
		start(t, test.service)
		test.works()
	}
}
