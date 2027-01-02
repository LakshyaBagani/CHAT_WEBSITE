package onelog

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const standsStill = "stands still for a minute and is replaced"

// ways are what can happen to a server in the middle of a call. land is what the
// call does in the store. Each one returns when the server can go on.
var ways = map[string]func(w *world, s *server, before bool, land func() error) error{
	"dies": func(w *world, s *server, before bool, land func() error) error {
		if !before {
			_ = land()
		}
		s.kill()
		w.wg.Go(func() { time.Sleep(5 * time.Second); w.serve(false) })
		return errLost
	},
	"dies, and its last call lands after the load of the new master": func(w *world, s *server, before bool, land func() error) error {
		if !before {
			_ = land()
		}
		s.kill()
		w.wg.Go(func() {
			time.Sleep(5 * time.Second)
			w.serve(true).load()
			if before {
				// An ack that lands now is news for nobody until its device connects or
				// the next load comes.
				acked := w.cursors()
				w.set(func() { w.acked = acked })
				_ = land()
			}
		})
		return errLost
	},
	"is replaced and goes on": func(w *world, s *server, before bool, land func() error) (err error) {
		if !before {
			err = land()
		}
		w.serve(true).load()
		if before {
			err = land()
		}
		w.wg.Go(func() { time.Sleep(10 * time.Second); s.close() })
		return err
	},
	"takes a number of its own": func(_ *world, s *server, before bool, land func() error) (err error) {
		if !before {
			err = land()
		}
		s.newRing()
		if before {
			err = land()
		}
		return err
	},
	standsStill: func(w *world, s *server, before bool, land func() error) (err error) {
		if !before {
			err = land()
		}
		s.pause(time.Minute)
		w.wg.Go(func() {
			time.Sleep(10 * time.Second)
			w.serve(false)
			time.Sleep(time.Minute)
			s.close()
		})
		time.Sleep(time.Minute)
		if before {
			err = land()
		}
		return err
	},
	"stops in good order": func(w *world, s *server, before bool, land func() error) (err error) {
		if !before {
			err = land()
		}
		w.wg.Go(func() { s.close(); w.serve(true) })
		time.Sleep(time.Millisecond)
		if before {
			err = land()
		}
		return err
	},
	"gets no answer": func(_ *world, _ *server, before bool, land func() error) error {
		if !before {
			_ = land()
		}
		return errLost
	},
	"gets no answer, and the call lands later": func(w *world, _ *server, before bool, land func() error) error {
		w.wg.Go(func() {
			time.Sleep(3 * time.Second)
			if before {
				_ = land()
			}
		})
		if !before {
			_ = land()
		}
		return errLost
	},
}

// load makes a server load the log now.
func (s *server) load() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = s.actors.Do(ctx, s.w.owner, actor.Wake{})
}

// actions are what the user and others do when it happens.
var actions = map[string]func(w *world, r *rand.Rand, c *cast){
	"a message":   func(w *world, r *rand.Rand, c *cast) { w.send(r, c.sender) },
	"a copy":      func(w *world, r *rand.Rand, c *cast) { w.oneCopy(r, c.member) },
	"an own copy": func(w *world, r *rand.Rand, c *cast) { w.oneCopy(r, c.mine) },
	"a read":      func(w *world, r *rand.Rand, _ *cast) { w.markRead(r, w.phone) },
	"a copy and then messages": func(w *world, r *rand.Rand, c *cast) {
		var all sync.WaitGroup
		all.Go(func() { w.oneCopy(rand.New(rand.NewPCG(1, 1)), c.member) })
		all.Go(func() { w.markRead(rand.New(rand.NewPCG(2, 1)), w.phone) })
		time.Sleep(2 * time.Millisecond) // the heavy write takes them along
		w.send(r, c.sender)
		w.send(r, c.toGroup)
		all.Wait()
	},
}

// cast are the people around the user.
type cast struct{ sender, member, mine, toGroup *person }

func (w *world) oneCopy(r *rand.Rand, p *person) {
	it, op := w.newCopy(p)
	w.bring(r, it, op, nil)
}

// Every call of a master can be its last one. After it, or instead of it, another
// server takes over, or this one goes on without an answer. In half of the cases no
// device comes back for minutes: then a hint must be enough for all open work.
func TestEveryCrashPoint(t *testing.T) {
	t.Parallel()
	calls := []string{"claim", "load", "load_plain", "load_finished", "load_entries", "load_progress", "load_tasks", "ids", "put_hint", "write_plain", "confirm", "write", "kafka", "push", "give", "delete_hints"}
	var mu sync.Mutex
	reached := map[string]int{}
	t.Run("points", func(t *testing.T) {
		for what := range actions {
			for _, call := range calls {
				for way := range ways {
					for i := range 24 {
						nth, before, offline, idle := 1+i/8, i%2 == 0, i%4 < 2, i%8 < 4
						t.Run(fmt.Sprintf("%s/%s/%s/%d, before %v, offline %v, idle %v", what, call, way, nth, before, offline, idle), func(t *testing.T) {
							t.Parallel()
							synctest.Test(t, func(t *testing.T) {
								if crash(t, what, call, way, nth, before, offline, idle) {
									mu.Lock()
									reached[call]++
									mu.Unlock()
								}
							})
						})
					}
				}
			}
		}
	})
	t.Logf("cases that got to the call: %v", reached)
	for _, call := range calls {
		if reached[call] == 0 && call != "give" { // nothing is given directly while Kafka works
			t.Errorf("no case got to %q", call)
		}
	}
}

func crash(t *testing.T, what, call, way string, nth int, before, offline, idle bool) (reached bool) {
	w := newWorld(t, *firstSeed-1+uint64(nth), journal)
	defer w.end()
	r := rand.New(rand.NewPCG(*firstSeed, 100))
	w.serve(false)
	w.register(r, false)
	w.connect(w.phone)
	w.connect(w.register(r, true))
	group := userlog.Group(w.uuid().String())
	c := &cast{
		sender:  &person{user: w.uuid().String(), device: w.uuid().String()},
		member:  &person{user: w.members[0], device: w.uuid().String(), chat: group},
		mine:    &person{user: w.owner.String(), device: w.phone.id.String(), chat: userlog.Direct(w.uuid().String())},
		toGroup: &person{user: w.owner.String(), device: w.phone.id.String(), chat: group},
	}
	c.sender.chat = userlog.Direct(c.sender.user)
	w.send(r, c.sender)
	w.oneCopy(r, c.member)
	w.oneCopy(r, c.mine)
	time.Sleep(2 * time.Second)
	if idle {
		time.Sleep(10 * time.Minute) // the actor has stopped, and the hint is gone
	}

	var again func(s *server, land func() error) error
	again = func(s *server, land func() error) error {
		if nth--; nth > 0 {
			w.next(call, again)
			return land()
		}
		reached = true
		w.say("%s %s at %s, before it lands: %v", s.name, way, call, before)
		if offline {
			w.mu.Lock()
			for _, d := range w.devices {
				w.cut(d)
			}
			w.mu.Unlock()
		}
		return ways[way](w, s, before, land)
	}
	w.next(call, again)
	actions[what](w, r, c)
	time.Sleep(4 * time.Minute)
	if call == "delete_hints" {
		time.Sleep(5 * time.Minute) // the actor stops
	}
	var acked map[string]int64
	w.set(func() { acked = w.acked })
	if acked == nil {
		acked = w.cursors()
		if way == standsStill {
			w.db(time.Now(), func(*storetest.Memory) {
				for device, seq := range w.unheard { // the last check wants their ticks too
					acked[device] = min(acked[device], seq)
				}
			})
		}
	}
	w.checkUntouched(acked)
	w.finish(r)
	return reached
}
