package onelog

import (
	"context"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

var (
	firstSeed  = flag.Uint64("seed", 1, "first random world")
	oneReplica = flag.Bool("one-replica", true, "some plain writes without an answer reach one replica only")
	worlds     = flag.Uint64("worlds", 40, "how many random worlds")
)

// A user gets and sends messages, reads and links websites, while the database
// fails and masters change. Repeat one world with -seed=N -worlds=1.
func TestRandomWorlds(t *testing.T) {
	for _, mode := range []struct {
		name  string
		split userlog.Split
	}{{"tables", splitTables}, {"journal", journal}} {
		t.Run(mode.name, func(t *testing.T) {
			var mu sync.Mutex
			all := map[string]int{}
			t.Cleanup(func() { t.Logf("%d worlds from seed %d: %v", *worlds, *firstSeed, all) })
			for seed := *firstSeed; seed < *firstSeed+*worlds; seed++ {
				t.Run(fmt.Sprint(seed), func(t *testing.T) {
					t.Parallel()
					synctest.Test(t, func(t *testing.T) {
						n := randomWorld(t, seed, mode.split)
						mu.Lock()
						defer mu.Unlock()
						for what, times := range n {
							all[what] += times
						}
					})
				})
			}
		})
	}
}

// randomWorld returns how often things happened.
func randomWorld(t *testing.T, seed uint64, split userlog.Split) map[string]int {
	w := newWorld(t, seed, split)
	defer w.end()
	r := rand.New(rand.NewPCG(seed, 100))
	w.serve(false)
	w.register(r, false)
	w.connect(w.phone)
	time.Sleep(time.Second)

	w.mu.Lock()
	w.rare = []int{0, 200, 50, 15, 5}[r.IntN(5)]
	w.mu.Unlock()
	pace := []time.Duration{30 * time.Millisecond, 300 * time.Millisecond, 2 * time.Second, 15 * time.Second}[r.IntN(4)]
	long := min(max(100*pace, 30*time.Second), 6*time.Minute)
	over := time.Now().Add(long)
	w.say("rare %d, pace %v, long %v", w.rare, pace, long)

	var busy sync.WaitGroup
	// loop does something again and again, in some of the worlds.
	loop := func(id uint64, oneIn int, gap time.Duration, step func(r *rand.Rand)) {
		r := rand.New(rand.NewPCG(seed, 1000+id))
		if r.IntN(oneIn) > 0 {
			return
		}
		busy.Go(func() {
			for time.Now().Before(over) {
				time.Sleep(time.Duration(r.Int64N(int64(2 * gap))))
				if r.IntN(8) == 0 { // a burst
					for range r.IntN(8) {
						step(r)
					}
				}
				step(r)
			}
		})
	}
	group := w.uuid().String()
	stranger := w.uuid().String()
	me := w.owner.String()
	for i := range uint64(2) {
		p := &person{user: w.uuid().String(), device: w.uuid().String()}
		p.chat = userlog.Direct(p.user)
		loop(i, 2, pace, func(r *rand.Rand) { w.send(r, p) })
	}
	mine := &person{user: me, device: w.phone.id.String(), chat: userlog.Group(group)}
	loop(2, 2, pace, func(r *rand.Rand) { w.send(r, mine) })
	for i, p := range []*person{
		{user: w.members[0], device: w.uuid().String(), chat: userlog.Group(group)},
		{user: w.members[1], device: w.uuid().String(), chat: userlog.Group(group)},
		{user: me, device: w.phone.id.String(), chat: userlog.Direct(stranger)},
	} {
		var before *item
		var onTheWay sync.WaitGroup
		loop(3+uint64(i), 2, pace, func(r *rand.Rand) {
			it, op := w.newCopy(p)
			prev := before
			before = it
			if r.IntN(3) > 0 { // the worker brings one after the other
				onTheWay.Wait()
				w.bring(r, it, op, prev)
				return
			}
			seed := r.Uint64()
			busy.Add(1)
			onTheWay.Go(func() {
				defer busy.Done()
				r := rand.New(rand.NewPCG(seed, 1))
				w.bring(r, it, op, prev)
				if r.IntN(4) == 0 { // and once more, later
					time.Sleep(time.Duration(r.Int64N(int64(90 * time.Second))))
					w.bring(r, it, op, prev)
				}
			})
			if r.IntN(3) == 0 { // two workers have the same one
				w.bring(r, it, op, prev)
			}
		})
	}
	loop(6, 2, pace, func(r *rand.Rand) { w.tick(r, stranger) })
	loop(7, 4, 5*pace, func(r *rand.Rand) { w.groupEvent(r, group) })
	loop(8, 4, 5*pace, func(r *rand.Rand) { w.missedCall(r, stranger) })
	loop(9, 2, 2*pace, func(r *rand.Rand) { w.markRead(r, w.phone) })
	loop(10, 2, long/6, func(r *rand.Rand) { // websites
		d := w.register(r, true)
		w.connect(d)
		for range r.IntN(5) {
			time.Sleep(time.Duration(r.Int64N(int64(long / 20))))
			w.markRead(r, d)
		}
		if r.IntN(3) > 0 {
			w.remove(r, d)
		}
	})
	loop(11, 2, long/8, func(r *rand.Rand) { // the phone is away
		w.disconnect(w.phone)
		time.Sleep(time.Duration(r.Int64N(int64(long / 6))))
		w.connect(w.phone)
	})
	loop(12, 3, long/6, func(r *rand.Rand) { // it confirms nothing for a while
		w.mu.Lock()
		w.phone.silent = true
		w.mu.Unlock()
		time.Sleep(time.Duration(r.Int64N(int64(time.Minute))))
		w.mu.Lock()
		w.phone.silent = false
		w.mu.Unlock()
	})
	loop(13, 1, []time.Duration{long / 6, 2 * time.Second}[r.IntN(2)], w.changeMaster)
	loop(14, 2, long/4, w.outage)
	busy.Wait()
	return w.finish(r)
}

// changeMaster lets another server take over, in one of the ways that happen.
func (w *world) changeMaster(r *rand.Rand) {
	w.mu.Lock()
	old, warm := w.newest, r.IntN(2) == 0
	w.mu.Unlock()
	some := func(most time.Duration) { time.Sleep(time.Duration(r.Int64N(int64(most)))) }
	switch r.IntN(12) {
	default:
		w.changeInTheMiddle(r)
	case 0: // a deploy
		old.close()
		some(3 * time.Second)
		w.serve(warm)
	case 1: // a crash
		old.kill()
		some(12 * time.Second)
		w.serve(warm)
	case 2: // it does not notice, and goes on
		w.serve(warm)
		some(20 * time.Second)
		old.close()
	case 3: // it stands still, is replaced, and goes on
		old.pause(time.Minute)
		some(20 * time.Second)
		w.serve(warm)
		time.Sleep(time.Minute)
		some(10 * time.Second)
		old.close()
	case 4: // it stands still, and stays the master
		old.pause(time.Duration(r.Int64N(int64(8 * time.Second))))
	case 5:
		old.newRing()
	}
}

// changeInTheMiddle lets the master change just before or after some call lands.
func (w *world) changeInTheMiddle(r *rand.Rand) {
	what := []string{"write", "write", "write_plain", "write_plain", "confirm", "confirm", "claim", "load", "load_plain", "load_entries", "load_finished", "load_progress", "ids", "push", "kafka", "put_hint", "delete_hints"}[r.IntN(17)]
	first, dies, warm, wait := r.IntN(2) == 0, r.IntN(2) == 0, r.IntN(2) == 0, time.Duration(r.Int64N(int64(15*time.Second)))
	over := make(chan struct{})
	w.next(what, func(s *server, land func() error) (err error) {
		defer close(over)
		if s != w.newestNow() {
			return land()
		}
		w.say("%s is replaced at %s, before it lands: %v, dies: %v", s.name, what, first, dies)
		if !first {
			err = land()
		}
		if dies {
			s.kill()
		}
		next := w.serve(warm)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = next.actors.Do(ctx, w.owner, actor.Wake{}) // it loads the log
		if first {
			err = land()
		}
		if !dies {
			w.wg.Go(func() { time.Sleep(wait); s.close() })
		}
		return err
	})
	select {
	case <-over:
		time.Sleep(wait)
	case <-time.After(20 * time.Second):
		w.next(what, nil)
	}
}

func (w *world) newestNow() *server { w.mu.Lock(); defer w.mu.Unlock(); return w.newest }

// outage lets something fail for some seconds.
func (w *world) outage(r *rand.Rand) {
	d := time.Duration(r.Int64N(int64(20 * time.Second)))
	w.mu.Lock()
	until := time.Now().Add(d)
	switch what := r.IntN(6); what {
	case 0:
		w.note("no plain writes for %v", d)
		w.down["write_plain"] = until
	case 1:
		w.note("no heavy writes for %v", d)
		w.down["write"], w.down["claim"] = until, until
	case 2:
		w.note("no ZooKeeper for %v", d)
		w.down["confirm"] = until
	case 3:
		w.note("no Kafka for %v", d)
		w.down["kafka"] = until
	case 4:
		w.note("slow workers for %v", 2*d)
		w.kafka[copies].stuck, w.kafka[receipts].stuck = time.Now().Add(2*d), time.Now().Add(2*d)
	case 5:
		for _, n := range w.around {
			if r.IntN(3) == 0 {
				w.note("nobody can write to %s for %v", short(n.id), 3*d)
				n.away = time.Now().Add(3 * d)
			}
		}
	}
	w.mu.Unlock()
	time.Sleep(d)
}

// finish lets everything become quiet, and checks what is left. It returns how often
// things happened until then.
func (w *world) finish(r *rand.Rand) map[string]int {
	w.mu.Lock()
	clear(w.hooks)
	w.note("everything works again")
	w.rare = 0
	clear(w.down)
	servers := slices.Clone(w.servers[:len(w.servers)-1])
	var online []*device
	for _, d := range w.devices {
		d.silent = false
		if !d.removed {
			online = append(online, d)
		}
	}
	wait := time.Until(w.late)
	w.mu.Unlock()
	for _, s := range servers {
		if !s.isDead() {
			s.close()
		}
	}
	for _, d := range online {
		w.connect(d)
	}
	time.Sleep(max(wait, 0) + 2*time.Minute)
	// Something real above everything that failed writes have left.
	p := &person{user: w.uuid().String(), device: w.uuid().String()}
	p.chat = userlog.Direct(p.user)
	w.send(r, p)
	q := &person{user: w.members[2], device: w.uuid().String(), chat: userlog.Group(w.uuid().String())}
	it, op := w.newCopy(q)
	w.bring(r, it, op, nil)
	time.Sleep(3 * time.Minute)
	w.check()
	time.Sleep(12 * time.Minute) // the actor stops
	w.mu.Lock()
	s := w.newest
	w.mu.Unlock()
	if s.actors.Has(w.owner) {
		w.mu.Lock()
		w.wrong("the actor of a quiet user does not stop")
		w.mu.Unlock()
	}
	w.checkTables()
	w.mu.Lock()
	n := maps.Clone(w.n)
	w.mu.Unlock()
	w.repeatAll(r)
	return n
}

// repeatAll gives everything to a new master once more. He must know all of it.
func (w *world) repeatAll(r *rand.Rand) {
	w.mu.Lock()
	had := map[*device]int{}
	for _, d := range w.devices {
		had[d] = len(d.entries)
	}
	records := len(w.kafka[copies].records) + len(w.kafka[receipts].records)
	items := w.items
	old := w.newest
	w.mu.Unlock()
	old.close()
	w.serve(false)
	for _, it := range items {
		if !it.done || it.at == nil {
			continue
		}
		chat := userlog.Direct(it.line.sender)
		if it.line.group != "" {
			chat = userlog.Group(it.line.group)
		}
		if it.direct || it.toGroup {
			answer, _, err := w.do(r, actor.Send{Send: userlog.Send{Chat: chat, SendRequest: &chatv1.SendRequest{
				Sender: &chatv1.Sender{UserId: it.line.sender, DeviceId: "another"}, MessageId: it.id, Content: text()}}})
			if resp, _ := answer.(*chatv1.SendResponse); err != nil || resp.Result != chatv1.SendResult_SEND_RESULT_ID_CONFLICT {
				w.mu.Lock()
				w.wrong("the log answers %v, %v to the id of %s", resp, err, short(it.id))
				w.mu.Unlock()
			}
			continue
		}
		if it.ownCopy {
			continue // perhaps it was not saved, because there was no other device
		}
		m := &chatv1.Message{MessageId: it.id, Chat: chat, SenderId: it.line.sender, SenderDeviceId: "d", SavedAtMs: it.at.SavedAtMs, Content: text()}
		_, _, err := w.do(r, actor.Append{Entry: &chatv1.LogEntry{EntryId: it.id, Body: &chatv1.LogEntry_Message{Message: m}}})
		if err != nil {
			w.mu.Lock()
			w.wrong("a copy that comes again: %v", err)
			w.mu.Unlock()
		}
	}
	time.Sleep(time.Minute)
	w.mu.Lock()
	defer w.mu.Unlock()
	for d, n := range had {
		if len(d.entries) != n {
			w.wrong("device %s got %d entries again from a new master", short(d.id.String()), len(d.entries)-n)
		}
	}
	if n := len(w.kafka[copies].records) + len(w.kafka[receipts].records); n != records {
		w.wrong("a new master sent %d tasks again", n-records)
	}
}
