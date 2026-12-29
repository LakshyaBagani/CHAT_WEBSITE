package simulation

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// faults makes things go wrong until it is healed.
type faults struct {
	w    *world
	rare int // one of so many calls goes wrong

	// guarded by w.mu
	healed bool
	down   string                      // "cassandra" or "kafka": all calls to it fail
	next   map[string]string           // what happens to the next call
	slow   map[string]time.Duration    // each call to it takes so much longer
	some   map[string]int              // one of so many calls to it is lost, also in a healed world
	busy   map[shardroute.ShardID]bool // its master is changing
	away   int                         // so many whole servers are
}

// carry makes a call to the world outside, and perhaps lets it go wrong.
func (f *faults) carry(where string, canBeLate bool, do func() error) error {
	w := f.w
	w.mu.Lock()
	what := "works"
	if next := f.next[where]; next != "" {
		what = next
		delete(f.next, where)
		w.noted(event{what: where, fault: what})
	} else if f.down == where {
		what = "is lost"
	} else if n := f.some[where]; n > 0 && w.rnd.IntN(n) == 0 {
		what = "is lost"
		w.noted(event{what: where, fault: what})
	} else if !f.healed && w.rnd.IntN(f.rare) == 0 {
		ways := []string{"is lost", "works without an answer", "arrives late", "takes long"}
		if w.place(where) {
			ways = append(ways, "arrives twice")
		}
		what = ways[w.rnd.IntN(len(ways))]
		w.n[where+" "+what]++
		w.noted(event{what: where, fault: what})
	}
	slower := f.slow[where]
	w.mu.Unlock()
	time.Sleep(slower)
	switch what {
	case "arrives late":
		if canBeLate {
			w.calls.Go(func() { w.sleep(0, 4*time.Second); _ = do() })
		}
		return actor.ErrUnknown
	case "is lost":
		return actor.ErrUnknown
	case "works without an answer":
		_ = do()
		return actor.ErrUnknown
	case "takes long":
		w.sleep(0, 4*time.Second)
	case "arrives twice":
		defer w.calls.Go(func() { w.sleep(0, 4*time.Second); _ = do() })
	}
	return do()
}

func (w *world) heal() { w.set(func() { w.faults.healed = true }); w.seen.Healed() }

func (w *world) troubled() bool { w.mu.Lock(); defer w.mu.Unlock(); return !w.faults.healed }

// change says how a shard gets a new master.
type change string

const (
	killed     change = "killed"
	handedOver change = "handed over"
	paused     change = "paused"
	pausedLong change = "paused for longer than its session"
	cutOff     change = "cut off from ZooKeeper only"
	// The process stops for a minute, and then goes on where it was.
	pausedMinute change = "paused for a minute"
)

var changes = []change{killed, handedOver, paused, pausedLong, cutOff}

// changeMaster changes the master of a shard in one of the ways, unless this
// happens already. It returns when the old one is gone.
func (f *faults) changeMaster(id shardroute.ShardID, how change) {
	w := f.w
	w.mu.Lock()
	m := w.masters[id]
	if f.busy[id] {
		w.mu.Unlock()
		return
	}
	f.busy[id] = true
	w.n["master "+string(how)]++
	w.noted(event{server: m.at.addr, what: "master of " + string(id), fault: string(how)})
	w.mu.Unlock()
	defer w.set(func() { f.busy[id] = false })

	unaware := func() { // the old one does not know that it was replaced
		w.set(func() { w.old[id] = m })
		w.takeOver(id)
	}
	aware := func() {
		w.sleep(0, 3*time.Second)
		w.set(func() { m.over = true; delete(w.old, id) })
		w.attachAgain(id) // now every Connection server knows the new one
		m.registry.Close()
	}
	goOn := make(chan struct{})
	resume := func() { w.set(func() { m.paused = nil }); close(goOn) }
	switch how {
	case killed:
		w.set(func() { m.dead = true })
		w.calls.Go(m.registry.Close)
		w.sleep(5*time.Second, 10*time.Second) // until its session ends
		w.takeOver(id)
	case handedOver:
		w.set(func() { m.over = true })
		m.registry.Close()
		w.sleep(0, time.Second)
		w.takeOver(id)
	case paused:
		w.set(func() { m.paused = goOn })
		w.sleep(0, 5*time.Second)
		resume()
	case pausedLong, pausedMinute:
		w.set(func() { m.paused = goOn })
		w.sleep(8*time.Second, 12*time.Second)
		unaware()
		w.sleep(afterIt(how))
		resume()
		aware()
	case cutOff:
		unaware()
		aware()
	}
}

// afterIt is how long a paused process stays so after somebody has taken over.
func afterIt(how change) (low, high time.Duration) {
	if how == pausedMinute {
		return 50 * time.Second, 60 * time.Second
	}
	return 0, 10 * time.Second
}

// takeOver makes the next master of a shard. The devices attach again when their
// Connection servers hear of it.
func (w *world) takeOver(id shardroute.ShardID) { w.takeOverBy(id, w.running()) }

func (w *world) takeOverBy(id shardroute.ShardID, s *server) {
	w.mu.Lock()
	epoch := max(w.epochs[id], w.masters[id].epoch) + 1
	w.epochs[id] = epoch // ZooKeeper never gives a number twice
	w.mu.Unlock()
	m := w.newMaster(id, epoch, s)
	w.set(func() {
		if w.masters[id].epoch > epoch {
			m.over = true // somebody was faster
			return
		}
		w.masters[id] = m
		w.noted(event{server: s.addr, what: "master of " + string(id), fault: "takes over"})
	})
	w.hearOf(id, m)
	w.attachAgain(id)
	w.sweep(id)
}

// changeServer kills or pauses a whole process: all shards that it is master of,
// its calls to others, and the calls of others to it. The other servers take over
// its shards. One server at a time is away.
func (f *faults) changeServer(s *server, how change) {
	if terms := f.beginStop(s, how, false); terms != nil {
		f.finishStop(s, how, terms)
	}
}

// beginStop kills or pauses a server at this moment, and returns its shards. It
// does nothing and returns nil if this is not possible now. With force it needs
// only one other server that goes on, even if this one is starting again.
func (f *faults) beginStop(s *server, how change, force bool) map[shardroute.ShardID]*master {
	w := f.w
	w.mu.Lock()
	defer w.mu.Unlock()
	others, terms, changing := 0, map[shardroute.ShardID]*master{}, false
	for _, o := range w.servers {
		if o != s && !o.dead && o.paused == nil {
			others++
		}
	}
	for id, m := range w.masters {
		if m.at == s {
			terms[id] = m
			changing = changing || f.busy[id]
		}
	}
	if others == 0 || s.dead || s.paused != nil || !force && (f.away > 0 || changing) {
		return nil
	}
	f.away++
	for id := range terms {
		f.busy[id] = true
	}
	w.n["server "+string(how)]++
	w.noted(event{server: s.addr, what: "the whole server", fault: string(how)})
	if how == killed {
		s.dead = true
		for _, m := range terms {
			m.dead = true
		}
	} else {
		s.paused = make(chan struct{})
	}
	return terms
}

func (f *faults) finishStop(s *server, how change, terms map[shardroute.ShardID]*master) {
	w := f.w
	defer w.set(func() {
		f.away--
		for id := range terms {
			f.busy[id] = false
		}
	})
	still := func(id shardroute.ShardID) bool { // the server can have handed it over
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.masters[id] == terms[id]
	}
	ids := slices.Sorted(maps.Keys(terms))
	if how == killed {
		for _, id := range ids {
			w.calls.Go(terms[id].registry.Close)
		}
		w.sleep(5*time.Second, 10*time.Second) // until its session ends
		for _, id := range ids {
			if still(id) {
				w.takeOver(id)
			}
		}
		w.set(func() { s.dead = false }) // the process has started again, and is master of nothing
		return
	}
	w.sleep(8*time.Second, 12*time.Second)
	for _, id := range ids {
		if still(id) {
			w.set(func() { w.old[id] = terms[id] })
			w.takeOver(id)
		}
	}
	w.sleep(afterIt(how))
	w.set(func() { close(s.paused); s.paused = nil })
	w.sleep(0, 3*time.Second) // until it hears that it is not master any more
	for _, id := range ids {
		w.set(func() {
			terms[id].over = true
			if w.old[id] == terms[id] {
				delete(w.old, id)
			}
		})
		w.attachAgain(id)
		terms[id].registry.Close()
	}
}

func (w *world) attachAgain(id shardroute.ShardID) {
	w.mu.Lock()
	again := map[string]*device{}
	for conn, d := range w.conns {
		if w.shardOf(must(userlog.ParseID[userlog.UserID](d.user))) == id {
			again[conn] = d
		}
	}
	w.mu.Unlock()
	for conn, d := range again {
		w.calls.Go(func() { w.sleep(0, 2*time.Second); w.attach(d, conn) })
	}
}

// sweep wakes the users of a shard that may have unfinished tasks.
func (w *world) sweep(id shardroute.ShardID) {
	w.mu.Lock()
	m := w.masters[id]
	var users []userlog.UserID
	for u := range w.owned {
		if w.shardOf(u) == id {
			users = append(users, u)
		}
	}
	w.mu.Unlock()
	for _, u := range users {
		if w.store.Hints(u) > 0 && !m.registry.Has(u) {
			m.registry.Tell(u, actor.Wake{})
		}
	}
}

func (w *world) sweeps() {
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-time.After(time.Minute):
		}
		for i := range shardCount {
			w.sweep(shardID(i))
		}
	}
}

func shardID(i int) shardroute.ShardID { return shardroute.ShardID(fmt.Sprintf("s%d", i)) }

// changeConsumer gives a partition to another consumer, which starts at the
// committed offset. The old one does not notice it for a while.
func (w *world) changeConsumer(p *partition) {
	w.mu.Lock()
	old := p.stop
	w.n["consumer changed"]++
	w.noted(event{what: "a consumer", fault: "stops, and another one goes on"})
	w.mu.Unlock()
	p.start()
	w.calls.Go(func() {
		if w.random(2) == 0 {
			w.sleep(0, 10*time.Second)
		}
		old()
	})
}

// trouble changes masters, consumers and connections until the world is healed.
func (w *world) trouble() {
	for w.troubled() {
		w.sleep(200*time.Millisecond, 3*time.Second)
		if w.setting.Journal && w.random(4) == 0 {
			w.moreTrouble()
			continue
		}
		switch w.random(5) {
		case 4:
			s, how := w.servers[w.random(serverCount)], []change{killed, pausedLong}[w.random(2)]
			w.calls.Go(func() { w.faults.changeServer(s, how) })
		case 0:
			id, how := shardID(w.random(shardCount)), changes[w.random(len(changes))]
			w.calls.Go(func() { w.faults.changeMaster(id, how) })
		case 1:
			w.mu.Lock()
			var list []*partition
			for _, name := range []string{"chat.copies", "chat.copies.retry", "chat.receipts"} {
				for _, p := range w.topics[name].parts {
					if len(p.records) > 0 {
						list = append(list, p)
					}
				}
			}
			w.mu.Unlock()
			if len(list) > 0 {
				w.changeConsumer(list[w.random(len(list))])
			}
		default:
			list := w.usable()
			d := list[w.random(len(list))]
			if w.random(2) == 0 {
				w.connect(d) // perhaps before the end of the old connection is known
				continue
			}
			w.disconnect(d)
			w.calls.Go(func() { w.sleep(0, 20*time.Second); w.connectIfOffline(d) })
		}
	}
}

// usable returns the devices that are not removed, in a fixed order.
func (w *world) usable() []*device {
	w.mu.Lock()
	defer w.mu.Unlock()
	var list []*device
	for _, d := range w.devices {
		if !d.removed {
			list = append(list, d)
		}
	}
	slices.SortFunc(list, func(a, b *device) int { return strings.Compare(a.id, b.id) })
	return list
}

func (w *world) connectIfOffline(d *device) {
	w.mu.Lock()
	skip := d.conn != "" || d.removed
	w.mu.Unlock()
	if !skip {
		w.connect(d)
	}
}

// remove unlinks a device: the event of the User service reaches Chat.
func (w *world) remove(d *device) {
	defer w.seen.Unlink(d.id)()
	w.mu.Lock()
	d.removed = true
	w.cut(d)
	w.mu.Unlock()
	u := must(userlog.ParseID[userlog.UserID](d.user))
	event := &userv1.UserEvent{Meta: &commonv1.EventMeta{EventId: w.freshID()}, UserId: d.user,
		Change: &userv1.UserEvent_DeviceRemoved{DeviceRemoved: &userv1.DeviceRemoved{DeviceId: d.id}}}
	w.tell(u, actor.UserEvent{Event: event})
}

// tell repeats an operation of a consumer until the user's master has done it.
func (w *world) tell(u userlog.UserID, op actor.Op) {
	for {
		if registry, ok := (shard{w, w.shardOf(u), w.servers[w.random(serverCount)]}).Actors(u); ok {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := registry.Do(ctx, u, op)
			cancel()
			if err == nil {
				return
			}
			if !errors.Is(err, actor.ErrUnavailable) && !errors.Is(err, actor.ErrBusy) && ctx.Err() == nil {
				w.t.Errorf("%T was refused: %v", op, err)
				return
			}
		}
		w.sleep(100*time.Millisecond, time.Second)
	}
}

func (w *world) freshID() string { w.mu.Lock(); defer w.mu.Unlock(); return w.connID() }

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
