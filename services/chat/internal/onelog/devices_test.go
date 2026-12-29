package onelog

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// device is an app with its database. Its fields are guarded by world.mu.
type device struct {
	id         userlog.DeviceID
	web        bool
	listed     bool      // the User service knows it
	since      time.Time // the log has it; zero: not yet
	removed    bool
	owed       map[string]bool // entries of before that it must get all the same
	conn       string          // empty: offline
	silent     bool            // it confirms nothing
	saved      int64
	seqs       map[int64]string
	entries    []*chatv1.LogEntry // each one once
	known      map[string]int64
	repeats    int
	acking     bool
	readUpTo   map[line]*commonv1.Position // read marks from other devices
	lastPushed int64
}

func (w *world) newDevice(web bool) *device {
	d := &device{id: userlog.DeviceID(w.uuid()), web: web, seqs: map[int64]string{}, known: map[string]int64{},
		readUpTo: map[line]*commonv1.Position{}, owed: map[string]bool{}}
	w.mu.Lock()
	defer w.mu.Unlock()
	d.listed = true
	w.devices = append(w.devices, d)
	if !web {
		w.phone = d
	}
	return d
}

// register gives a device to the log.
func (w *world) register(r *rand.Rand, web bool) *device {
	d := w.newDevice(web)
	kind := commonv1.DeviceKind_DEVICE_KIND_PHONE
	if web {
		kind = commonv1.DeviceKind_DEVICE_KIND_WEB
	}
	w.until(r, func() actor.Op { return actor.RegisterDevice{Device: d.id, Kind: kind} }, nil)
	w.mu.Lock()
	defer w.mu.Unlock()
	d.since = time.Now()
	w.note("device %s is registered, web: %v", short(d.id.String()), web)
	if !web {
		return d
	}
	for _, it := range w.items {
		// It starts where the phone is, so it gets what the phone does not have. A copy
		// of an own message is not saved for one device alone.
		if it.done && w.phone.known[it.id] == 0 && !it.ownCopy {
			d.owed[it.id] = true
		}
	}
	return d
}

func (w *world) remove(r *rand.Rand, d *device) {
	w.mu.Lock()
	w.cut(d)
	d.listed, d.removed = false, true
	for _, it := range w.items { // those on the way may find no other device now
		it.alone = it.alone || !it.done && w.nobodyElse(it)
	}
	w.note("device %s is removed", short(d.id.String()))
	w.mu.Unlock()
	w.userEvent(r, d)
}

func (w *world) connect(d *device) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.cut(d)
	if d.removed {
		return
	}
	d.conn = w.newUUID().String()
	d.lastPushed = d.saved
	w.conns[d.conn] = d
	w.attachLater(d, 0)
}

// attachLater tells the master where a device is, until he knows. w.mu is held.
func (w *world) attachLater(d *device, spread time.Duration) {
	conn := d.conn
	if conn == "" {
		return
	}
	wait := time.Duration(w.rnd.Int64N(int64(spread) + 1))
	r := rand.New(rand.NewPCG(w.rnd.Uint64(), 1))
	w.wg.Go(func() {
		if !w.sleep(wait) {
			return
		}
		for {
			w.mu.Lock()
			now, saved := d.conn, d.saved
			w.mu.Unlock()
			if now != conn {
				return
			}
			_, _, err := w.do(r, actor.Attach{Device: d.id, Route: actor.Route{Server: "c", Conn: conn}, Saved: saved})
			if err == nil {
				return
			}
			w.mu.Lock()
			if errors.Is(err, userlog.ErrDeviceGone) && !d.removed {
				w.wrong("device %s is gone for the log", short(d.id.String()))
			}
			w.mu.Unlock()
			if !w.sleep(w.between(200*time.Millisecond, 2*time.Second)) {
				return
			}
		}
	})
}

// cut ends the connection of a device. w.mu is held.
func (w *world) cut(d *device) {
	if d.conn == "" {
		return
	}
	conn, r := d.conn, rand.New(rand.NewPCG(w.rnd.Uint64(), 2))
	delete(w.conns, conn)
	d.conn = ""
	if w.rare > 0 && w.rnd.IntN(3) == 0 {
		return // nobody is told
	}
	w.wg.Go(func() { _, _, _ = w.do(r, actor.Detach{Device: d.id, Conn: conn}) })
}

func (w *world) disconnect(d *device) { w.mu.Lock(); w.cut(d); w.mu.Unlock() }

// Push implements actor.Deliverer.
func (s *server) Push(_ context.Context, to actor.Route, id userlog.DeviceID, entries []*chatv1.LogEntry) (actor.PushOutcome, error) {
	outcome, err := call(s, "push", func() (actor.PushOutcome, error) {
		w := s.w
		w.mu.Lock()
		defer w.mu.Unlock()
		d := w.conns[to.Conn]
		if d == nil {
			return actor.PushNoRoute, nil
		}
		if d.id != id {
			w.wrong("a push for another device")
		}
		if w.rare > 0 && w.rnd.IntN(2*w.rare) == 0 { // the connection breaks on the way
			entries = entries[:w.rnd.IntN(len(entries)+1)]
			defer w.cut(d)
		}
		w.receive(s, d, entries)
		return actor.PushQueued, nil
	})
	if err != nil {
		return actor.PushFailed, err
	}
	return outcome, nil
}

// Close implements actor.Deliverer.
func (s *server) Close(_ context.Context, to actor.Route, id userlog.DeviceID, _ bool) error {
	_, err := call(s, "close", func() (struct{}, error) {
		s.w.mu.Lock()
		defer s.w.mu.Unlock()
		if d := s.w.conns[to.Conn]; d != nil {
			if !d.removed {
				s.w.wrong("the connection of device %s, which is in use, was closed", short(id.String()))
			}
			s.w.cut(d)
		}
		return struct{}{}, nil
	})
	return err
}

// Routes implements actor.RouteSource: Redis.
func (s *server) Routes(context.Context, userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	return call(s, "routes", func() (map[userlog.DeviceID]actor.Route, error) {
		s.w.mu.Lock()
		defer s.w.mu.Unlock()
		found := map[userlog.DeviceID]actor.Route{}
		for _, d := range s.w.devices {
			if d.conn != "" {
				found[d.id] = actor.Route{Server: "c", Conn: d.conn}
			}
		}
		return found, nil
	})
}

// Devices implements actor.DeviceLister: the User service.
func (s *server) Devices(context.Context, userlog.UserID) ([]userlog.Listed, error) {
	return call(s, "devices", func() (list []userlog.Listed, _ error) {
		s.w.mu.Lock()
		defer s.w.mu.Unlock()
		for _, d := range s.w.devices {
			kind := commonv1.DeviceKind_DEVICE_KIND_PHONE
			if d.web {
				kind = commonv1.DeviceKind_DEVICE_KIND_WEB
			}
			if d.listed {
				list = append(list, userlog.Listed{ID: d.id.String(), Kind: kind, Active: true})
			}
		}
		return list, nil
	})
}

// receive saves entries as the app does, and checks each one. w.mu is held.
func (w *world) receive(s *server, d *device, entries []*chatv1.LogEntry) {
	name := short(d.id.String())
	for _, e := range entries {
		w.note("%s pushes %d %s to %s", s.name, e.Seq, short(e.EntryId), name)
		if e.PrevSeq != nil {
			w.wrong("device %s got a prev_seq", name)
		}
		if w.ids[e.Seq] != e.EntryId {
			w.wrong("device %s got seq %d for %s, which was saved for %q", name, e.Seq, short(e.EntryId), short(w.ids[e.Seq]))
		} else if !w.landed[e.Seq] {
			w.wrong("device %s got seq %d before it was saved", name, e.Seq)
		}
		if id, had := d.seqs[e.Seq]; had {
			if id != e.EntryId {
				w.wrong("device %s got seq %d for two entries", name, e.Seq)
			}
			d.repeats++
			continue
		}
		if e.Seq <= d.saved && e.GetReceipts() != nil && !w.config.Limits.Split.Journal {
			d.seqs[e.Seq] = e.EntryId
			continue // ticks that a failed write left: only the journal recognises them
		}
		if e.Seq <= d.saved {
			w.wrong("device %s gets seq %d (%s) after it had confirmed %d", name, e.Seq, short(e.EntryId), d.saved)
		}
		if at := d.known[e.EntryId]; at > 0 && e.GetReceipts() == nil {
			w.wrong("device %s got entry %s twice, as %d and %d", name, short(e.EntryId), at, e.Seq)
		}
		d.seqs[e.Seq], d.known[e.EntryId], d.saved = e.EntryId, e.Seq, max(d.saved, e.Seq)
		d.entries = append(d.entries, e)
		w.onDevice[e.EntryId] = true
		if sync := e.GetReadSync(); sync != nil {
			for _, u := range sync.Read {
				raise(d.readUpTo, line{u.SenderId, groupOf(sync.Chat)}, u.UpTo)
			}
		}
	}
	if d.silent || d.acking || len(entries) == 0 {
		return
	}
	d.acking = true
	wait := time.Duration(w.rnd.Int64N(int64(300 * time.Millisecond)))
	r := rand.New(rand.NewPCG(w.rnd.Uint64(), 3))
	w.wg.Go(func() {
		time.Sleep(wait)
		w.mu.Lock()
		d.acking = false
		seq, online := d.saved, d.conn != ""
		to := w.route(r)
		lost := w.rare > 0 && w.rnd.IntN(2*w.rare) == 0
		if online && !lost {
			w.note("device %s confirms %d at %s", name, seq, to.name)
		}
		w.mu.Unlock()
		if online && !lost && to.gate() == nil {
			to.actors.Tell(w.owner, actor.Ack{Device: d.id, Seq: seq}) // tried once
		}
	})
}
