package actor

import (
	"cmp"
	"context"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

const (
	pushEntries    = 256
	pushBytes      = 256 << 10
	maxUnconfirmed = 512
	resendAfter    = 30 * time.Second
)

// route is a connected device.
type route struct {
	Route
	acked       int64
	sent        int64   // everything up to here is on its way or confirmed
	unconfirmed []int64 // seqs that were sent and not confirmed
	oldest      time.Time
	pushing     bool
	early       int64 // confirmed while a push was on its way, perhaps by that one
}

// lastSent is the highest seq that was sent and not confirmed, or 0.
func (r *route) lastSent() int64 {
	if len(r.unconfirmed) == 0 {
		return 0
	}
	return r.unconfirmed[len(r.unconfirmed)-1]
}

// resendAt is when the device gets its unconfirmed entries again.
func (r *route) resendAt() time.Time {
	if len(r.unconfirmed) == 0 || r.pushing {
		return time.Time{}
	}
	return r.oldest.Add(resendAfter)
}

// unconfirmed reports whether a connected device has not confirmed everything yet.
func (a *Actor) unconfirmed() bool {
	for _, r := range a.routes {
		if len(r.unconfirmed) > 0 {
			return true
		}
	}
	return false
}

func (a *Actor) pushing() bool {
	for _, r := range a.routes {
		if r.pushing {
			return true
		}
	}
	return false
}

// startWork starts everything that is due. Each kind of helper runs once at a
// time, so that a slow Kafka or device holds up nothing else.
func (a *Actor) startWork() {
	now := time.Now()
	if !a.lookupAt.IsZero() && !a.lookingUp && !now.Before(a.lookupAt) {
		a.lookUpRoutes()
	}
	if a.state == nil {
		return
	}
	if a.split().Journal {
		if a.advance(now); a.state == nil {
			return // it must be loaded again
		}
	}
	if !a.checkAt.IsZero() && !a.checking && !now.Before(a.checkAt) {
		a.checkDevices()
	}
	for device, r := range a.routes {
		if at := r.resendAt(); !at.IsZero() && !now.Before(at) {
			r.sent, r.unconfirmed = r.acked, nil
			a.state.ResetGroups(device)
		}
		a.push(device, r, now)
	}
	if a.startGroups(now); a.state == nil {
		return
	}
	a.startTasks(now)
	if a.split().Journal {
		if a.startTicks(now) {
			a.startTasks(now)
		}
		a.restLater(now)
	}
}

// push sends the next entries to a device.
func (a *Actor) push(device userlog.DeviceID, r *route, now time.Time) {
	room := min(pushEntries, maxUnconfirmed-len(r.unconfirmed))
	settled := a.state.Settled()
	if r.pushing || room <= 0 || r.sent >= settled {
		return
	}
	var list []userlog.Entry
	from, upTo := r.sent, min(a.state.TailFrom(), settled)
	inMemory := from >= upTo
	if inMemory {
		if list = a.state.Entries(from, room, pushBytes, now); len(list) == 0 {
			r.sent = settled
			return
		}
		upTo = list[len(list)-1].Seq
	}
	r.pushing = true
	a.givenTo[device] = max(a.givenTo[device], upTo)
	to := r.Route
	var gaps []userlog.Gap
	if !inMemory && a.split().Journal {
		gaps = a.state.GapsIn(from, upTo)
	}
	a.help(func(ctx context.Context) func() {
		ctx, cancel := context.WithTimeout(ctx, helperLimit)
		defer cancel()
		if !inMemory {
			page, next, err := a.page(ctx, from, upTo, room, gaps)
			if err != nil {
				a.log.Warn("cannot read waiting messages", "err", err)
				return func() { a.pushed(device, to, nil, from, PushFailed) }
			}
			bytes := 0
			for i, e := range page {
				size := proto.Size(e)
				if bytes += size; bytes > pushBytes && i > 0 {
					page = page[:i]
					break
				}
				list = append(list, userlog.Entry{LogEntry: e, Size: size})
			}
			if upTo = next; bytes > pushBytes {
				upTo = list[len(list)-1].Seq // there is more
			}
			if len(list) == 0 {
				return func() { a.pushed(device, to, nil, upTo, PushQueued) }
			}
		}
		entries, outcome := a.deliver(ctx, to, device, list)
		return func() { a.pushed(device, to, entries, upTo, outcome) }
	})
}

// deliver sends entries to a device. It runs in a helper.
func (a *Actor) deliver(ctx context.Context, to Route, device userlog.DeviceID, list []userlog.Entry) (entries []*chatv1.LogEntry, outcome PushOutcome) {
	entries = make([]*chatv1.LogEntry, len(list))
	for i, e := range list {
		entries[i] = forDevice(a.user, device, e.LogEntry)
	}
	outcome, err := a.registry.deps.Devices.Push(ctx, to, device, entries)
	if err != nil && ctx.Err() == nil {
		a.log.Warn("cannot reach a device", logging.KeyDeviceID, device, "err", err)
	}
	if outcome == PushQueued {
		for _, e := range list {
			if !e.SavedAt.IsZero() {
				a.registry.deps.Metrics.DeliverySeconds.Observe(time.Since(e.SavedAt).Seconds())
			}
		}
	}
	return entries, outcome
}

// withTicks adds the ticks that plain writes have saved to a page of messages.
// Like the page, the result has all entries up to its last one, or all up to
// upTo if there are fewer than limit.
func withTicks(ctx context.Context, plain PlainStore, u userlog.UserID, page []*chatv1.LogEntry, after, upTo int64, limit int) ([]*chatv1.LogEntry, error) {
	if len(page) == limit {
		upTo = page[limit-1].Seq // the page says nothing about what comes later
	}
	ticks, err := plain.Entries(ctx, u, after, upTo, limit)
	if err != nil {
		return nil, err
	}
	page = append(page, ticks...)
	slices.SortFunc(page, func(a, b *chatv1.LogEntry) int { return cmp.Compare(a.Seq, b.Seq) })
	return page[:min(limit, len(page))], nil
}

// forDevice leaves out the content for the device that sent it, and what only
// masters need.
func forDevice(u userlog.UserID, device userlog.DeviceID, e *chatv1.LogEntry) *chatv1.LogEntry {
	m := e.GetMessage()
	if m == nil || m.SenderId != u.String() || m.SenderDeviceId != device.String() {
		return userlog.WithoutPrev(e)
	}
	return &chatv1.LogEntry{Seq: e.Seq, EntryId: e.EntryId, Own: true, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
		MessageId: m.MessageId, Chat: m.Chat, SenderId: m.SenderId, SenderDeviceId: m.SenderDeviceId,
		PrevId: m.PrevId, SavedAtMs: m.SavedAtMs,
	}}}
}

// pushed handles the result of a push.
func (a *Actor) pushed(device userlog.DeviceID, to Route, entries []*chatv1.LogEntry, upTo int64, outcome PushOutcome) {
	r := a.routes[device]
	if r == nil || r.Route != to {
		return // the device has another connection now
	}
	r.pushing = false
	early := r.early
	r.early = 0
	switch outcome {
	case PushQueued:
		if len(r.unconfirmed) == 0 {
			r.oldest = time.Now()
		}
		for _, e := range entries {
			if e.Seq > r.acked {
				r.unconfirmed = append(r.unconfirmed, e.Seq)
			}
		}
		r.sent = max(r.sent, upTo)
		a.lookupWait = 0
		if a.shared() && a.state != nil && slices.ContainsFunc(entries, func(e *chatv1.LogEntry) bool { return e.Seq == early }) {
			a.confirmed(device, early, to.Conn)
		}
	case PushNoRoute:
		a.connectionEnded(device, to.Conn)
	case PushFailed:
		// Perhaps only this call failed. The connection would not attach again,
		// so ask Redis whether it still exists.
		delete(a.routes, device)
		a.routesLater()
	}
}

// attach starts sending to a device at its cursor.
func (a *Actor) attach(device userlog.DeviceID, to Route, saved int64) {
	d := a.state.Device(device)
	if d.GetState() != chatv1.DeviceRowState_DEVICE_ROW_STATE_ACTIVE {
		return // removed in the same batch
	}
	cursor := d.AckedSeq
	if a.split().Journal {
		cursor = a.state.Cursor(device)
	}
	if saved > cursor {
		a.confirmed(device, saved, "")
	}
	a.state.ResetGroups(device)
	start := max(cursor, min(a.acks[device], a.state.Settled()))
	a.routes[device] = &route{Route: to, acked: start, sent: start}
}

// connectionEnded forgets a connection. The device may have a newer one that
// this server was not told about, or whose Attach came before that of the old
// one, so it looks into Redis.
func (a *Actor) connectionEnded(device userlog.DeviceID, conn string) {
	a.ended[device] = conn
	if r := a.routes[device]; r != nil && r.Conn == conn {
		delete(a.routes, device)
		a.findRoutes(0)
	}
}

// confirmed notes an ack. It is saved together with others. An ack for more than the
// device can have counts only as far as it can be true: the rest would be deleted, and
// its senders would see double ticks.
func (a *Actor) confirmed(device userlog.DeviceID, seq int64, conn string) {
	said := seq
	seq = min(seq, max(a.loadedTo, a.givenTo[device]))
	patient := a.split().Progress
	raw := seq
	if patient { // it may stay here for long, and must not confirm what comes later
		seq = min(seq, a.state.Settled())
	}
	if a.registry.deps.Acks != nil {
		if !a.batchAck(device, seq) {
			return
		}
	} else if seq > a.acks[device] && !(a.split().Journal && seq <= a.state.Cursor(device)) {
		a.acks[device] = seq
		if !patient || !a.state.OnlyTicks(device, seq) {
			a.flushSoon()
		}
	}
	if a.shared() {
		if !a.confirmedGroups(device, said, conn) {
			return // what waits for an ack still does, and is sent again
		}
		seq = raw // messages of groups have seqs above those in the log
	}
	r := a.routes[device]
	if r == nil || seq <= r.acked {
		return
	}
	r.acked, r.sent = seq, max(r.sent, seq)
	n := 0
	for n < len(r.unconfirmed) && r.unconfirmed[n] <= seq {
		n++
	}
	r.unconfirmed = r.unconfirmed[n:]
	r.oldest = time.Now()
}

// confirmedGroups notes an ack for messages of groups. Their seqs are only of this master,
// but those of the log are not. A device that has the entry 68 from the next master already
// says 68 to this one too, and that is not true for a message of a group that got 66 here.
// So 68 counts for what is below it only if this master has sent it, on this connection.
// It reports false if the device may not have a message of a group that was sent to it.
func (a *Actor) confirmedGroups(device userlog.DeviceID, seq int64, conn string) bool {
	r := a.routes[device]
	if r != nil && r.Conn != conn {
		r = nil // what was sent on another connection can be lost
	}
	sent := r != nil && slices.Contains(r.unconfirmed, seq)
	if r != nil && !sent && r.pushing {
		r.early = max(r.early, seq)
	}
	if a.state.AckGroups(device, seq, sent) {
		a.flushSoon()
	}
	return !a.state.GroupsSent(device, seq)
}

func (a *Actor) closeDevice(id string, loggedOut bool) {
	device, err := userlog.ParseID[userlog.DeviceID](id)
	if err != nil {
		return
	}
	delete(a.acks, device)
	r := a.routes[device]
	if r == nil {
		return
	}
	delete(a.routes, device)
	to, deps := r.Route, a.registry.deps
	a.help(func(ctx context.Context) func() {
		ctx, cancel := context.WithTimeout(ctx, helperLimit)
		defer cancel()
		if err := deps.Devices.Close(ctx, to, device, loggedOut); err != nil {
			// The Connection service reads the same event and closes it too.
			a.log.Warn("cannot close a connection", logging.KeyDeviceID, device, "err", err)
		}
		return func() {}
	})
}

// findRoutes plans a look into Redis.
func (a *Actor) findRoutes(after time.Duration) {
	if a.registry.config.Limits.Group {
		return
	}
	a.lookupAt = earliest(a.lookupAt, time.Now().Add(after))
}

func (a *Actor) routesLater() {
	var wait time.Duration
	a.lookupWait, wait = longer(a.lookupWait)
	a.findRoutes(wait)
}

// lookUpRoutes compares the known connections with Redis, which has the newest.
func (a *Actor) lookUpRoutes() {
	a.lookingUp, a.lookupAt = true, time.Time{}
	before := map[userlog.DeviceID]string{}
	for device, r := range a.routes {
		before[device] = r.Conn
	}
	a.help(func(ctx context.Context) func() {
		found, err := a.registry.deps.Routes.Routes(ctx, a.user)
		return func() {
			a.lookingUp, a.routesKnown = false, true // a push too many is better than none
			if err != nil {
				a.log.Warn("cannot look up connections", "err", err)
				a.routesLater()
				return
			}
			a.adopt(before, found)
		}
	})
}

func (a *Actor) adopt(before map[userlog.DeviceID]string, found map[userlog.DeviceID]Route) {
	if a.state == nil {
		if len(found) > 0 {
			a.routesKnown = false // load looks again
		}
		return
	}
	for device := range a.state.ActiveDevices() {
		now := ""
		if r := a.routes[device]; r != nil {
			now = r.Conn
		}
		to, exists := found[device]
		switch {
		case !exists || to.Conn == now || to.Conn == a.ended[device]:
			// Redis can be empty, or a moment behind the end of a connection.
		case now != before[device]:
			a.findRoutes(0) // an Attach came during the lookup; the answer may be older
		default:
			a.attach(device, to, 0)
		}
	}
}

// checkDevices compares the devices with those of the User service. The order
// matters: User saves a device before it registers it here.
func (a *Actor) checkDevices() {
	a.checking, a.checkAt = true, time.Time{}
	noted := a.state.DevicesNow()
	a.help(func(ctx context.Context) func() {
		ctx, cancel := context.WithTimeout(ctx, helperLimit)
		defer cancel()
		listed, err := a.registry.deps.Users.Devices(ctx, a.user)
		return func() {
			a.checking = false
			if err != nil {
				a.log.Warn("cannot compare devices", "err", err)
				a.checkAt = time.Now().Add(checkAgain)
				return
			}
			a.own = append(a.own, &job{op: devicesChecked{noted: noted, listed: listed}})
		}
	})
}
