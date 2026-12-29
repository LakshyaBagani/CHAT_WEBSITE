package actor

import (
	"errors"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// This file is what an actor of the journal does differently with Deps.Acks: not
// its own timer, but the scheduler of the server says when acks are saved. The acks
// stay in a.acks, and every plain write takes them along. While some of them wait,
// or are being written, the actor has a ticket.

// batchAck gives an ack to the scheduler. If there is no memory for it, it is not
// noted at all: then the entries stay unconfirmed, are sent again after a while, and
// the device confirms them again.
func (a *Actor) batchAck(device userlog.DeviceID, seq int64) (noted bool) {
	received := a.registry.deps.Metrics.Acks.Received
	count := func(result string) { received.WithLabelValues(result).Inc() }
	d := a.state.Device(device)
	if d == nil || d.State == chatv1.DeviceRowState_DEVICE_ROW_STATE_REMOVED {
		count(metrics.AckUnknown)
		return false
	}
	cursor, waiting := a.state.Cursor(device), a.acks[device]
	if seq <= max(cursor, waiting) {
		count(metrics.AckDuplicate)
		return true
	}
	if a.state.OnlyTicks(device, seq) { // needs no write of its own, and no memory but the number
		a.acks[device] = seq
		count(metrics.AckTicks)
		return true
	}
	if a.saving != nil {
		cursor = max(cursor, a.saving.write.Confirmed[device.String()])
	}
	merged := waiting > cursor && !a.state.OnlyTicks(device, waiting)
	ticket, err := a.registry.deps.Acks.Add(a.ticket, !merged)
	if err != nil {
		count(metrics.AckBusy)
		return false
	}
	if a.ticket == nil && a.saving != nil {
		ticket.Hold() // the write on its way has no acks
	}
	a.ticket, a.acks[device] = ticket, seq
	if merged {
		count(metrics.AckMerged)
	} else {
		count(metrics.AckNew)
	}
	return true
}

// placeFound makes the next plain write due: the scheduler has called.
func (a *Actor) placeFound(at time.Time) {
	a.markAt = time.Now()
	a.registry.deps.Metrics.Acks.StageSeconds.WithLabelValues(metrics.StageActor).Observe(a.markAt.Sub(at).Seconds())
}

// mindTicket gives back a place that cannot be used now, and ends the ticket if the
// devices whose acks waited are gone.
func (a *Actor) mindTicket() {
	switch {
	case a.ticket == nil || a.saving != nil:
	case a.state == nil:
		a.ticket.Failed()
	case a.state.Deleted || len(a.acks) == 0:
		a.endTicket(ackbatch.Dropped)
	}
}

func (a *Actor) endTicket(how ackbatch.Outcome) {
	a.ticket.End(how)
	a.ticket = nil
}

// acksWritten is called when a plain write is over. The numbers of the devices count
// also if ZooKeeper did not say yes afterwards.
func (a *Actor) acksWritten(w userlog.PlainWrite, began time.Time, err error) {
	if a.registry.deps.Acks == nil {
		return
	}
	if err != nil && !w.Empty() && !errors.Is(err, errReplaced) && !errors.Is(err, errNotConfirmed) {
		a.ticket.Failed()
		return
	}
	m := a.registry.deps.Metrics.Acks
	if len(w.Confirmed) > 0 {
		m.SavedNumbers.Add(float64(len(w.Confirmed)))
		m.StageSeconds.WithLabelValues(metrics.StageWrite).Observe(time.Since(began).Seconds())
	}
	if a.ticket.Done() {
		a.ticket = nil
	}
}

// reconcileAcks forgets the acks that the log has, after it was loaded: a write
// whose result was not known has been saved.
func (a *Actor) reconcileAcks() {
	if a.ticket == nil {
		return
	}
	a.ticket.Failed() // the write of the state before this one, if there was one
	how := ackbatch.Dropped
	for device, seq := range a.acks {
		if seq <= a.state.Cursor(device) {
			delete(a.acks, device)
			how = ackbatch.Found
		}
	}
	if len(a.acks) == 0 {
		a.endTicket(how)
	}
}

// giveUpAcks is for acks that still wait when the actor has stopped. They are not
// lost: the devices attach to the next master with what they have, or get the
// entries again and confirm them again.
func (a *Actor) giveUpAcks() {
	if a.ticket == nil {
		return
	}
	if a.fenced {
		a.endTicket(ackbatch.Fenced)
	} else {
		a.endTicket(ackbatch.Left)
	}
}
