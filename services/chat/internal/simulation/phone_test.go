package simulation

import (
	"context"
	"fmt"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// How a phone confirms, and how a frame gets lost.
//
// Like the apps, a phone has the set of entries that it has saved (seqs), but it
// tells Chat only the highest number of them: in log.ack after each batch, and
// when it connects. So it says "everything up to 104" also if 103 never came. The
// oracle hears what the phone really has, not what it confirms.

// confirmSoon sends log.ack a moment after a batch was saved. It is tried once:
// the app does not know whether it has arrived. w.mu is held.
func (w *world) confirmSoon(d *device) {
	if d.acking {
		return
	}
	d.acking = true
	run := d.started
	w.calls.Go(func() {
		time.Sleep(d.ackIn())
		w.mu.Lock()
		if d.started != run {
			w.mu.Unlock()
			return // the app was closed in between
		}
		d.acking = false
		seq, conn, heard := d.saved, d.conn, d.conn != "" && d.deaf != d.conn
		w.n["ack"]++
		if heard {
			w.says(d, seq)
		}
		w.mu.Unlock()
		if !heard {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := w.api.AckLog(ctx, &chatv1.AckLogRequest{UserId: d.user, DeviceId: d.id, Seq: seq, ConnId: conn}); err == nil {
			w.set(func() { d.answered = max(d.answered, seq) })
		}
	})
}

// says notes that a device tells Chat that it has everything up to a number. If a
// frame below it was lost, Chat never sends that again. w.mu is held.
func (w *world) says(d *device, seq int64) {
	for lost, e := range d.lost {
		if d.known[e.EntryId] {
			delete(d.lost, lost) // it came with another number: a plain write that seemed to have failed
		} else if w.renumbers(d, e) {
			continue // it comes again, with a higher number than this: see check
		} else if lost <= seq {
			w.n["confirmed a number that never came"]++
			w.noted(event{what: "a device", fault: fmt.Sprintf("confirms %d without %d: entry %s, a tick: %t", seq, lost, short(e.EntryId), isTick(e)), user: d.user})
			w.suspect(d.id, time.Now())
			delete(d.lost, lost)
		}
	}
}

// renumbers reports whether an entry gets another number each time that it is sent: a
// message from the log of a group. A master forgets the numbers when a device connects
// again, so a higher one does not confirm what was lost before. w.mu is held.
func (w *world) renumbers(d *device, e *chatv1.LogEntry) bool {
	m := e.GetMessage()
	return w.setting.shared && m.GetChat().GetKind() == commonv1.ChatKind_CHAT_KIND_GROUP && m.SenderId != d.user
}

// confirmAgain repeats a confirmation that nobody has answered, after the device
// has connected again.
func (w *world) confirmAgain(d *device, conn string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if d.conn == conn && d.saved > d.answered {
		w.n["confirmed again after a new connection"]++
		w.confirmSoon(d)
	}
}

// close ends the app at once: what it has saved stays, and what it was about to
// say is forgotten.
func (w *world) close(d *device) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.cut(d)
	d.started++
	d.acking = false
}

// loses reports whether a frame is lost while its connection stays open: Chat
// believes that it is on its way. w.mu is held.
func (w *world) loses(d *device, entries []*chatv1.LogEntry) bool {
	if d.deaf != d.conn && (w.lose == nil || !w.lose(d, entries)) {
		return false
	}
	w.n["frame lost"]++
	w.noted(event{what: "a frame", fault: "is lost, and the connection stays open", user: d.user})
	for _, e := range entries {
		if e.Seq > d.saved { // it has not said yet that it has everything up to here
			d.lost[e.Seq] = e
		}
	}
	return true
}

// goDeaf is a connection that is dead, and nobody has noticed it: everything that
// is sent on it is lost, until the phone notices it and connects again. w.mu is
// held.
func (w *world) goDeaf(d *device) {
	d.deaf = d.conn
	conn := d.conn
	wait := time.Duration(5+w.rnd.IntN(35)) * time.Second
	w.calls.Go(func() {
		time.Sleep(wait)
		w.mu.Lock()
		still := d.conn == conn && !d.removed
		w.mu.Unlock()
		if still {
			w.connect(d)
		}
	})
}

// loseNext loses the next frame for a device that has an entry of a kind.
func (s *scene) loseNext(d *device, has func(*chatv1.LogEntry) bool) {
	s.set(func() {
		s.lose = func(to *device, entries []*chatv1.LogEntry) bool {
			for _, e := range entries {
				if to == d && has(e) {
					s.lose = nil
					return true
				}
			}
			return false
		}
	})
}

func isMessage(e *chatv1.LogEntry) bool { return e.GetMessage() != nil }

func isTick(e *chatv1.LogEntry) bool { return e.GetReceipts() != nil }

// userAt returns whose connection it is, or nothing.
func (w *world) userAt(conn string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if d := w.conns[conn]; d != nil {
		return d.user
	}
	return ""
}
