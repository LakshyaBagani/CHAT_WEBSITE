package userlog

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ticktest"
)

// holder is one of Bob's devices. It gets entries in order and keeps them, and
// says so later, or never.
type holder struct {
	id    string
	kind  commonv1.DeviceKind
	at    int64           // it has everything up to this seq
	has   map[string]bool // message ids, also those of the device that it got the chats from
	needs map[string]bool // messages that must come from the server; nil for the first phone
	fresh []string        // what it has not confirmed yet
}

type sentToBob struct {
	sender string
	chat   *commonv1.ChatRef // as the sender sees it
	at     *commonv1.Position
	hidden bool
	put    time.Time
	read   bool
}

func (m *sentToBob) expired(now time.Time) bool { return now.Sub(m.put) >= messageTTL }

// household is Bob with devices that he links, replaces, logs out and removes.
type household struct {
	*user
	rnd     *rand.Rand
	phone   *holder
	webs    []*holder
	sent    map[string]*sentToBob
	order   []string        // message ids
	got     map[string]bool // by any device, at any time
	sure    map[string]bool // the same, and Chat has heard of it
	prev    map[string]string
	groupMs int64 // the clock of Alice's log
	blocked bool
	shown   map[string][2]ticktest.Shown // by sender and chat, for delivered and read
	known   map[string]bool              // tasks
	script  []string
	faults  map[string]int
}

func newHousehold(t *testing.T, seed uint64, f Fixes, split Split) *household {
	u := newUser(t, bob).with(f)
	u.s.limits.Split, u.s.limits.MaxTasks = split, 1<<20
	h := &household{user: u, rnd: rand.New(rand.NewPCG(seed, 7)), sent: map[string]*sentToBob{}, got: map[string]bool{}, sure: map[string]bool{},
		prev: map[string]string{}, shown: map[string][2]ticktest.Shown{}, known: map[string]bool{}, faults: map[string]int{},
		groupMs: start.UnixMilli()}
	h.phone = h.add(phone, nil)
	return h
}

func (h *household) note(format string, a ...any) {
	h.script = append(h.script, fmt.Sprintf(format, a...))
}

// add registers a device. A website and a new phone get the older chats from the
// phone, and it must get everything else from the server.
func (h *household) add(kind commonv1.DeviceKind, from *holder) *holder {
	d := &holder{id: newID(), kind: kind, has: map[string]bool{}}
	inherit := ""
	if from != nil {
		if kind == phone {
			inherit = from.id
		}
		d.needs = map[string]bool{}
		for _, id := range h.order {
			if !h.sent[id].hidden && !from.has[id] {
				d.needs[id] = true
			}
			d.has[id] = from.has[id]
		}
	}
	h.register(d.id, kind, inherit)
	d.at = h.s.Device(must(ParseID[DeviceID](d.id))).AckedSeq
	return d
}

func (h *household) devices() []*holder { return append([]*holder{h.phone}, h.webs...) }

func (h *household) write() {
	h.now = h.now.Add(time.Duration(h.rnd.IntN(3000)) * time.Millisecond)
	id, sender := newID(), []string{alice, carol}[h.rnd.IntN(2)]
	m := &sentToBob{sender: sender}
	if h.rnd.IntN(3) == 0 { // a copy from a group; its time is from Alice's log
		m.sender, m.chat = alice, Group(team)
		h.groupMs = max(h.groupMs+1, h.now.UnixMilli()-int64(h.rnd.IntN(2000)))
		m.at = &commonv1.Position{SavedAtMs: h.groupMs, MessageId: id}
		if err := h.do(func(b *Batch) error {
			return h.s.PlanAppend(b, &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: &chatv1.Message{
				MessageId: id, Chat: m.chat, SenderId: alice, SenderDeviceId: alicePhone, SavedAtMs: m.at.SavedAtMs, Content: text("x")}}}, nil)
		}); err != nil {
			h.t.Fatal(err)
		}
	} else {
		m.chat, m.hidden = Direct(bob), h.blocked && sender == alice
		r := fromAlice(id, h.prev[sender], text("x"))
		r.Chat, r.Sender, r.Hidden = Direct(sender), &chatv1.Sender{UserId: sender, DeviceId: sender}, m.hidden
		resp := h.send(r)
		want(h.t, resp, saved)
		m.at = &commonv1.Position{SavedAtMs: resp.SavedAtMs, MessageId: id}
		h.prev[sender] = id
	}
	m.put = h.now
	h.sent[id], h.order = m, append(h.order, id)
}

// open lets Bob read everything that a device has.
func (h *household) open(d *holder) {
	for _, sender := range []string{alice, carol} {
		for _, chat := range []*commonv1.ChatRef{Direct(bob), Group(team)} {
			var last *commonv1.Position
			for _, id := range h.order {
				if m := h.sent[id]; d.has[id] && m.sender == sender && proto.Equal(m.chat, chat) {
					last = m.at
				}
			}
			if last == nil {
				continue
			}
			as := chat // as Bob sees it
			if chat.Kind == commonv1.ChatKind_CHAT_KIND_DIRECT {
				as = Direct(sender)
			}
			if err := h.do(func(b *Batch) error {
				return h.s.PlanRead(b, Read{Device: d.id, Chat: as, UpTo: []*chatv1.ReadUpTo{{SenderId: sender, UpTo: last}}})
			}); err != nil {
				h.t.Fatal(err)
			}
			for id, m := range h.sent {
				if m.sender == sender && proto.Equal(m.chat, chat) && h.got[id] && !Later(m.at, last) {
					m.read = true
				}
			}
			h.collect()
		}
	}
}

// get gives a device up to n entries. It does not confirm them yet.
func (h *household) get(d *holder, n int) {
	for _, e := range h.s.Entries(d.at, n, 1<<30, h.now) {
		d.at = e.Seq
		if m := e.GetMessage(); m != nil {
			d.has[m.MessageId], h.got[m.MessageId] = true, true
			d.fresh = append(d.fresh, m.MessageId)
		}
	}
}

func (h *household) confirm(list ...*holder) {
	acks := Acks{}
	for _, d := range list {
		acks[must(ParseID[DeviceID](d.id))] = d.at
		for _, id := range d.fresh {
			h.sure[id] = true
		}
		d.fresh = nil
	}
	_ = h.do(func(b *Batch) error { h.s.PlanAcks(b, acks, nil); return nil })
	h.collect()
}

// collect gives new ticks to the senders and looks whether they are true.
func (h *household) collect() {
	for _, task := range h.s.Tasks() {
		if task.GetReceipts() == nil || h.known[task.Key] {
			continue
		}
		h.known[task.Key] = true
		to := task.GetReceipts().ToUserId
		for _, r := range task.GetReceipts().Receipts {
			key := to + r.Chat.String()
			now := h.shown[key]
			now[r.Kind-1] = now[r.Kind-1].Take(r)
			h.shown[key] = now
			for id, m := range h.sent {
				if m.sender == to && proto.Equal(m.chat, r.Chat) && !h.got[id] && (ticktest.Shown{}).Take(r).Has(m.at) {
					h.faults["false tick"]++
				}
			}
		}
	}
}

func (h *household) set(d *holder, to chatv1.DeviceRowState) {
	if err := h.do(func(b *Batch) error { h.s.setDevice(b, d.id, to); return nil }); err != nil {
		h.t.Fatal(err)
	}
}

// restart loads the log again, as a new master does. Expired rows are gone.
func (h *household) restart() {
	b := h.s.Snapshot(h.now)
	l := Loaded{Devices: map[string]*chatv1.DeviceRow{}, Hidden: map[string]*chatv1.HiddenRow{}, Tasks: map[string]*chatv1.TaskRow{}, MessagesFrom: b.DeleteMessagesUpTo}
	for _, r := range b.Puts {
		switch body := proto.Clone(r.Body).(type) {
		case *chatv1.DeviceRow:
			l.Devices[r.Sort] = body
		case *chatv1.HiddenRow:
			l.Hidden[r.Sort] = body
		case *chatv1.TaskRow:
			l.Tasks[r.Sort] = body
		}
	}
	for _, it := range h.s.tail {
		if left := it.expires.Sub(h.now); left > 0 {
			l.Messages = append(l.Messages, Message{Entry: proto.CloneOf(it.entry), TTL: left})
		}
	}
	h.s = NewState(h.s.owner, h.s.limits, b.Static, l, h.now)
}

// step does one thing. longest is the longest time that can pass at once.
func (h *household) step(longest time.Duration) {
	list := h.devices()
	d := list[h.rnd.IntN(len(list))]
	switch r := h.rnd.IntN(100); {
	case r < 35:
		h.write()
		h.note("write")
	case r < 55:
		n := 1 + h.rnd.IntN(6)
		h.get(d, n)
		h.note("%s gets %d", d.id[30:], n)
	case r < 67:
		h.confirm(d)
		h.note("%s confirms %d", d.id[30:], d.at)
	case r < 71:
		h.open(d)
		h.note("reads on %s", d.id[30:])
	case r < 73:
		h.confirm(list...)
		h.note("all confirm")
	case r < 79 && len(h.webs) < 3:
		h.webs = append(h.webs, h.add(web, h.phone))
		h.note("links %s at %d", h.webs[len(h.webs)-1].id[30:], h.webs[len(h.webs)-1].at)
	case r < 83 && len(h.webs) > 0: // what it has not confirmed is lost with it
		i := h.rnd.IntN(len(h.webs))
		h.note("removes %s", h.webs[i].id[30:])
		h.set(h.webs[i], removed)
		h.webs = slices.Delete(h.webs, i, i+1)
	case r < 88: // a new phone: with a copy of the chats, or after a logout
		old := h.phone
		if h.rnd.IntN(2) == 0 {
			h.set(old, loggedOut)
			h.write()
		}
		h.phone = h.add(phone, old)
		for range h.rnd.IntN(3) {
			h.write()
		}
		if h.rnd.IntN(2) == 0 { // the old one is used until the copy is finished
			h.get(old, 1+h.rnd.IntN(3))
			for id := range old.has {
				h.phone.has[id] = h.phone.has[id] || old.has[id]
			}
			h.confirm(old)
		}
		h.set(old, removed)
		h.note("replaces %s by %s at %d", old.id[30:], h.phone.id[30:], h.phone.at)
	case r < 92:
		h.blocked = !h.blocked
		h.note("blocked: %v", h.blocked)
	case r < 96:
		h.restart()
		h.note("restart")
	default:
		// A message that is confirmed after its 30 days has no tick: nobody can tell
		// whether the device got it in time. So what they have is confirmed before.
		if longest > messageTTL {
			h.confirm(list...)
		}
		wait := time.Duration(h.rnd.Int64N(int64(longest)))
		h.now = h.now.Add(wait)
		h.note("%v pass", wait)
	}
}

// finish gives everything to all devices and counts what is wrong.
func (h *household) finish() {
	for _, d := range h.devices() {
		h.get(d, 1<<20)
	}
	h.confirm(h.devices()...)
	for id, m := range h.sent {
		if m.hidden {
			continue
		}
		shown := h.shown[m.sender+m.chat.String()]
		has, read := shown[0].Has(m.at), ticktest.Read(shown[0], shown[1], m.at)
		switch {
		case !h.got[id] && !m.expired(h.now):
			h.faults["message that nobody got"]++
		case !h.got[id] && (has || read), h.got[id] && !m.read && read:
			h.faults["false tick in the end"]++
		case h.sure[id] && !read && (!has || m.read):
			h.faults["lost tick"]++
		}
		if m.expired(h.now) {
			h.faults["expired"]++
			continue
		}
		for _, d := range h.devices() {
			if d.needs[id] && !d.has[id] {
				h.faults["message missing on a "+strings.ToLower(strings.TrimPrefix(d.kind.String(), "DEVICE_KIND_"))]++
			}
		}
	}
}

var allFixes = Fixes{TickIDs: true, LinkedWebsite: true, CopyOrder: true, BlockedTicks: true, ExpiredTicks: true, ConfirmSkips: true}

// Bob links, replaces, logs out and removes devices while messages come. No
// device ever makes a false tick, and in the end no message and no tick is
// missing, but for messages that nobody has asked for in 30 days.
func TestTicksWhileDevicesChange(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	notExpired := allFixes
	notExpired.ExpiredTicks = false
	for _, c := range []struct {
		name    string
		fixes   Fixes
		longest time.Duration // that nothing happens
		wrong   bool
	}{
		{"with the fixes", allFixes, 4 * time.Hour, false},
		{"without them", Fixes{}, 4 * time.Hour, true},
		{"with the fixes, away for long", allFixes, 40 * day, false},
		{"without the one for expired messages", notExpired, 40 * day, true},
	} {
		for name, split := range splits {
			t.Run(c.name+"/"+name, func(t *testing.T) {
				t.Parallel()
				all, bad := map[string]int{}, 0
				for seed := range uint64(*stories) {
					h := newHousehold(t, seed, c.fixes, split)
					for range 20 + h.rnd.IntN(80) {
						h.step(c.longest)
					}
					h.finish()
					for fault, n := range h.faults {
						all[fault] += n
					}
					if delete(h.faults, "expired"); len(h.faults) == 0 {
						continue
					}
					if bad++; bad == 1 && !c.wrong {
						t.Errorf("seed %d: %v after\n%s", seed, h.faults, strings.Join(h.script, "\n"))
					}
				}
				t.Logf("%d of %d households: %v", bad, *stories, all)
				if (bad > 0) != c.wrong {
					t.Errorf("wrong: %v, want %v", bad > 0, c.wrong)
				}
			})
		}
	}
}
