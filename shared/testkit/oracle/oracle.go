// Package oracle judges a chat system by what was seen from outside. A test
// writes down what it did and what its devices got, and Judge counts every
// broken promise. It knows no table, no server and no name of a fault, so it has
// no excuse for any of them.
package oracle

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

// Position orders the messages of one sender in one chat.
type Position struct {
	AtMs int64
	ID   string
}

// After reports whether p is behind q.
func (p Position) After(q Position) bool { return p.AtMs > q.AtMs || p.AtMs == q.AtMs && p.ID > q.ID }

// Kind is what a tick says.
type Kind string

const (
	Delivered Kind = "delivered"
	Read      Kind = "read"
)

// Answer is what the server said to one try.
type Answer string

const (
	Saved       Answer = "saved" // also: it was saved before
	Refused     Answer = "refused"
	PrevMissing Answer = "the one before it is missing"
	Unknown     Answer = "no answer"
)

// Audience says which members of a group have to get a message, and whose ticks
// count for it.
type Audience int

const (
	// MembersNow: the members at the time of copying. A tick of a new member also
	// covers what was sent before (websocket.md:187).
	MembersNow Audience = iota
	// MembersThen: the members at the time when it was accepted.
	MembersThen
	// MembersThenAndNow: the members when it was accepted. Who is removed before
	// the copy is made gets none.
	MembersThenAndNow
)

// Rules are promises that differ between versions of the system.
type Rules struct {
	Audience Audience
	// Deadline is the time to deliver everything, after the last fault was healed
	// and after a device has connected.
	Deadline time.Duration
	// ClockSkew is how far the clocks of the test and of the servers may differ.
	ClockSkew time.Duration
}

// Message is what a sender wants to send. To is the receiver of a direct
// message; otherwise Group is set.
type Message struct {
	ID, Sender, Device, To, Group string
	Prev                          string // the one before it, of the same device in the same chat
}

// Tick is one position that a device got. After, if set, limits it to messages
// behind that position. Except leaves out what was saved at some times.
type Tick struct {
	Device, From, Group string
	Kind                Kind
	UpTo, After         Position
	Except              []Span
}

// Span is a time in unix milliseconds; both ends are in it.
type Span struct{ FirstMs, LastMs int64 }

// covers reports whether a tick says something about a message.
func (t Tick) covers(at Position) bool {
	if at.After(t.UpTo) || t.After != (Position{}) && !at.After(t.After) {
		return false
	}
	return !slices.ContainsFunc(t.Except, func(s Span) bool { return s.FirstMs <= at.AtMs && at.AtMs <= s.LastMs })
}

// Log collects what was seen. Its methods can be called at any time by any
// goroutine. Note evidence before the system can know of it: Stored before the
// device confirms, Read before it says so.
type Log struct {
	now func() time.Time

	mu       sync.Mutex
	step     int // each note gets the next number: this is the order of what was seen
	messages map[string]*message
	devices  map[string]*device
	members  map[[2]string][]change // group, person
	blocks   map[[2]string][]change // who blocks, whom
	stored   map[got]int            // first step at which a device of this person had it
	read     map[got]int
	ticks    []tick
	shown    map[got]int // how often, by device
	back     []string    // receipts that went back
	left     map[string]int
	healed   time.Time
	last     time.Time // when something that was needed came for the first time
}

// got is a message at a person or at a device.
type got struct{ message, at string }

type tick struct {
	Tick
	step int
	at   time.Time
}

type message struct {
	Message
	began, confirmed time.Time // the first try, and the first answer that it was saved
	at               Position  // of the first answer or copy
	refused          bool
	unknown          bool
	otherwise        []Position // answers that say something else
}

type device struct {
	person         string
	linked, gone   window
	online         time.Time // zero: offline
	seqs           map[string]int64
	order          map[string]int // in which order messages came
	renumbered     []string       // messages that came again with another number
	highest        map[string]Position
	ticks          map[string][]Tick // the different ones
	lower, repeats int
}

// window is the time between a request and its confirmation: the change happened
// at some moment in it.
type window struct{ began, done time.Time }

type change struct {
	window
	on bool
}

// New makes an empty log. now is the clock of the test.
func New(now func() time.Time) *Log {
	return &Log{now: now, messages: map[string]*message{}, devices: map[string]*device{}, members: map[[2]string][]change{},
		blocks: map[[2]string][]change{}, stored: map[got]int{}, read: map[got]int{}, shown: map[got]int{}, left: map[string]int{}}
}

func (l *Log) note(f func(now time.Time, step int)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.step++
	f(l.now(), l.step)
}

// Send notes that a device begins to send a message, before the first try.
func (l *Log) Send(m Message) {
	l.note(func(now time.Time, _ int) {
		if l.messages[m.ID] == nil {
			l.messages[m.ID] = &message{Message: m, began: now}
		}
	})
}

// Answered notes the answer to one try. at is set for Saved.
func (l *Log) Answered(id string, a Answer, at Position) {
	l.note(func(now time.Time, _ int) {
		m := l.messages[id]
		switch {
		case m == nil:
			panic("oracle: an answer to a message that was not sent: " + id)
		case a == Refused:
			m.refused = true
		case a == Unknown:
			m.unknown = true
		case a == Saved && m.confirmed.IsZero():
			m.confirmed = now
			m.place(at)
		case a == Saved:
			m.place(at)
		}
	})
}

func (m *message) place(at Position) {
	if m.at == (Position{}) {
		m.at = at
	} else if m.at != at {
		m.otherwise = append(m.otherwise, at)
	}
}

// Members notes that somebody joins or leaves a group. Call it before the
// request, and done after its confirmation.
func (l *Log) Members(group, person string, in bool) (done func()) {
	return l.change(l.members, [2]string{group, person}, in)
}

// Block notes that somebody blocks or unblocks another person.
func (l *Log) Block(who, whom string, on bool) (done func()) {
	return l.change(l.blocks, [2]string{who, whom}, on)
}

func (l *Log) change(to map[[2]string][]change, key [2]string, on bool) func() {
	var i int
	l.note(func(now time.Time, _ int) {
		i = len(to[key])
		to[key] = append(to[key], change{window{began: now}, on})
	})
	return func() { l.note(func(now time.Time, _ int) { to[key][i].done = now }) }
}

// Link notes that a person gets a device. Call it before the request, and done
// after its confirmation.
func (l *Log) Link(id, person string) (done func()) {
	d := &device{person: person, seqs: map[string]int64{}, order: map[string]int{}, highest: map[string]Position{}, ticks: map[string][]Tick{}}
	l.note(func(now time.Time, _ int) { d.linked.began, l.devices[id] = now, d })
	return func() { l.note(func(now time.Time, _ int) { d.linked.done = now }) }
}

// Unlink is the opposite.
func (l *Log) Unlink(id string) (done func()) {
	l.note(func(now time.Time, _ int) { l.devices[id].gone.began = now })
	return func() { l.note(func(now time.Time, _ int) { l.devices[id].gone.done = now }) }
}

// Online notes that a device connects or loses its connection.
func (l *Log) Online(id string, yes bool) {
	l.note(func(now time.Time, _ int) {
		if d := l.devices[id]; !yes {
			d.online = time.Time{}
		} else if d.online.IsZero() {
			d.online = now
		}
	})
}

// Stored notes that a message is in the database of a device.
func (l *Log) Stored(id, message string, seq int64, at Position) {
	l.note(func(now time.Time, step int) {
		d := l.devices[id]
		if _, again := d.order[message]; again {
			d.repeats++ // the transport may repeat it, but only with its number
			if d.seqs[message] != seq {
				d.renumbered = append(d.renumbered, message)
			}
			return
		}
		d.order[message], d.seqs[message] = len(d.order)+1, seq
		if m := l.messages[message]; m != nil {
			m.place(at)
		}
		if at := (got{message, d.person}); l.stored[at] == 0 {
			l.stored[at] = step
		}
		l.last = now
	})
}

// Shown notes that the user sees a message as a new one.
func (l *Log) Shown(id, message string) {
	l.note(func(time.Time, int) { l.shown[got{message, id}]++ })
}

// Read notes that the user has read messages on a device.
func (l *Log) Read(id string, messages ...string) {
	l.note(func(_ time.Time, step int) {
		for _, m := range messages {
			if at := (got{m, l.devices[id].person}); l.read[at] == 0 {
				l.read[at] = step
			}
		}
	})
}

// Tick notes a tick that a device got, also a repeated one.
func (l *Log) Tick(t Tick) {
	l.note(func(now time.Time, step int) {
		l.ticks = append(l.ticks, tick{t, step, now})
		d, key := l.devices[t.Device], t.From+t.Group+string(t.Kind)
		if d.highest[key].After(t.UpTo) {
			d.lower++ // allowed on the wire: the app keeps the highest
		} else if d.highest[key] != t.UpTo {
			d.highest[key] = t.UpTo
		}
		if !slices.ContainsFunc(d.ticks[key], func(o Tick) bool {
			return o.UpTo == t.UpTo && o.After == t.After && slices.Equal(o.Except, t.Except)
		}) {
			d.ticks[key], l.last = append(d.ticks[key], t), now
		}
	})
}

// Regressed notes that a device shows fewer ticks than before, or that the
// durable state says less than it said before.
func (l *Log) Regressed(what string) { l.note(func(time.Time, int) { l.back = append(l.back, what) }) }

// Left notes work that is unfinished at the end.
func (l *Log) Left(what string, n int) { l.note(func(time.Time, int) { l.left[what] += n }) }

// Healed notes that no fault is active any more.
func (l *Log) Healed() { l.note(func(now time.Time, _ int) { l.healed = now }) }

// Verdict has the counts of the brief. All but the first group must be 0.
type Verdict struct {
	Sent, Confirmed, Refused, Ambiguous int
	Expected                            int // copies that had to be there
	Repeats, LowerTicks                 int // allowed on the wire
	Recovery                            time.Duration

	ConfirmedMissing       int
	LogicalDuplicates      int
	OrderingViolations     int
	FalseDeliveryTicks     int
	FalseReadTicks         int
	MissingTicks           int
	ReceiptRegressions     int
	UnauthorizedDeliveries int
	WorkLeft               int

	Examples []string
}

// OK reports whether every promise was kept.
func (v Verdict) OK() bool {
	return v.ConfirmedMissing+v.LogicalDuplicates+v.OrderingViolations+v.FalseDeliveryTicks+v.FalseReadTicks+
		v.MissingTicks+v.ReceiptRegressions+v.UnauthorizedDeliveries+v.WorkLeft == 0
}

func (v *Verdict) found(count *int, format string, args ...any) {
	*count++
	if len(v.Examples) < 20 {
		v.Examples = append(v.Examples, fmt.Sprintf(format, args...))
	}
}

// duty says whether a person has to get a message.
type duty int

const (
	may duty = iota // a change was under way at that moment
	must
	never
)

// at returns whether something was on while a message was accepted. It is not
// certain if a change was under way.
func at(list []change, w window) (on, certain bool) {
	certain = true
	for _, c := range list {
		switch {
		case !c.done.IsZero() && !c.done.After(w.began):
			on, certain = c.on, true
		case c.began.Before(w.done):
			certain = certain && c.on == on
		}
	}
	return on, certain
}

func (l *Log) duty(r Rules, m *message, person string) duty {
	w := window{m.began, m.confirmed}
	if m.confirmed.IsZero() {
		w.done = l.now()
	}
	var list []change
	wanted := true
	switch {
	case person == m.Sender:
		return must
	case m.Group == "" && person != m.To:
		return never
	case m.Group == "":
		list, wanted = l.blocks[[2]string{person, m.Sender}], false
	default:
		list = l.members[[2]string{m.Group, person}]
	}
	on, certain := at(list, w)
	if m.Group != "" && (r.Audience == MembersNow || r.Audience == MembersThenAndNow && on) {
		for _, c := range list { // later changes count, too
			certain = certain && (!c.began.After(w.began) || c.on == on)
		}
	}
	switch {
	case !certain:
		return may
	case on == wanted:
		return must
	}
	return never
}

// linkedFor reports whether a device gets a message: it was there before the first
// try, or before the time at which the system says that it saved the message. The
// first try can be long before that.
func (d *device) linkedFor(r Rules, m *message) bool {
	if d.linked.done.IsZero() {
		return false
	}
	saved := time.UnixMilli(m.at.AtMs).Add(-r.ClockSkew)
	return !d.linked.done.After(m.began) || m.at != Position{} && d.linked.done.Before(saved)
}

// about says what helps to find the reason of a mistake.
func (d *device) about(m *message) string {
	what := "direct"
	if m.Group != "" {
		what = "group"
	}
	if m.Sender == d.person {
		what += ", own"
	}
	if !d.gone.began.IsZero() {
		what += ", unlinked since then"
	}
	return fmt.Sprintf("%s; saved %v after the device was linked", what, time.UnixMilli(m.at.AtMs).Sub(d.linked.done).Round(time.Millisecond))
}

// Judge counts what is wrong now. Everything that the system still has time for
// is left out.
func (l *Log) Judge(r Rules) Verdict {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	v := Verdict{Sent: len(l.messages)}
	if l.last.After(l.healed) && !l.healed.IsZero() {
		v.Recovery = l.last.Sub(l.healed)
	}
	due := func(since time.Time) bool {
		if since.IsZero() {
			return false
		}
		if l.healed.After(since) {
			since = l.healed
		}
		return !now.Before(since.Add(r.Deadline))
	}
	byChat := map[[2]string][]*message{} // sender, and receiver or group
	for _, id := range slices.Sorted(maps.Keys(l.messages)) {
		m := l.messages[id]
		if m.at != (Position{}) {
			key := [2]string{m.Sender, m.To + m.Group}
			byChat[key] = append(byChat[key], m)
		}
		switch {
		case !m.confirmed.IsZero():
			v.Confirmed++
		case m.refused:
			v.Refused++
		default:
			v.Ambiguous++
		}
		for _, other := range m.otherwise {
			v.found(&v.LogicalDuplicates, "message %s was accepted at %v and at %v", id, m.at, other)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(l.devices)) {
		l.judgeDevice(r, &v, id, l.devices[id], due)
	}
	for _, t := range l.ticks {
		l.judgeTick(r, &v, t, byChat)
	}
	for _, what := range l.back {
		v.found(&v.ReceiptRegressions, "a receipt went back: %s", what)
	}
	for _, what := range slices.Sorted(maps.Keys(l.left)) {
		if n := l.left[what]; n > 0 {
			v.WorkLeft += n
			v.Examples = append(v.Examples, fmt.Sprintf("%d %s left", n, what))
		}
	}
	return v
}

func (l *Log) judgeDevice(r Rules, v *Verdict, id string, d *device, due func(time.Time) bool) {
	v.Repeats += d.repeats
	v.LowerTicks += d.lower
	for _, m := range d.renumbered {
		v.found(&v.LogicalDuplicates, "device %s got message %s with two numbers", id, m)
	}
	ready := d.gone.began.IsZero() && due(d.online)
	for _, mid := range slices.Sorted(maps.Keys(l.messages)) {
		m := l.messages[mid]
		duty := l.duty(r, m, d.person)
		came := d.order[mid]
		if n := l.shown[got{mid, id}]; n > 1 {
			v.found(&v.LogicalDuplicates, "device %s got message %s %d times as a new one", id, mid, n)
		}
		if came > 0 && (duty == never || !d.gone.done.IsZero() && d.gone.done.Before(m.began)) {
			v.found(&v.UnauthorizedDeliveries, "device %s of %s got message %s", id, d.person, mid)
		}
		// The device that sent the earlier one knows the order. Its own copy comes
		// back to it only if there is another device, so it can be late.
		if before := l.messages[m.Prev]; came > 0 && before != nil && before.Device != id && d.linkedFor(r, before) && d.order[m.Prev] > came {
			v.found(&v.OrderingViolations, "device %s got message %s before %s (%s)", id, mid, m.Prev, d.about(before))
		}
		if m.confirmed.IsZero() || duty != must || id == m.Device || !d.linkedFor(r, m) {
			continue
		}
		v.Expected++
		if came == 0 && ready && due(m.confirmed) {
			v.found(&v.ConfirmedMissing, "device %s of %s has not got message %s (%s)", id, d.person, mid, d.about(m))
		}
	}
	if !ready {
		return
	}
	// The ticks that this device must have.
	for at := range l.stored {
		l.wantTick(r, v, id, d, at, Delivered, due)
	}
	for at := range l.read {
		l.wantTick(r, v, id, d, at, Read, due)
	}
}

func (l *Log) wantTick(r Rules, v *Verdict, id string, d *device, at got, k Kind, due func(time.Time) bool) {
	m := l.messages[at.message]
	if m == nil || m.Sender != d.person || at.at == m.Sender || m.confirmed.IsZero() || !due(m.confirmed) || l.duty(r, m, at.at) != must {
		return
	}
	if id != m.Device && !d.linkedFor(r, m) {
		return
	}
	if !l.reachable(at.at, due) {
		return // nobody could tell the system for long enough
	}
	if !d.has(m, at.at, k) {
		v.found(&v.MissingTicks, "device %s has no %s tick of %s for message %s", id, k, at.at, at.message)
	}
}

// has reports whether the app shows a tick: it never takes one away. What a read
// tick leaves out was not there when it was made; it is read all the same if it
// was delivered.
func (d *device) has(m *message, from string, k Kind) bool {
	shown := func(k Kind) bool {
		return slices.ContainsFunc(d.ticks[from+m.Group+string(k)], func(t Tick) bool { return t.covers(m.at) })
	}
	return shown(k) || k == Read && !m.at.After(d.highest[from+m.Group+string(Read)]) && shown(Delivered)
}

func (l *Log) reachable(person string, due func(time.Time) bool) bool {
	for _, d := range l.devices {
		if d.person == person && d.gone.began.IsZero() && due(d.online) {
			return true
		}
	}
	return false
}

// judgeTick looks at every message that a tick covers, not only at the one that
// it names: this is what the apps do.
func (l *Log) judgeTick(r Rules, v *Verdict, t tick, byChat map[[2]string][]*message) {
	person := l.devices[t.Device].person
	evidence, count := l.stored, &v.FalseDeliveryTicks
	if t.Kind == Read {
		evidence, count = l.read, &v.FalseReadTicks
	}
	to := t.Group
	if to == "" {
		to = t.From
	}
	for _, m := range byChat[[2]string{person, to}] {
		if !t.covers(m.at) {
			continue
		}
		if step := evidence[got{m.ID, t.From}]; step > 0 && step < t.step {
			continue
		}
		if r.Audience == MembersNow && m.Group != "" && l.duty(r, m, t.From) != must {
			continue
		}
		v.found(count, "device %s got a %s tick of %s up to %s, which covers message %s", t.Device, t.Kind, t.From, t.UpTo.ID, m.ID)
	}
}
