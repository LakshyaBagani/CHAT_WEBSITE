//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// The kinds of messages. A recipient is a person who must get it: everybody in
// the chat but the sender, whether online or not.
const (
	toOne   = "direct"   // 1 recipient
	toSmall = "group10"  // 10 recipients: a group of 11
	toBig   = "group100" // 100 recipients: a group of 101
)

const (
	smallGroup = 11
	bigGroup   = 101
	block      = 64 // people write to others near them, as in test/load/fleet
)

// crowd is who takes part. Person i is offline if i%Offline is Offline-1, and
// has an open website besides the phone if i%Web is 0.
type crowd struct {
	People   int  `json:"people"`
	Offline  int  `json:"offline"`  // one of so many; 0: nobody
	Web      int  `json:"web"`      // one of so many; 0: nobody
	Contacts int  `json:"contacts"` // that each person writes to; 1: fixed pairs; 0: each message goes to a random person
	Groups   bool `json:"groups"`
}

// step goes from the level before it to its own, by the same factor in each
// second, and then holds it.
type step struct {
	Rate   float64       `json:"rate"`   // messages a second
	People int           `json:"people"` // who are there; 0: the whole crowd
	Ramp   time.Duration `json:"ramp"`
	Hold   time.Duration `json:"hold"`
}

// scene is one kind of traffic for some time.
type scene struct {
	Name    string        `json:"name"`
	Crowd   crowd         `json:"crowd"`
	Of50    [3]int        `json:"of_50"` // messages to one person, to 10 and to 100 others
	Reads   float64       `json:"reads"` // share of the copies on phones that are read, one second after they came
	Steps   []step        `json:"steps"`
	Senders int           `json:"senders"` // more than 0: so many send without a pause, and the rate counts for nothing
	Skip    time.Duration `json:"skip"`    // at the start, not counted
	Faults  []fault       `json:"faults,omitempty"`
}

// fault stops the master of the first shard, which starts again five seconds
// later: in order with SIGTERM, or as in a crash with SIGKILL.
type fault struct {
	After  time.Duration  `json:"after"`
	Signal syscall.Signal `json:"signal"`
}

func (l scene) length() (sum time.Duration) {
	for _, s := range l.Steps {
		sum += s.Ramp + s.Hold
	}
	return sum
}

// at is the level after some time.
func (l scene) at(after time.Duration) (rate float64, people int) {
	before := l.Steps[0]
	for _, s := range l.Steps {
		if after < s.Ramp+s.Hold {
			f := 1.0
			if after < s.Ramp {
				f = float64(after) / float64(s.Ramp)
			}
			between := func(a, b float64) float64 {
				if a <= 0 || b <= 0 {
					return b
				}
				return a * math.Pow(b/a, f)
			}
			rate, people = between(before.Rate, s.Rate), int(between(float64(before.People), float64(s.People)))
			break
		}
		after, before = after-s.Ramp-s.Hold, s
		rate, people = s.Rate, s.People
	}
	if people == 0 || people > l.Crowd.People {
		people = l.Crowd.People
	}
	return rate, people
}

// planned is one message, decided before the load starts.
type planned struct {
	at      time.Duration
	from    int
	class   string
	to      int // a person, or the number of the group
	bytes   int
	readers []int
}

func (c crowd) online(i int) bool { return c.Offline == 0 || i%c.Offline != c.Offline-1 }

// contact is one of the few people that a person writes to.
func (c crowd) contact(seed uint64, i, which, people int) int {
	if c.Contacts == 1 {
		return i ^ 1
	}
	base := i / block * block
	n := min(block, people-base)
	if n < 2 {
		return i - 1
	}
	return base + (i-base+1+rand.New(rand.NewPCG(seed, uint64(i)<<8|uint64(which))).IntN(n-1))%n
}

// plan gives all messages in order. The same seed always gives the same ones,
// so all modes get exactly the same traffic. The time between two messages is
// random, as with real people who do not know of each other.
func (l scene) plan(seed uint64) iter.Seq[planned] {
	return func(yield func(planned) bool) {
		r := rand.New(rand.NewPCG(seed, 5))
		var deck []string
		end := l.length()
		for at := time.Duration(0); ; {
			rate, people := l.at(at)
			if rate == 0 && l.Senders == 0 {
				return // nobody writes
			}
			if l.Senders > 0 {
				rate = 1 // only the order counts
			}
			at += time.Duration(r.ExpFloat64() / rate * float64(time.Second))
			if at >= end && l.Senders == 0 {
				return
			}
			if len(deck) == 0 {
				deck = slices.Concat(slices.Repeat([]string{toOne}, l.Of50[0]), slices.Repeat([]string{toSmall}, l.Of50[1]), slices.Repeat([]string{toBig}, l.Of50[2]))
				r.Shuffle(len(deck), func(a, b int) { deck[a], deck[b] = deck[b], deck[a] })
			}
			m := planned{at: at, class: deck[0], bytes: size(r.Float64())}
			deck = deck[1:]
			// A group writes only when all its members are there.
			size := map[string]int{toOne: 1, toSmall: smallGroup, toBig: bigGroup}[m.class]
			if people < size {
				m.class, size = toOne, 1
			}
			for m.from = r.IntN(people / size * size); !l.Crowd.online(m.from); {
				m.from = r.IntN(people / size * size)
			}
			var others []int
			switch {
			case m.class != toOne:
				m.to = m.from / size
				for i := range size {
					others = append(others, m.to*size+i)
				}
			case l.Crowd.Contacts == 0:
				m.to = (m.from + 1 + r.IntN(people-1)) % people
				others = []int{m.to}
			default:
				m.to = l.Crowd.contact(seed, m.from, r.IntN(l.Crowd.Contacts), people)
				others = []int{m.to}
			}
			for _, i := range others {
				if read := r.Float64() < l.Reads; read && i != m.from && l.Crowd.online(i) {
					m.readers = append(m.readers, i)
				}
			}
			if !yield(m) {
				return
			}
		}
	}
}

// size is that of the encrypted text, as in test/load/fleet.
func size(roll float64) int {
	switch {
	case roll < 0.70:
		return 128
	case roll < 0.95:
		return 512
	default:
		return 2048
	}
}

// town is a crowd that exists: accounts, phones, websites and groups.
type town struct {
	crowd
	seed       uint64
	phones     []*device
	webs       map[int]*device
	small, big []*commonv1.ChatRef
}

// player plays loads and measures them.
type player struct {
	t     *testing.T
	c     *cluster
	r     *recorder
	round string
	load  string

	mu     sync.Mutex
	open   map[string]*track
	lines  map[[2]string][]*track // the same by sender and chat, in order
	missed map[string]*absence    // what came while a person was away, by user
	newest map[[3]string]string   // message by device, chat and sender
	extra  int64                  // copies that came twice, or that nobody waits for
	gaveUp map[string]bool        // messages without an answer, or refused: the sender does not know whether they are saved
	copies map[[2]string]bool     // what came, by device and message
	again  int64                  // of extra: the same device had it already
	unsure int64                  // of extra: the first copy of a message in gaveUp
	mixed  int64                  // copies that came after a newer one of the same sender and chat
	left   map[string]float64     // rows of open work, counted after the stop
	early  int64                  // second ticks for somebody who does not have the message
	counts struct{ offered, started, saved, refused, failed, copies, ticks, blues, late, unheard atomic.Int64 }
	dumps  int    // of JMX in this round
	last   string // the name of the newest one; empty: something has happened since then
}

// absence is somebody who is away, until the last missed message is there.
type absence struct {
	missing int
	all     chan struct{}
}

// mostWaiting is where a load that is too high ends: so many messages have been
// sent and not answered. It also bounds the memory of this program.
const mostWaiting = 3000

// readTries is how often a phone starts again to tell what was read, two minutes
// each. How often that was needed is counted as reads_unheard.
const readTries = 4

// track is a message that is on its way: until all connected devices have it, and
// the sender's phone has all ticks for it.
type track struct {
	id      string
	line    [2]string // sender and chat
	load    string
	class   string
	due     time.Time
	missing int                  // copies on connected devices
	got     map[string]bool      // users who have it
	ticks   map[string]bool      // users whose second tick is missing
	reads   map[string]time.Time // when users read it whose blue tick is missing; zero: they will
	unread  map[string]bool      // users whose request to read it has failed for good
}

func newPlayer(t *testing.T, c *cluster, r *recorder, round string) *player {
	x := &player{t: t, c: c, r: r, round: round, open: map[string]*track{}, lines: map[[2]string][]*track{}, missed: map[string]*absence{}, newest: map[[3]string]string{},
		gaveUp: map[string]bool{}, copies: map[[2]string]bool{}}
	r.mu.Lock()
	r.extra = x.numbers
	r.mu.Unlock()
	return x
}

func (x *player) numbers() map[string]float64 {
	x.mu.Lock()
	open, extra, mixed, early, left := len(x.open), x.extra, x.mixed, x.early, x.left
	x.mu.Unlock()
	n := &x.counts
	all := map[string]float64{"offered": float64(n.offered.Load()), "started": float64(n.started.Load()), "saved": float64(n.saved.Load()),
		"refused": float64(n.refused.Load()), "failed": float64(n.failed.Load()), "copies": float64(n.copies.Load()),
		"second_ticks": float64(n.ticks.Load()), "blue_ticks": float64(n.blues.Load()), "started_late": float64(n.late.Load()), "reads_unheard": float64(n.unheard.Load()),
		"on_their_way": float64(open), "waiting": float64(x.waiting()), "twice": float64(extra), "out_of_order": float64(mixed), "false_ticks": float64(early)}
	maps.Copy(all, left)
	x.c.devices.mu.Lock()
	all["connected"] = float64(len(x.c.devices.byConn))
	x.c.devices.mu.Unlock()
	x.c.mu.Lock()
	defer x.c.mu.Unlock()
	maps.Copy(all, x.c.tries)
	return all
}

// waiting is how many messages have no answer yet.
func (x *player) waiting() int64 {
	n := &x.counts
	return n.started.Load() - n.saved.Load() - n.refused.Load() - n.failed.Load()
}

// parallel does something for each number, a few at a time.
func parallel(n int, f func(i int)) {
	places := make(chan struct{}, 32)
	var wg sync.WaitGroup
	for i := range n {
		places <- struct{}{}
		wg.Go(func() {
			defer func() { <-places }()
			f(i)
		})
	}
	wg.Wait()
}

// settle makes a crowd: everybody who is online is connected, and everybody has
// written once to each contact and group, so that only known chats are measured.
func (x *player) settle(c crowd, seed uint64) *town {
	x.last = ""
	w := &town{crowd: c, seed: seed, phones: make([]*device, c.People), webs: map[int]*device{}}
	var mu sync.Mutex
	parallel(c.People, func(i int) {
		user := uuid.NewString()
		phone := x.device(user, phone, i)
		if c.online(i) {
			phone.connect()
		}
		mu.Lock()
		w.phones[i] = phone
		mu.Unlock()
		if c.Web > 0 && i%c.Web == 0 && c.online(i) {
			site := x.device(user, web, i)
			site.connect()
			mu.Lock()
			w.webs[i] = site
			mu.Unlock()
		}
	})
	if c.Groups {
		for i := 0; i+smallGroup <= c.People; i += smallGroup {
			w.small = append(w.small, x.c.team(x.t, w.phones[i:i+smallGroup]...))
		}
		for i := 0; i+bigGroup <= c.People; i += bigGroup {
			w.big = append(w.big, x.c.team(x.t, w.phones[i:i+bigGroup]...))
		}
	}
	x.load = "opening"
	parallel(c.People, func(i int) {
		if !c.online(i) {
			return
		}
		for k := range c.Contacts {
			x.send(w, planned{from: i, class: toOne, to: c.contact(seed, i, k, c.People), bytes: 128}, time.Now())
		}
		if g := i / smallGroup; g < len(w.small) && i%smallGroup == 0 {
			x.send(w, planned{from: i, class: toSmall, to: g, bytes: 128}, time.Now())
		}
		if g := i / bigGroup; g < len(w.big) && i%bigGroup == 0 {
			x.send(w, planned{from: i, class: toBig, to: g, bytes: 128}, time.Now())
		}
	})
	x.drain(time.Minute)
	return w
}

// leave disconnects everybody. Without this the people of earlier loads would
// attach again after each restart, and be noise in all later ones.
func (x *player) leave(w *town) {
	x.last = ""
	parallel(len(w.phones), func(i int) {
		w.phones[i].disconnect()
		if site := w.webs[i]; site != nil {
			site.disconnect()
		}
	})
}

// device makes a device that is measured. The real app has a timer of 100 ms, so
// it confirms 0 to 100 ms after it has saved something, and the network needs
// time too: together 10 to 159 ms, always the same for one device. How long the
// second tick takes depends on this.
func (x *player) device(user string, kind commonv1.DeviceKind, i int) *device {
	d := x.c.device(x.t, user, kind)
	d.ackAfter, d.forget = time.Duration(10+i*37%150)*time.Millisecond, true
	name := map[commonv1.DeviceKind]string{phone: "phone", web: "web"}[kind]
	d.seen = func(e *chatv1.LogEntry) { x.seen(d, name, e) } // d.mu is held
	return d
}

// seen measures what a device gets.
func (x *player) seen(d *device, name string, e *chatv1.LogEntry) {
	now := time.Now()
	if m := e.GetMessage(); m != nil && m.SenderId != d.user {
		x.arrived(d, name, m, now)
	}
	if name != "phone" {
		return // the other devices of a person get the same ticks
	}
	for _, r := range e.GetReceipts().GetReceipts() {
		x.ticked(d, r, now)
	}
}

func (x *player) arrived(d *device, name string, m *chatv1.Message, now time.Time) {
	x.mu.Lock()
	defer x.mu.Unlock()
	key := [2]string{d.id, m.MessageId}
	if x.copies[key] { // it is not the copy that another device waits for
		x.extra++
		x.again++
		return
	}
	x.copies[key] = true
	// The ids of one sender grow with time, and he waits for each answer.
	if line := [3]string{d.id, m.Chat.Id, m.SenderId}; m.MessageId < x.newest[line] {
		x.mixed++
	} else {
		x.newest[line] = m.MessageId
	}
	one := x.open[m.MessageId]
	if one == nil || one.missing == 0 {
		if gap := x.missed[d.user]; gap != nil && gap.missing > 0 {
			if gap.missing--; gap.missing == 0 {
				close(gap.all)
			}
			x.counts.copies.Add(1)
		} else {
			x.extra++
			if x.gaveUp[m.MessageId] {
				x.unsure++
			}
		}
		return
	}
	one.missing--
	one.got[d.user] = true
	x.counts.copies.Add(1)
	x.r.event(x.round, one.load, "arrives", one.class, name, now.Sub(one.due))
	if _, reads := one.reads[d.user]; reads && name == "phone" {
		time.AfterFunc(time.Second, func() { x.read(d, m) })
	}
	x.finishedLocked(one)
}

// ticked handles a receipt. It is for all messages of a chat up to a position,
// so ticks that were merged count for each message. Read also means delivered.
func (x *player) ticked(d *device, r *chatv1.Receipt, now time.Time) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, one := range slices.Clone(x.lines[[2]string{d.user, r.Chat.Id}]) {
		if one.id > r.UpTo.MessageId {
			break
		}
		if one.ticks[r.FromUserId] {
			if !one.got[r.FromUserId] {
				x.early++
			}
			delete(one.ticks, r.FromUserId)
			x.counts.ticks.Add(1)
			x.r.event(x.round, one.load, "second tick", one.class, "phone", now.Sub(one.due))
		}
		if at := one.reads[r.FromUserId]; r.Kind == read && !at.IsZero() {
			delete(one.reads, r.FromUserId)
			x.counts.blues.Add(1)
			x.r.event(x.round, one.load, "blue tick", one.class, "phone", now.Sub(at))
		}
		x.finishedLocked(one)
	}
}

// finishedLocked forgets a message when nothing of it is missing.
func (x *player) finishedLocked(one *track) {
	if one.missing == 0 && len(one.ticks) == 0 && len(one.reads) == 0 {
		x.forgetLocked(one)
	}
}

func (x *player) forgetLocked(one *track) {
	delete(x.open, one.id)
	x.lines[one.line] = slices.DeleteFunc(x.lines[one.line], func(t *track) bool { return t == one })
	if len(x.lines[one.line]) == 0 {
		delete(x.lines, one.line)
	}
}

func (x *player) read(d *device, m *chatv1.Message) {
	x.mu.Lock()
	if one := x.open[m.MessageId]; one != nil {
		one.reads[d.user] = time.Now()
	}
	x.mu.Unlock()
	// The app keeps what the server does not know yet, and tells it again. The page
	// that somebody has read is not lost because a server was busy for two minutes.
	var err error
	for range readTries {
		_, err = call(x.c, d.user, func(client chatv1.ChatServiceClient, ctx context.Context) (*chatv1.MarkReadResponse, error) {
			return client.MarkRead(ctx, &chatv1.MarkReadRequest{UserId: d.user, DeviceId: d.id, Chat: m.Chat,
				Read: []*chatv1.ReadUpTo{{SenderId: m.SenderId, UpTo: &commonv1.Position{SavedAtMs: m.SavedAtMs, MessageId: m.MessageId}}}})
		})
		if !errors.Is(err, errGaveUp) || x.t.Context().Err() != nil {
			break
		}
		x.counts.unheard.Add(1)
	}
	if err != nil && x.t.Context().Err() == nil {
		x.t.Errorf("read: %v", err)
		x.mu.Lock()
		if one := x.open[m.MessageId]; one != nil {
			one.unread[d.user] = true
		}
		x.mu.Unlock()
	}
}

// send sends one message. The single tick counts from the moment when it was
// due: a person does not care whose fault a delay is.
func (x *player) send(w *town, m planned, due time.Time) {
	from := w.phones[m.from]
	one := &track{load: x.load, class: m.class, due: due, got: map[string]bool{}, ticks: map[string]bool{}, reads: map[string]time.Time{}, unread: map[string]bool{}}
	var chat *commonv1.ChatRef
	var others []int
	switch m.class {
	case toSmall:
		chat = w.small[m.to]
		for i := range smallGroup {
			others = append(others, m.to*smallGroup+i)
		}
	case toBig:
		chat = w.big[m.to]
		for i := range bigGroup {
			others = append(others, m.to*bigGroup+i)
		}
	default:
		chat, others = direct(w.phones[m.to]), []int{m.to}
	}
	var away []string
	for _, i := range others {
		if i == m.from {
			continue
		}
		if !w.online(i) {
			away = append(away, w.phones[i].user)
			continue
		}
		one.missing++
		one.ticks[w.phones[i].user] = true
		if w.webs[i] != nil {
			one.missing++
		}
	}
	for _, i := range m.readers {
		one.reads[w.phones[i].user] = time.Time{}
	}

	line := from.chain(chat)
	line.mu.Lock() // one message after the other in a chat, as in the app
	defer line.mu.Unlock()
	id, prev := uuid.Must(uuid.NewV7()).String(), ""
	if len(line.ids) > 0 {
		prev = line.ids[0]
	}
	one.id, one.line = id, [2]string{from.user, chat.Id}
	x.mu.Lock()
	x.open[id] = one
	x.lines[one.line] = append(x.lines[one.line], one)
	x.mu.Unlock()
	x.counts.started.Add(1)
	body := &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: strings.Repeat("x", m.bytes)}}}
	resp, err := from.try(chat, id, prev, body)
	switch {
	case err != nil:
		x.counts.failed.Add(1)
		x.t.Errorf("a message was not saved: %v", err)
	case resp.Result != saved && resp.Result != chatv1.SendResult_SEND_RESULT_DUPLICATE:
		x.counts.refused.Add(1)
		x.t.Errorf("a message was refused: %v", resp.Result)
	default:
		line.ids = []string{id}
		x.mu.Lock()
		for _, user := range away {
			if x.missed[user] == nil {
				x.missed[user] = &absence{all: make(chan struct{})}
			}
			x.missed[user].missing++
		}
		x.finishedLocked(one) // perhaps nobody is online
		x.mu.Unlock()
		x.counts.saved.Add(1)
		x.r.event(x.round, one.load, "single tick", m.class, "phone", time.Since(due))
		return
	}
	x.mu.Lock()
	x.gaveUp[id] = true
	x.forgetLocked(one)
	x.mu.Unlock()
}

// explain says what is missing of the messages that are still open, and what the
// copies were that nobody waited for.
func (x *player) explain() string {
	x.mu.Lock()
	defer x.mu.Unlock()
	var copies, ticks, blues, failed, noCopy, noTick int
	for _, one := range x.open {
		copies += one.missing
		ticks += len(one.ticks)
		blues += len(one.reads)
		for user := range one.reads {
			if one.unread[user] {
				failed++
			}
		}
		if one.missing > 0 {
			noCopy++
		} else if len(one.ticks) > 0 {
			noTick++
		}
	}
	return fmt.Sprintf("open %d: %d without a copy, %d more without a second tick; missing copies %d, second ticks %d, blue ticks %d (request to read failed: %d); extra copies %d: same device again %d, sender had no answer %d",
		len(x.open), noCopy, noTick, copies, ticks, blues, failed, x.extra, x.again, x.unsure)
}

// drain waits until every message is everywhere. It returns how many are not.
func (x *player) drain(most time.Duration) (missing int) {
	for end := time.Now().Add(most); ; time.Sleep(50 * time.Millisecond) {
		x.mu.Lock()
		missing = len(x.open)
		x.mu.Unlock()
		if missing == 0 || time.Now().After(end) {
			return missing
		}
	}
}

// result is a line in loads.jsonl.
type result struct {
	Round   string             `json:"round"`
	Load    scene              `json:"load"`
	Began   int64              `json:"began"`
	Counted int64              `json:"counted"`         // from here on
	Ended   int64              `json:"ended"`           // up to here
	Broke   float64            `json:"broke,omitempty"` // after so many seconds too many messages were waiting, and the load ended
	Drained int64              `json:"drained"`         // all are everywhere
	Dumps   [2]string          `json:"dumps"`           // files in jmx/ from before and after it
	Missing int                `json:"missing"`
	Before  map[string]float64 `json:"before"`
	After   map[string]float64 `json:"after"`
}

// play runs a load in a town and waits until everything has arrived. All
// counters are read exactly at both ends of the time that counts.
func (x *player) play(ctx context.Context, w *town, l scene) {
	x.load = l.Name
	res := x.begin(l)
	begin := time.Now()
	res.Began = begin.UnixMilli()
	next, done := iter.Pull(l.plan(w.seed))
	defer done()
	var wg sync.WaitGroup
	wg.Go(func() {
		time.Sleep(l.Skip)
		res.Counted = x.r.look(ctx)
		x.edge(ctx, "start")
	})
	for _, f := range l.Faults {
		wg.Go(func() {
			time.Sleep(time.Until(begin.Add(f.After)))
			x.stopMaster(f.Signal)
		})
	}
	joining, joined := context.WithCancel(ctx)
	defer joined()
	if _, first := l.at(0); first < w.People {
		parallel(w.People-first, func(i int) { w.phones[first+i].disconnect() })
		wg.Go(func() { x.join(joining, w, l, begin, first) })
	}
	end := begin.Add(l.length())
	if l.Senders > 0 {
		var mu sync.Mutex
		for range l.Senders {
			wg.Go(func() {
				for time.Now().Before(end) {
					mu.Lock()
					m, _ := next()
					mu.Unlock()
					x.counts.offered.Add(1)
					x.send(w, m, time.Now())
				}
			})
		}
	} else {
		for m, ok := next(); ok; m, ok = next() {
			if x.waiting() > mostWaiting {
				res.Broke = time.Since(begin).Seconds()
				end = time.Now()
				break
			}
			due := begin.Add(m.at)
			time.Sleep(time.Until(due))
			x.counts.offered.Add(1)
			if time.Since(due) > 10*time.Millisecond {
				x.counts.late.Add(1) // this program is too slow: the round does not count
			}
			wg.Go(func() { x.send(w, m, due) })
		}
	}
	time.Sleep(time.Until(end))
	x.edge(ctx, "end")
	res.Ended = x.r.look(ctx)
	joined()
	wg.Wait()
	x.end(ctx, res)
}

// join connects people two seconds before their time has come. Only the climb
// starts with fewer people than its crowd has.
func (x *player) join(ctx context.Context, w *town, l scene, begin time.Time, there int) {
	for ctx.Err() == nil && there < w.People {
		_, now := l.at(time.Since(begin) + 2*time.Second)
		for ; there < now; there++ {
			if w.online(there) {
				w.phones[there].connect()
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// comeBack connects everybody who was away, ten each second, and measures how
// long it takes until each has all missed messages.
func (x *player) comeBack(ctx context.Context, w *town, after string) {
	res := x.begin(scene{Name: "back after " + after, Crowd: w.crowd})
	res.Began = x.r.look(ctx)
	res.Counted = res.Began
	var wg sync.WaitGroup
	for i, d := range w.phones {
		if w.online(i) {
			continue
		}
		x.mu.Lock()
		gap := x.missed[d.user]
		x.mu.Unlock()
		if gap == nil {
			continue // nobody wrote
		}
		wg.Go(func() {
			begin := time.Now()
			d.connect()
			select {
			case <-gap.all:
				x.r.event(x.round, res.Load.Name, "sync", "", "phone", time.Since(begin))
			case <-time.After(time.Minute):
				x.t.Errorf("%s: a phone did not get everything in a minute after it came back", x.round)
			}
		})
		time.Sleep(100 * time.Millisecond)
	}
	wg.Wait()
	time.Sleep(time.Second) // for the last confirmations
	res.Ended = x.r.look(ctx)
	x.end(ctx, res)
}

func (x *player) stopMaster(signal syscall.Signal) {
	master, ok := x.c.watcher.Table().Master("s0")
	if !ok {
		x.t.Error("there is no master to stop")
		return
	}
	s := x.c.at(master.Addr)
	began := time.Now()
	s.signal(signal)
	err := s.wait() // after SIGKILL there is always an error
	if err != nil && signal != syscall.SIGKILL {
		x.t.Errorf("%s did not stop cleanly: %v", s.name, err)
	}
	x.r.event(x.round, x.load, "fault: "+signal.String(), "", s.name, time.Since(began))
	time.Sleep(5 * time.Second)
	x.c.start(s)
}

// quiet waits until Kafka has nothing left for Chat.
func (x *player) quiet(ctx context.Context) {
	for end := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		if by := x.c.lagByGroup(ctx); by != nil && sum(by) == 0 || ctx.Err() != nil {
			return
		}
		if time.Now().After(end) {
			x.t.Errorf("%s | %s: Kafka still has work after a minute", x.round, x.load)
			return
		}
	}
}

func (x *player) begin(l scene) *result {
	if x.last == "" {
		x.dump()
	}
	return &result{Round: x.round, Load: l, Before: x.numbers(), Dumps: [2]string{x.last}}
}

func (x *player) dump() {
	x.dumps++
	x.last = fmt.Sprintf("%s_%02d", strings.ReplaceAll(x.round, " ", ""), x.dumps)
	x.r.dump(x.last)
}

// end waits until all is quiet, and writes the line about the load.
func (x *player) end(ctx context.Context, res *result) {
	res.Missing = x.drain(2 * time.Minute)
	x.quiet(ctx)
	x.edge(ctx, "drained")
	res.Drained = x.r.look(ctx)
	res.After = x.numbers()
	x.dump()
	res.Dumps[1] = x.last
	x.r.load(res)
	if res.Missing > 0 {
		x.t.Errorf("%s | %s: %d messages are not everywhere after two minutes", x.round, res.Load.Name, res.Missing)
	}
	if res.Missing > 0 || res.After["twice"] > 0 {
		x.t.Logf("%s | %s: %s", x.round, res.Load.Name, x.explain())
	}
	n, late := res.After["saved"]-res.Before["saved"], res.After["started_late"]-res.Before["started_late"]
	x.t.Logf("%s | %s | %.0f messages in %v, %.0f of them started late, everything is there after %v", x.round, res.Load.Name, n,
		time.Duration(res.Ended-res.Began)*time.Millisecond, late, time.Duration(res.Drained-res.Ended)*time.Millisecond)
}
