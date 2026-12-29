package phone

import (
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

// What a phone does only in a run that imitates a day.
const (
	// Nobody writes more than 30 messages and actions a minute. An action needs some
	// room below that, because the messages of the plan never wait for it.
	perMinute   = 25
	keptChats   = 10  // whose last message can be answered
	keptText    = 512 // bytes of a text that can be forwarded
	snippetSize = 60  // bytes; the contract allows 200 characters
	heldBack    = 32  // messages after a missing one, for each chain
	readAtOnce  = 100 // people in one chat.read
)

// The counts of the actions together. For each family f there are also due_f,
// confirmed_f, copies_f and the time tick_f. A receiver cannot tell a changed
// reaction from a first one, so both are in copies_react.
const (
	ActionsDue       = "actions_due"
	ActionsConfirmed = "actions_confirmed"
	ActionsRefused   = "actions_refused"
	ActionsRetried   = "actions_retried"
	Reads            = "reads" // how often somebody has read a chat of one sender
)

// What people wrote, and what they could not do because there was nothing to answer,
// no room, or a person who has gone or has written too much. The workers count it,
// and the report reads it.
const (
	RepliesSent   = "replies_sent" // original messages that answer another one
	ForwardsSent  = "forwards_sent"
	ReplyMissed   = "reply_missed"
	ForwardMissed = "forward_missed"
	ActionMissed  = "action_missed"
	ReadMissed    = "read_missed"
	TextsDue      = "due_text_" // and the class of the length: new texts
)

// named holds a name for each family, because they are needed for every message.
type named []string

func names(prefix string) named {
	var all named
	for _, f := range talk.Families() {
		all = append(all, prefix+f.String())
	}
	return all
}

var dueOf, confirmedOf, copiesOf, tickOf = names("due_"), names("confirmed_"), names("copies_"), names("tick_")

// Out is something that a person sends: a message of the plan, or an action.
type Out struct {
	fleet.Message
	Content app.Content
	Due     time.Time
	Family  talk.Family
	Size    int // bytes of the text or the file
	// Saved is called once, at the single tick. The phone holds its lock, so it must
	// not block or use the phone. It can be nil.
	Saved func(id string, seq uint32, at time.Time)
}

// Arrival is a message of somebody else that a phone gets for the first time.
type Arrival struct {
	From    fleet.User
	Seq     uint32
	Group   fleet.Group // -1 for a direct chat
	At      time.Time
	Message *app.LogMessage
}

// Place is a message of somebody up to which a chat is read. It holds no text,
// because many of them wait for their time.
type Place struct {
	From      fleet.User
	Group     fleet.Group // -1 for a direct chat
	Seq       uint32
	MessageID string
	SavedAtMS int64
}

// Place is where somebody is who has read this.
func (a *Arrival) Place() Place {
	return Place{a.From, a.Group, a.Seq, a.Message.MessageID, a.Message.SavedAtMS}
}

// behind is a chain in which a message is missing: whole is the last one before
// it, and later are those that came after it.
type behind struct {
	whole uint32
	later []arrived
}

type arrived struct{ seq, prev uint32 }

// day is what a phone knows for that. It is guarded by Phone.mu.
type day struct {
	away    bool // the app is in the background
	writes  []time.Time
	oldest  int
	kept    []memory
	forward memory
	broken  map[chain]*behind
	unread  map[chain]Place // looked at, but not told yet
	telling bool
}

// memory is a message that has really arrived.
type memory struct {
	chat   chain // from is 0 in a group
	sender fleet.User
	id     string
	text   string
}

func chatOf(from fleet.User, g fleet.Group) chain {
	if g >= 0 {
		return chain{0, g}
	}
	return chain{from, g}
}

// Act sends an action. It is false if the app is closed, or if this person has
// written too much in the last minute.
func (p *Phone) Act(o Out) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if p.stop == nil || len(p.day.writes) == perMinute && now.Sub(p.day.writes[p.day.oldest]) < time.Minute {
		return false
	}
	p.send(o, now)
	return true
}

// Send sends a message of the plan. It goes out as soon as the connection and the
// messages before it allow. Who has put the phone away takes it again.
func (p *Phone) Send(o Out) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	p.wrote = now
	p.send(o, now)
}

// noted remembers when something was written. It needs mu.
func (d *day) noted(now time.Time) {
	if len(d.writes) < perMinute {
		d.writes = append(d.writes, now)
		return
	}
	d.writes[d.oldest] = now
	d.oldest = (d.oldest + 1) % perMinute
}

// Front brings the app to the front, or puts it into the background. It is false
// if there is no connection, or if nothing changes.
func (p *Phone) Front(open bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.front(open, time.Now())
}

// front needs mu.
func (p *Phone) front(open bool, now time.Time) bool {
	if p.link == nil || !p.link.ready || p.day.away != open {
		return false
	}
	p.day.away = !open
	p.enqueue(p.link, "app.state", "", map[string]any{"open": open})
	if open {
		p.tell(now)
	}
	return true
}

// Answerable is a message of a chat that this person has got, to answer it.
func (p *Phone) Answerable(m fleet.Message) (app.Reply, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	chat := chatOf(m.To, m.Group)
	for _, k := range p.day.kept {
		if k.chat == chat {
			return app.Reply{MessageID: k.id, SenderID: p.w.UserID(k.sender), Snippet: k.text}, true
		}
	}
	return app.Reply{}, false
}

// Forwardable is the text of a message that this person has got.
func (p *Phone) Forwardable() (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.day.forward.text, p.day.forward.id != ""
}

// remember keeps the last message of a few chats. It needs mu.
func (p *Phone) remember(a Arrival) {
	d, c := &p.day, a.Message.Content
	switch {
	case c.Delete != nil: // nobody answers what is gone
		d.kept = slices.DeleteFunc(d.kept, func(k memory) bool { return k.id == c.Delete.TargetID })
		if d.forward.id == c.Delete.TargetID {
			d.forward = memory{}
		}
		return
	case family(a.From, c).Action():
		return
	}
	m := memory{chat: chatOf(a.From, a.Group), sender: a.From, id: a.Message.MessageID}
	if c.Text != nil {
		if len(c.Text.Text) <= keptText {
			d.forward = m
			d.forward.text = c.Text.Text
		}
		m.text = snippet(c.Text.Text)
	}
	d.kept = slices.DeleteFunc(d.kept, func(k memory) bool { return k.chat == m.chat })
	if len(d.kept) == keptChats {
		d.kept = slices.Delete(d.kept, 0, 1)
	}
	d.kept = append(d.kept, m)
}

// snippet is the beginning of a text. It is a copy, so that the text can go.
func snippet(s string) string {
	if len(s) <= snippetSize {
		return s
	}
	n := snippetSize
	for !utf8.RuneStart(s[n]) {
		n--
	}
	return strings.Clone(s[:n])
}

// family is what a receiver sees in a message.
func family(from fleet.User, c *app.Content) talk.Family {
	switch {
	case c == nil || from < 2:
		return talk.Fixed
	case c.Reaction != nil && c.Reaction.Emoji == "":
		return talk.Unreact
	case c.Reaction != nil:
		return talk.React
	case c.Edit != nil:
		return talk.Edit
	case c.Delete != nil:
		return talk.Delete
	case c.Gif != nil:
		return talk.GIF
	case c.Media == nil:
		return talk.Text
	case strings.HasPrefix(c.Media.FileName, talk.Sticker.String()):
		return talk.Sticker
	}
	switch c.Media.Kind {
	case "photo":
		return talk.Photo
	case "video":
		return talk.Video
	case "voice":
		return talk.Voice
	default:
		return talk.Document
	}
}

// Look is when the person reads a chat up to a message that has arrived. The
// server hears of it when the app is in front, and never of a message after a
// missing one.
func (p *Phone) Look(a Place) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c := chain{a.From, a.Group}
	if a.Seq <= p.chains[c].read || a.Seq <= p.day.unread[c].Seq {
		return // with a later one
	}
	if p.day.unread == nil {
		p.day.unread = map[chain]Place{}
	}
	p.day.unread[c] = a
	p.tell(time.Now())
}

// tell sends what was read, chat by chat, but not more often than somebody can
// look into another chat. It needs mu.
func (p *Phone) tell(now time.Time) {
	d := &p.day
	if len(d.unread) == 0 || d.away || p.offClock(now) || d.telling || p.link == nil || !p.link.ready {
		return // the next message, the next connection or the app in front asks again
	}
	if wait := readEvery - now.Sub(p.sawAt); wait > 0 {
		p.tellLater(wait)
		return
	}
	var chat *chain
	var read []app.ReadUpTo
	for c, to := range d.unread {
		if b := d.broken[c]; b != nil && to.Seq > b.whole {
			continue
		}
		if this := chatOf(c.from, c.group); chat == nil {
			chat = &this
		} else if *chat != this {
			continue
		}
		read = append(read, app.ReadUpTo{SenderID: p.w.UserID(c.from), UpTo: app.Position{SavedAtMS: to.SavedAtMS, MessageID: to.MessageID}})
		last := p.chains[c]
		last.read = to.Seq
		p.chains[c] = last
		delete(d.unread, c)
		if len(read) == readAtOnce {
			break
		}
	}
	if chat == nil {
		return
	}
	p.sawAt = now
	p.w.Stats.Count(now, Reads, int64(len(read)))
	p.enqueue(p.link, "chat.read", read[0].UpTo.MessageID+"/read", map[string]any{"chat": p.w.chat(chat.from, chat.group), "read": read})
	if len(d.unread) > 0 {
		p.tellLater(readEvery)
	}
}

// offClock reports whether the second user has the phone away, which follows a
// clock of its own.
func (p *Phone) offClock(now time.Time) bool {
	k, open := PairToggle(p.w.Start, now)
	return p.User == 1 && k >= 0 && !open
}

func (p *Phone) tellLater(wait time.Duration) {
	p.day.telling = true
	time.AfterFunc(wait, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.day.telling = false
		p.tell(time.Now())
	})
}

// whole notes which messages of a chain are there without a hole. last is the last
// one before this. It needs mu.
func (p *Phone) whole(c chain, seq, prev, last uint32, now time.Time) {
	d := &p.day
	b := d.broken[c]
	if b == nil {
		if prev <= last {
			return
		}
		if d.broken == nil {
			d.broken = map[chain]*behind{}
		}
		d.broken[c] = &behind{last, []arrived{{seq, prev}}}
		return
	}
	if len(b.later) < heldBack { // with more, this chain stays as it is: nobody reads on
		b.later = append(b.later, arrived{seq, prev})
	}
	for again := true; again; {
		again = false
		b.later = slices.DeleteFunc(b.later, func(l arrived) bool {
			fits := l.prev <= b.whole
			if fits {
				b.whole, again = max(b.whole, l.seq), true
			}
			return fits
		})
	}
	if len(b.later) == 0 {
		delete(d.broken, c)
	}
	p.tell(now)
}

// Typing shows the others that this person writes, or has stopped. It is false if
// nobody can see it.
func (p *Phone) Typing(m fleet.Message, kind string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.link == nil || !p.link.ready {
		return false
	}
	p.front(true, time.Now())
	p.enqueue(p.link, "typing", "", map[string]any{"chat": p.w.chat(m.To, m.Group), "kind": kind})
	return true
}
