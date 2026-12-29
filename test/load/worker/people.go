package worker

import (
	"context"
	mathrand "math/rand/v2"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

const (
	actionsLimit = 50_000  // that wait: many times what the plan can want
	looksLimit   = 600_000 // the same, about 100 bytes each

	typeAhead    = 8 * time.Second // nobody types longer before a message
	typingAgain  = 5 * time.Second // the app repeats it, and others hide it after seven seconds
	vainShare    = 20              // after one in so many messages somebody types, and sends nothing
	vainAfter    = 3 * time.Second
	editedText   = 40 // bytes at least
	shortestAway = 20 * time.Second
	longestAway  = 2 * time.Minute

	// What is so late is left out and counted: a worker that stood still must not do
	// at once what it has missed.
	tooLate = 10 * time.Second
)

// More counts of what people do. phone has the others.
const (
	putAway = "put_away" // phones
	typed   = "typing_shown"
)

// people are the own users in a run that imitates a day: what they write, and what
// they do because of the messages of others.
type people struct {
	p     *play
	talk  *talk.Profile
	files *files
	texts map[string]string // the counts of new texts, by class

	actions *agenda[func(at time.Time)]
	looks   *agenda[look]
	sizes   []int // how many get a message in each group

	mu     sync.Mutex
	picked struct { // the last message in a group to which somebody reacts
		from fleet.User
		seq  uint32
		who  fleet.User
	}
}

// look is when somebody reads up to a message.
type look struct {
	by *phone.Phone
	to phone.Place
}

func newPeople(p *play) *people {
	d := &people{p: p, talk: p.setup.Talk, files: newFiles(p), looks: newAgenda(looksLimit, func(l look, _ time.Time) { l.by.Look(l.to) })}
	d.actions = newAgenda(actionsLimit, func(do func(time.Time), at time.Time) { do(at) })
	d.texts = map[string]string{}
	for _, c := range d.talk.Texts {
		d.texts[c.Name] = phone.TextsDue + c.Name
	}
	shape := p.setup.Shape
	for g := range shape.Groups() {
		all, _ := p.rota.Copies(fleet.Message{Group: fleet.Group(g)}, 0, 0)
		d.sizes = append(d.sizes, all)
	}
	return d
}

// run ends when ctx does.
func (d *people) run(ctx context.Context) {
	var g sync.WaitGroup
	g.Go(func() { d.actions.run(ctx) })
	g.Go(func() { d.looks.run(ctx) })
	g.Go(func() { d.files.run(ctx) })
	g.Go(func() { d.typeFirst(ctx) })
	g.Wait()
}

// close ends everything that people do later.
func (d *people) close() {
	d.actions.close()
	d.looks.close()
}

func (d *people) count(at time.Time, name string) { d.p.world.Stats.Count(at, name, 1) }

// write writes message number n of the plan.
func (d *people) write(ctx context.Context, n uint64, from *phone.Phone, m fleet.Message, due time.Time) {
	o := phone.Out{Message: m, Due: due}
	if m.From < 2 {
		o.Content, o.Size = app.Say(phone.Words(m.Bytes)), m.Bytes
		from.Send(o)
		return
	}
	it := d.talk.Item(n)
	var file bool
	if o.Content, o.Family, o.Size, file = d.files.take(n, from); !file {
		text, old := "", false
		if it.Forward {
			text, old = from.Forwardable()
		}
		if !old {
			text = d.talk.Text(n, it)
			d.count(due, d.texts[it.Class])
		}
		o.Content, o.Family, o.Size = app.Say(text), talk.Text, len(text)
		o.Content.Forwarded = old
	}
	switch {
	case o.Content.Forwarded:
		d.count(due, phone.ForwardsSent)
	case it.Forward:
		d.count(due, phone.ForwardMissed)
	}
	if it.Reply {
		if to, ok := from.Answerable(m); ok {
			o.Content.ReplyTo = &to
			d.count(due, phone.RepliesSent)
		} else {
			d.count(due, phone.ReplyMissed)
		}
	}
	o.Saved = func(id string, seq uint32, at time.Time) { d.saved(from, m, o.Family, id, seq, at) }
	from.Send(o)
	if m.Group < 0 && n%watchShare == 0 {
		d.p.extras.watch(ctx, from, m.To)
	}
}

// later puts an action on the agenda.
func (d *people) later(at time.Time, do func(at time.Time)) {
	if !d.actions.add(at, do) {
		d.count(at, phone.ActionMissed)
	}
}

// act does an action, if that is still possible.
func (d *people) act(by *phone.Phone, o phone.Out) {
	if d.p.halted() != "" || time.Since(o.Due) > tooLate || !by.Act(o) {
		d.count(o.Due, phone.ActionMissed)
	}
}

// saved is the single tick of an own message: now it can be changed. The phone
// holds its lock.
func (d *people) saved(from *phone.Phone, m fleet.Message, holds talk.Family, id string, seq uint32, at time.Time) {
	what, after, ok := d.talk.Change(uint32(from.User), seq)
	if !ok || what == talk.Edit && holds != talk.Text {
		return
	}
	d.later(at.Add(after), func(at time.Time) {
		o := phone.Out{Message: m, Due: at, Family: what}
		if what == talk.Edit {
			key := uint64(from.User)<<32 | uint64(seq)
			text := d.talk.Text(key, talk.Item{Bytes: editedText + int(seq%editedText)})
			o.Content.Edit, o.Size = &app.Edit{TargetID: id, Text: text}, len(text)
		} else {
			o.Content.Delete = &app.Delete{TargetID: id}
		}
		d.act(from, o)
	})
}

// arrived is for each message that one of the own people gets for the first time.
// The phone holds its lock.
func (d *people) arrived(by *phone.Phone, a phone.Arrival) {
	c := a.Message.Content
	if c == nil || c.Reaction != nil || c.Edit != nil || c.Delete != nil {
		return
	}
	if c.Media != nil {
		d.files.arrived(by, c.Media)
	}
	from, me := uint32(a.From), uint32(by.User)
	if after, ok := d.talk.Look(from, a.Seq, me); ok && !d.looks.add(a.At.Add(after), look{by, a.Place()}) {
		d.count(a.At, phone.ReadMissed)
	}
	if from < 2 || me < 2 {
		return
	}
	people := 1
	if a.Group >= 0 {
		people = d.sizes[a.Group]
	}
	r, ok := d.talk.Reaction(from, a.Seq, people)
	if !ok || a.Group >= 0 && d.reacts(a, r.By) != by.User {
		return
	}
	to, id := fleet.Message{From: by.User, To: a.From, Group: a.Group}, a.Message.MessageID
	react := func(f talk.Family, emoji string, at time.Time, saved func(string, uint32, time.Time)) {
		d.act(by, phone.Out{
			Message: to, Content: app.Content{Reaction: &app.Reaction{TargetID: id, Emoji: emoji}},
			Due: at, Family: f, Size: len(emoji), Saved: saved,
		})
	}
	d.later(a.At.Add(r.After), func(at time.Time) {
		react(talk.React, r.Emoji, at, func(_ string, _ uint32, at time.Time) {
			if r.Then != 0 { // only what is there can be changed
				d.later(at.Add(r.Later), func(at time.Time) { react(r.Then, r.Other, at, nil) })
			}
		})
	})
}

// reacts finds the person in a group who reacts to a message. A message comes to
// thousands at the same time, so the last answer is kept.
func (d *people) reacts(a phone.Arrival, i int) fleet.User {
	d.mu.Lock()
	defer d.mu.Unlock()
	if l := &d.picked; l.from != a.From || l.seq != a.Seq {
		all := d.p.setup.Shape.Recipients(fleet.Message{From: a.From, Group: a.Group})
		l.from, l.seq, l.who = a.From, a.Seq, all[min(i, len(all)-1)]
	}
	return d.picked.who
}

// typeFirst shows who writes before a message is sent. It never moves the message.
func (d *people) typeFirst(ctx context.Context) {
	d.p.seconds(ctx, typeAhead, func(_, _ int, q *part, s second) bool {
		for j, after := range s.moments {
			n, due := s.first+uint64(j), s.at.Add(after)
			pause, vain := d.talk.Pause(n), n%vainShare == 0
			if j == 0 && s.pair >= 0 || pause == 0 && !vain {
				continue
			}
			m := d.p.planned(n, due, q)
			from := d.p.mine(m.From)
			if from == nil {
				continue
			}
			for at := due.Add(-pause); at.Before(due); at = at.Add(typingAgain) {
				d.typing(from, m, at, "text")
			}
			if vain {
				d.typing(from, m, due.Add(vainAfter), "text")
				d.typing(from, m, due.Add(2*vainAfter), "stopped")
			}
		}
		return true
	})
}

// typing is lost without harm if there is no room for it.
func (d *people) typing(from *phone.Phone, m fleet.Message, at time.Time, kind string) {
	d.actions.add(at, func(time.Time) {
		if d.p.halted() == "" && from.Typing(m, kind) {
			d.count(at, typed)
		}
	})
}

// pocket puts a phone away for a while.
func (d *people) pocket(who *phone.Phone, dice *mathrand.Rand) {
	if !who.Front(false) {
		return
	}
	d.count(time.Now(), putAway)
	away := shortestAway + time.Duration(dice.Int64N(int64(longestAway-shortestAway)))
	d.actions.add(time.Now().Add(away), func(time.Time) { who.Front(true) })
}
