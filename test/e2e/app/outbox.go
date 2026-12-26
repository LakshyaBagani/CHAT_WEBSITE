package app

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"
)

const (
	maxInFlight  = 16
	answerWait   = 10 * time.Second
	firstRetry   = time.Second
	maxRetryWait = time.Minute
	maxRepoints  = 10
)

// Outgoing is a message that the user has written on this device. Its fields
// belong to the outbox until Done is closed.
type Outgoing struct {
	ID      string
	Chat    Chat
	Content Content

	SavedAtMS int64  // when the server saved it, or 0
	Refused   string // the reason or error code, if the server never will
	Tries     int

	prev      string
	inFlight  bool
	sentAt    time.Time
	notBefore time.Time
	repoints  int
	done      chan struct{}
}

// Prev is the message before this one in the chain, or "". It can change until
// the message is saved.
func (o *Outgoing) Prev() string { return o.prev }

// Done is closed when the message has its final answer.
func (o *Outgoing) Done() <-chan struct{} { return o.done }

// chain is what this device sends in one chat, in order.
type chain struct {
	last    string   // the last message in the chain, sent or not
	written []string // every id, in the order of writing
	waiting []*Outgoing
}

// Outbox keeps unsent messages and decides when to send which. It follows
// "Rules for the app when sending" of the contract. It is not safe for
// concurrent use.
type Outbox struct {
	chains     map[Chat]*chain
	order      []Chat // of chains, so that no chat waits for ever
	byID       map[string]*Outgoing
	saved      map[string]int64
	inFlight   int
	answers    map[string]int // rejections and errors by reason
	complaints []string
}

// NewOutbox makes an empty outbox.
func NewOutbox() *Outbox {
	return &Outbox{chains: map[Chat]*chain{}, byID: map[string]*Outgoing{}, saved: map[string]int64{}, answers: map[string]int{}}
}

func (o *Outbox) complain(format string, args ...any) {
	if len(o.complaints) < maxComplaints {
		o.complaints = append(o.complaints, fmt.Sprintf(format, args...))
	}
}

// Add puts a message behind the others of its chat.
func (o *Outbox) Add(id string, chat Chat, content Content) *Outgoing {
	c := o.chains[chat]
	if c == nil {
		c = &chain{}
		o.chains[chat] = c
		o.order = append(o.order, chat)
	}
	m := &Outgoing{ID: id, Chat: chat, Content: content, prev: c.last, done: make(chan struct{})}
	c.last = id
	c.written = append(c.written, id)
	c.waiting = append(c.waiting, m)
	o.byID[id] = m
	return m
}

// Next returns the messages to send now, in order, and counts them as sent.
func (o *Outbox) Next(now time.Time) []*Outgoing {
	var send []*Outgoing
	for _, chat := range o.order {
	messages:
		for _, m := range o.chains[chat].waiting {
			switch {
			case m.inFlight && now.Sub(m.sentAt) >= answerWait:
				o.landed(m)
				m.notBefore = now.Add(retryWait(m.Tries))
				break messages
			case m.inFlight:
			case now.Before(m.notBefore), o.inFlight >= maxInFlight:
				break messages // later ones would only be refused
			default:
				m.inFlight, m.sentAt = true, now
				m.Tries++
				o.inFlight++
				send = append(send, m)
			}
		}
	}
	return send
}

// retryWait is 1 s, 2 s, 4 s ... up to a minute, a part of it random.
func retryWait(tries int) time.Duration {
	wait := min(firstRetry<<min(max(tries-1, 0), 10), maxRetryWait)
	return wait/2 + rand.N(wait/2)
}

func (o *Outbox) landed(m *Outgoing) {
	if m.inFlight {
		m.inFlight = false
		o.inFlight--
	}
}

// Disconnected makes everything unsent again: no answer will come.
func (o *Outbox) Disconnected() {
	for _, m := range o.byID {
		o.landed(m)
		m.notBefore = time.Time{}
	}
}

// Saved handles msg.ack, and an entry of the log about an own message. It
// returns the message if this is the first time.
func (o *Outbox) Saved(id string, savedAtMS int64) *Outgoing {
	m := o.byID[id]
	if m == nil {
		if before, ok := o.saved[id]; ok && before != savedAtMS {
			o.complain("message %s was saved at %d and at %d", id, before, savedAtMS)
		}
		return nil
	}
	// Earlier messages can still wait here if their answers were lost. They are
	// sent again and get the first answer.
	c := o.chains[m.Chat]
	c.waiting = slices.DeleteFunc(c.waiting, func(x *Outgoing) bool { return x == m })
	o.saved[id], m.SavedAtMS = savedAtMS, savedAtMS
	o.finish(m)
	return m
}

func (o *Outbox) finish(m *Outgoing) {
	o.landed(m)
	delete(o.byID, m.ID)
	close(m.done)
}

// Rejected handles msg.reject.
func (o *Outbox) Rejected(id, reason, lastID string, now time.Time) {
	m := o.byID[id]
	if m == nil {
		return
	}
	o.answers[reason]++
	if reason == "prev_missing" {
		o.repoint(m, lastID, now)
		return
	}
	o.drop(m, reason)
}

// drop takes a message out of the chain: the next one now follows the one
// before it.
func (o *Outbox) drop(m *Outgoing, reason string) {
	c := o.chains[m.Chat]
	i := slices.Index(c.waiting, m)
	if i+1 < len(c.waiting) {
		c.waiting[i+1].prev = m.prev
	} else {
		c.last = m.prev
	}
	c.waiting = slices.Delete(c.waiting, i, i+1)
	m.Refused = reason
	o.finish(m)
}

func (o *Outbox) repoint(m *Outgoing, lastID string, now time.Time) {
	o.landed(m)
	c := o.chains[m.Chat]
	if c.waiting[0] != m {
		return // it goes again after those before it
	}
	if _, ok := o.saved[m.prev]; ok && lastID != m.prev {
		o.complain("message %s was confirmed, but the server names %q as the last one", m.prev, lastID)
	}
	if m.repoints++; m.repoints > maxRepoints {
		o.drop(m, "prev_missing")
		return
	}
	if lastID == m.prev {
		m.notBefore = now.Add(retryWait(m.Tries)) // saved a moment ago
	}
	m.prev = lastID
}

// Failed handles an error frame for a message.
func (o *Outbox) Failed(id, code string, retry bool, after time.Duration, now time.Time) {
	m := o.byID[id]
	if m == nil {
		return
	}
	o.answers[code]++
	if !retry {
		o.drop(m, code)
		return
	}
	o.landed(m)
	m.notBefore = now.Add(max(after, retryWait(m.Tries)))
}

// Contradictions is how often an answer of the server did not fit to an earlier
// one.
func (o *Outbox) Contradictions() int { return len(o.complaints) }

// Waiting is how many messages have no final answer.
func (o *Outbox) Waiting() int { return len(o.byID) }

// Confirmed is what the server has saved in a chat, in the order of writing.
func (o *Outbox) Confirmed(chat Chat) []string {
	c := o.chains[chat]
	if c == nil {
		return nil
	}
	var ids []string
	for _, id := range c.written {
		if _, ok := o.saved[id]; ok {
			ids = append(ids, id)
		}
	}
	return ids
}
