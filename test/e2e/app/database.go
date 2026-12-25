package app

import (
	"fmt"
	"maps"
	"slices"
	"time"
)

const (
	holdFor       = 10 * time.Second // for a message whose previous one is missing
	maxBatch      = 256
	maxComplaints = 20
)

// Message is a message as the app shows it.
type Message struct {
	ID, Sender, SenderDevice string
	Chat                     Chat
	SavedAtMS                int64
	Content                  Content
	Edited                   bool
	Deleted, ByAdmin         bool
	Reactions                map[string]string // user to emoji

	editedBy Position // the edit that is shown
	reacted  map[string]Position
}

// Position is the place of the message in its chat.
func (m *Message) Position() Position { return Position{m.SavedAtMS, m.ID} }

type tickKey struct {
	chat       Chat
	from, kind string
}

type held struct {
	message *LogMessage
	until   time.Time
}

type own struct {
	id        string
	savedAtMS int64
}

// Database is what the app has on the device: messages, ticks and its place in
// the log. It follows "Rules for the app when receiving" of the contract and
// notes everything that the server must never do as a complaint. It is not safe
// for concurrent use.
type Database struct {
	user string

	savedSeq int64
	entries  map[string]int64  // entry id to seq
	known    map[string]string // every message id, also of edits and reactions, to its entry id
	messages map[string]*Message
	waiting  map[string][]*LogMessage // changes whose target is missing
	held     []held

	ticks    map[tickKey]Position
	reads    []ReadSync
	cleared  []ChatDeleted
	groups   []GroupEvent
	missed   []MissedCall
	settings map[Chat]int64
	account  map[string]int // area to how often

	repeated   int // entries that came again
	twice      int // of those, ticks that are in the log twice
	complaints []string
}

// NewDatabase makes an empty database for a user's device.
func NewDatabase(user string) *Database {
	return &Database{
		user: user, entries: map[string]int64{}, known: map[string]string{}, messages: map[string]*Message{},
		waiting: map[string][]*LogMessage{}, ticks: map[tickKey]Position{}, settings: map[Chat]int64{}, account: map[string]int{},
	}
}

func (db *Database) complain(format string, args ...any) {
	if len(db.complaints) < maxComplaints {
		db.complaints = append(db.complaints, fmt.Sprintf(format, args...))
	}
}

// Save stores a batch. It returns the messages that this device sent itself, for
// which an entry counts like an answer.
func (db *Database) Save(batch []Entry, now time.Time) (sent []own) {
	if len(batch) > maxBatch {
		db.complain("a batch has %d entries", len(batch))
	}
	last := int64(0)
	for i := range batch {
		e := &batch[i]
		if e.Seq <= last {
			db.complain("seq %d comes after %d in one batch", e.Seq, last)
		}
		last = e.Seq
		if seq, ok := db.entries[e.EntryID]; ok {
			db.repeated++ // the contract tells the app to ignore it
			switch {
			case seq == e.Seq: // sent again, because the ack was lost
			case e.Receipts != nil:
				// Allowed: a tick can be saved twice after a crash (LLD
				// section 15), and an equal position changes nothing.
				db.twice++
			default:
				db.complain("entry %s is in the log twice: %d and %d", e.EntryID, seq, e.Seq)
			}
			continue
		}
		if e.Seq <= db.savedSeq {
			db.complain("entry %s is new but has seq %d, and %d was confirmed", e.EntryID, e.Seq, db.savedSeq)
		}
		db.entries[e.EntryID] = e.Seq
		if m := e.Message; m != nil && e.Own {
			sent = append(sent, own{m.MessageID, m.SavedAtMS})
		} else {
			db.store(e, now)
		}
	}
	db.savedSeq = max(db.savedSeq, last)
	return sent
}

func (db *Database) store(e *Entry, now time.Time) {
	switch {
	case e.Message != nil:
		m := e.Message
		if m.Content == nil {
			db.complain("message %s has no content", m.MessageID)
			return
		}
		if first, ok := db.known[m.MessageID]; ok {
			db.complain("message %s was delivered twice, as entries %s and %s", m.MessageID, first, e.EntryID)
			return
		}
		if m.PrevID != nil && *m.PrevID != "" {
			if _, ok := db.known[*m.PrevID]; !ok {
				db.held = append(db.held, held{m, now.Add(holdFor)})
				return
			}
		}
		db.show(m)
	case e.Receipts != nil:
		for _, r := range e.Receipts {
			key := tickKey{r.Chat, r.FromUserID, r.Kind}
			if r.UpTo.Compare(db.ticks[key]) > 0 {
				db.ticks[key] = r.UpTo
			}
		}
	case e.ReadSync != nil:
		db.reads = append(db.reads, *e.ReadSync)
	case e.ChatDeleted != nil:
		db.clear(*e.ChatDeleted)
	case e.GroupEvent != nil:
		db.groups = append(db.groups, *e.GroupEvent)
	case e.AccountChanged != nil:
		db.account[e.AccountChanged.Area]++
	case e.MissedCall != nil:
		db.missed = append(db.missed, *e.MissedCall)
	case e.ChatSettings != nil:
		db.settings[e.ChatSettings.Chat] = e.ChatSettings.MutedUntilMS
	}
}

func (db *Database) clear(c ChatDeleted) {
	db.cleared = append(db.cleared, c)
	maps.DeleteFunc(db.messages, func(_ string, m *Message) bool { return m.Chat == c.Chat && m.SavedAtMS <= c.UpToMS })
}

// show puts a message into its chat, and then those that waited for it.
func (db *Database) show(m *LogMessage) {
	db.known[m.MessageID] = m.MessageID
	c := m.Content
	switch target := targetOf(c); {
	case target == "":
		shown := &Message{
			ID: m.MessageID, Sender: m.SenderID, SenderDevice: m.SenderDeviceID, Chat: m.Chat, SavedAtMS: m.SavedAtMS,
			Content: *c, Reactions: map[string]string{}, reacted: map[string]Position{},
		}
		db.messages[m.MessageID] = shown
		for _, change := range db.waiting[m.MessageID] {
			db.change(shown, change)
		}
		delete(db.waiting, m.MessageID)
	case db.messages[target] != nil:
		db.change(db.messages[target], m)
	default:
		db.waiting[target] = append(db.waiting[target], m)
	}
	for i := 0; i < len(db.held); i++ {
		if next := db.held[i].message; *next.PrevID == m.MessageID {
			db.held = slices.Delete(db.held, i, i+1)
			db.show(next) // changes db.held, but only one message follows another
			return
		}
	}
}

// Release shows the messages that have waited long enough.
func (db *Database) Release(now time.Time) {
	for {
		i := slices.IndexFunc(db.held, func(h held) bool { return !now.Before(h.until) })
		if i < 0 {
			return
		}
		m := db.held[i].message
		db.held = slices.Delete(db.held, i, i+1)
		db.show(m)
	}
}

func targetOf(c *Content) string {
	switch {
	case c.Edit != nil:
		return c.Edit.TargetID
	case c.Delete != nil:
		return c.Delete.TargetID
	case c.Reaction != nil:
		return c.Reaction.TargetID
	}
	return ""
}

func (db *Database) change(m *Message, by *LogMessage) {
	switch c, at := by.Content, by.position(); {
	case c.Delete != nil:
		m.Deleted, m.ByAdmin = true, c.Delete.ByAdmin
		m.Content = Content{}
	case c.Edit != nil:
		if !m.Deleted && at.Compare(m.editedBy) > 0 {
			m.editedBy, m.Edited = at, true
			m.Content.Text = &Text{c.Edit.Text}
		}
	case c.Reaction != nil:
		if at.Compare(m.reacted[by.SenderID]) <= 0 {
			return
		}
		m.reacted[by.SenderID] = at
		if c.Reaction.Emoji == "" {
			delete(m.Reactions, by.SenderID)
		} else {
			m.Reactions[by.SenderID] = c.Reaction.Emoji
		}
	}
}

// Confirmed stores a message that this device has sent and the server has saved.
func (db *Database) Confirmed(device string, o *Outgoing, savedAtMS int64) {
	if _, ok := db.known[o.ID]; ok {
		return
	}
	content := o.Content
	db.show(&LogMessage{MessageID: o.ID, Chat: o.Chat, SenderID: db.user, SenderDeviceID: device, SavedAtMS: savedAtMS, Content: &content})
}

// Timeline is a chat as the app shows it.
func (db *Database) Timeline(chat Chat) []Message {
	var list []Message
	for _, m := range db.messages {
		if m.Chat == chat {
			shown := *m
			shown.Reactions = maps.Clone(m.Reactions)
			list = append(list, shown)
		}
	}
	slices.SortFunc(list, func(a, b Message) int { return a.Position().Compare(b.Position()) })
	return list
}
