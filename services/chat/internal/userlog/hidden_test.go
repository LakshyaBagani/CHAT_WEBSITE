package userlog

import (
	"flag"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ticktest"
)

// text1 is a message with ticks from Alice to Bob.
type text1 struct {
	at        *commonv1.Position
	seq       int64 // in Bob's log; 0: he had blocked her
	got, read bool  // by Bob
}

// story is a chat from Alice to Bob, with what her apps show.
type story struct {
	*user
	texts    []*text1
	prev     map[string]string // the last message of each device
	highest  int64             // seq
	new, old [2]ticktest.Shown // the ticks for delivered and read, in a new and in an old app
	receipts []*chatv1.Receipt
	known    map[string]bool // tasks
	offline  bool            // Alice's receipts are lost: she is away for more than 30 days
}

func newStory(t *testing.T, f Fixes, split Split) *story {
	u := newUser(t, bob).with(f)
	u.s.limits.Split = split
	u.register(bobPhone, phone, "")
	u.register(bobWeb, web, "")
	return &story{user: u, prev: map[string]string{}, known: map[string]bool{}}
}

func (s *story) write(device string, c *chatv1.Content, hidden bool) {
	s.t.Helper()
	s.now = s.now.Add(time.Millisecond)
	r := fromAlice(newID(), s.prev[device], c)
	r.Sender.DeviceId, r.Hidden = device, hidden
	resp := s.send(r)
	want(s.t, resp, saved)
	s.prev[device] = r.MessageId
	m := &text1{at: &commonv1.Position{SavedAtMs: resp.SavedAtMs, MessageId: r.MessageId}}
	for _, row := range s.last.Puts {
		if row.Kind == KindMessage {
			m.seq = row.Body.(*chatv1.LogEntry).Seq
			s.highest = m.seq
		}
	}
	if hidden != (m.seq == 0) {
		s.t.Fatalf("hidden: %v, but the seq is %d", hidden, m.seq)
	}
	if ticked(c) {
		s.texts = append(s.texts, m)
	}
	s.collect()
}

// confirm is an ack of one of Bob's devices.
func (s *story) confirm(device string, seq int64) {
	s.ack(device, seq)
	for _, m := range s.texts {
		m.got = m.got || m.seq > 0 && m.seq <= seq
	}
	s.collect()
}

// open lets Bob read everything that he has.
func (s *story) open() {
	var last *text1
	for _, m := range s.texts {
		if m.got {
			m.read, last = true, m
		}
	}
	if last == nil {
		return
	}
	if err := s.do(func(b *Batch) error {
		return s.s.PlanRead(b, Read{Device: bobPhone, Chat: Direct(alice), UpTo: []*chatv1.ReadUpTo{{SenderId: alice, UpTo: last.at}}})
	}); err != nil {
		s.t.Fatal(err)
	}
	s.collect()
}

// collect gives new receipts to Alice's apps.
func (s *story) collect() {
	for _, task := range s.s.Tasks() {
		if task.GetReceipts() == nil || s.known[task.Key] {
			continue
		}
		s.known[task.Key] = true
		for _, r := range task.GetReceipts().Receipts {
			s.receipts = append(s.receipts, r)
			if i := int(r.Kind) - 1; !s.offline {
				s.new[i], s.old[i] = s.new[i].Take(r), s.old[i].TakeOld(r)
			}
		}
	}
}

// restart loads the log again, as a new master does.
func (s *story) restart() {
	b := s.s.Snapshot(s.now)
	l := Loaded{Devices: map[string]*chatv1.DeviceRow{}, Hidden: map[string]*chatv1.HiddenRow{}, Tasks: map[string]*chatv1.TaskRow{}, MessagesFrom: b.DeleteMessagesUpTo}
	for _, r := range b.Puts {
		body := proto.Clone(r.Body)
		switch body := body.(type) {
		case *chatv1.DeviceRow:
			l.Devices[r.Sort] = body
		case *chatv1.HiddenRow:
			l.Hidden[r.Sort] = body
		case *chatv1.TaskRow:
			l.Tasks[r.Sort] = body
		case *chatv1.LogEntry:
			l.Messages = append(l.Messages, Message{Entry: body, TTL: messageTTL})
		}
	}
	s.s = NewState(s.s.owner, s.s.limits, b.Static, l, s.now)
}

// ticks draws what an app shows for each message: 1, or 2 for delivered, or 3 for
// read.
func ticks(texts []*text1, app [2]ticktest.Shown) string {
	var b strings.Builder
	for _, m := range texts {
		switch {
		case app[1].Has(m.at):
			b.WriteByte('3')
		case app[0].Has(m.at):
			b.WriteByte('2')
		default:
			b.WriteByte('1')
		}
	}
	return b.String()
}

func (s *story) truth() string {
	var b strings.Builder
	for _, m := range s.texts {
		switch {
		case m.read:
			b.WriteByte('3')
		case m.got:
			b.WriteByte('2')
		default:
			b.WriteByte('1')
		}
	}
	return b.String()
}

// play does what the letters say.
//
//	a A  Alice writes from her phone, from her website
//	h H  the same while Bob has blocked her
//	e E  she edits a message, and the same while blocked
//	r R  she reacts to a message, and the same while blocked
//	. ,  Bob's phone, or his website, confirms everything
//	o    Bob opens the chat
//	( )  Alice is away for so long that the receipts of this time are lost
//	!    a new master loads the log
func (s *story) play(script string) {
	s.t.Helper()
	for _, c := range script {
		switch c {
		case 'a', 'h':
			s.write(alicePhone, text("x"), c == 'h')
		case 'A', 'H':
			s.write(aliceWeb, text("x"), c == 'H')
		case 'e', 'E':
			first := s.texts[0] // an edit of a message that he never gets is hidden too
			s.write(alicePhone, edit(first.at.MessageId), c == 'E' || first.seq == 0)
		case 'r', 'R':
			s.write(alicePhone, react(newID()), c == 'R')
		case '.':
			s.confirm(bobPhone, s.highest)
		case ',':
			s.confirm(bobWeb, s.highest)
		case 'o':
			s.open()
		case '(', ')':
			s.offline = c == '('
		case '!':
			s.restart()
		default:
			s.t.Fatalf("letter %q", c)
		}
	}
}

var splits = map[string]Split{"today": {}, "split": {Read: true, Receipts: true, Tasks: true, Progress: true}}

// What Alice sees after Bob had blocked her for a while.
func TestTicksOfABlockedSender(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ name, script, new, old string }{
		{"never blocked", "aa.", "22", "22"},
		{"blocked", "a.hh", "211", "211"},
		{"unblocked, and a new message waits", "a.ha", "211", "211"},
		{"unblocked, and a new message came", "a.ha.", "212", "222"},
		{"read", "a.ha.o", "313", "333"},
		{"read later", "a.o" + "ha.", "312", "322"},
		{"blocked before the first message", "hha.", "112", "222"},
		{"a message from before still waits", "aha.", "212", "222"},
		{"it comes while she is blocked", "ah.", "21", "21"},
		{"blocked again", "a.ha.ha.", "21212", "22222"},
		{"blocked again, and all comes at once", "ahahha.o", "313113", "333333"},
		{"from the phone and the website", "A.hHhAaH.", "21112" + "21", "22222" + "21"},
		{"the website of Bob is first", "a,ha,", "212", "222"},
		{"edits and reactions do not end it", "a.hrheha.", "21112", "22222"},
		{"hidden edits and reactions do not begin it", "a.ERa.", "22", "22"},
		{"she missed the receipt from before", "(a.)ha.", "212", "222"},
		{"she missed all", "(a.ha.o)", "111", "111"},
		{"the next receipt repairs what she missed", "(a.ha.ha.)a.", "212122", "222222"},
		{"and the next one that says read", "(a.ha.oh)a.o", "31313", "33333"},
		{"a new master in between", "a.h!h!a!.!o", "3113", "3333"},
	} {
		for name, split := range splits {
			t.Run(name+"/"+c.name, func(t *testing.T) {
				t.Parallel()
				s := newStory(t, Fixes{BlockedTicks: true}, split)
				s.play(c.script)
				if got := ticks(s.texts, s.new); got != c.new {
					t.Errorf("a new app shows %s, want %s; true is %s", got, c.new, s.truth())
				}
				if got := ticks(s.texts, s.old); got != c.old {
					t.Errorf("an old app shows %s, want %s", got, c.old)
				}
				// Without the fix, the receipts are the same but for the exceptions.
				before := newStory(t, Fixes{}, split)
				before.play(c.script)
				if len(before.receipts) != len(s.receipts) {
					t.Fatalf("%d receipts, and %d without the fix", len(s.receipts), len(before.receipts))
				}
				for i, r := range before.receipts {
					if now := s.receipts[i]; len(r.Except) > 0 || r.UpTo.SavedAtMs != now.UpTo.SavedAtMs || r.Kind != now.Kind {
						t.Errorf("receipt %d is %v, and without the fix %v", i, now, r)
					}
				}
				if got := ticks(before.texts, before.new); got != c.old {
					t.Errorf("without the fix an app shows %s, want %s", got, c.old)
				}
				for key := range before.rows {
					if key.Kind == KindHidden {
						t.Error("a row that no old server knows, although the fix is off")
					}
				}
			})
		}
	}
}

// Only so many ranges are kept. A tick that was there stays, and none is false.
func TestBobBlocksAliceAgainAndAgain(t *testing.T) {
	t.Parallel()
	const times = maxHidden + 4
	s := newStory(t, Fixes{BlockedTicks: true}, Split{})
	s.play(strings.Repeat("a.oh", times) + "a.o")
	s.compare("everything came", true)
	if n := len(s.s.hidden[alice].Ranges); n != maxHidden {
		t.Errorf("%d ranges", n)
	}
	// Who missed all receipts gets no tick for messages in between the oldest ranges.
	s = newStory(t, Fixes{BlockedTicks: true}, Split{})
	s.play("(" + strings.Repeat("a.oh", times) + ")a.o")
	s.compare("only the last receipt came", false)
	if got, want := ticks(s.texts, s.new), "31"+strings.Repeat("11", times-maxHidden)+strings.Repeat("31", maxHidden-1)+"3"; got != want {
		t.Errorf("shown %s, want %s", got, want)
	}
}

var stories = flag.Int("stories", 300, "random chats and households")

// In a random chat no tick is ever false, and at the end none is missing.
func TestRandomChatsOfABlockedSender(t *testing.T) {
	t.Parallel()
	long, repaired, most := 0, 0, 0
	for seed := range uint64(*stories) {
		rnd := rand.New(rand.NewPCG(seed, 1))
		s := newStory(t, Fixes{BlockedTicks: true}, splits[[]string{"today", "split"}[seed%2]])
		blocked, away := false, false
		missed := false // a receipt was lost
		var script strings.Builder
		do := func(c byte) {
			script.WriteByte(c)
			s.play(string(c))
		}
		steps := 5 + rnd.IntN(120)
		for range steps {
			n := len(s.receipts)
			switch r := rnd.IntN(100); {
			case r < 12:
				blocked = !blocked
			case r < 55:
				do("aAhH"[rnd.IntN(2)+2*btoi(blocked)])
			case r < 62 && len(s.texts) > 0:
				do("erER"[rnd.IntN(2)+2*btoi(blocked)])
			case r < 75:
				do(".,"[rnd.IntN(2)])
			case r < 80: // a part of what is there
				s.confirm(bobPhone, rnd.Int64N(s.highest+1))
			case r < 90:
				do('o')
			case r < 94:
				do("()"[btoi(away)])
				away = !away
			case r < 97:
				do('!')
			}
			missed = missed || away && len(s.receipts) > n
			s.compare(script.String(), !missed)
		}
		if away {
			do(')')
		}
		do('a')
		do('.')
		do('o')
		repaired += btoi(missed)
		s.compare(script.String(), true)
		row := s.s.hidden[alice]
		most = max(most, len(row.GetRanges()))
		if n := len(row.GetRanges()); n > maxHidden {
			t.Errorf("%d ranges", n)
		} else if n == maxHidden {
			long++
		}
		if t.Failed() {
			t.Fatalf("seed %d", seed)
		}
	}
	t.Logf("%d chats, %d of them with receipts that were lost; up to %d ranges", *stories, repaired, most)
}

// compare checks a new app. It never shows too much, and not too little if it has
// got every receipt, or the last one.
func (s *story) compare(script string, complete bool) {
	s.t.Helper()
	got, truth := ticks(s.texts, s.new), s.truth()
	for i := range truth {
		if got[i] > truth[i] || complete && got[i] < truth[i] {
			s.t.Errorf("after %s an app shows %s, but true is %s", script, got, truth)
			return
		}
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}
