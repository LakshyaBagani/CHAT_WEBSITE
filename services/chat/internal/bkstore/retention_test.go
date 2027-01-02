package bkstore

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const day = 24 * time.Hour

// clock is a time that a test moves.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type owner struct {
	t *testing.T
	*Range
	epoch int64
}

func (o owner) claim(id userlog.UserID) userlog.Static {
	o.t.Helper()
	c, err := o.Claim(o.t.Context(), id, o.epoch, actor.ClaimOptions{})
	if err != nil {
		o.t.Fatal(err)
	}
	return c.Static
}

// save saves the message under the next seq, for 60 days as far as its row says.
func (o owner) save(id userlog.UserID, messageID, text string, accepted time.Time) int64 {
	o.t.Helper()
	static := o.claim(id)
	b := batchOf(static, message(messageID, text, static.LogSeq+1, accepted))
	b.Puts[0].TTL, b.Puts[1].TTL = 60*day, 60*day
	if err := o.Write(o.t.Context(), id, o.epoch, b); err != nil {
		o.t.Fatal(err)
	}
	return b.Static.LogSeq
}

func (o owner) texts(id userlog.UserID) (list []string) {
	o.t.Helper()
	o.claim(id)
	entries, err := o.Messages(o.t.Context(), id, 0, maxSeq, 1000)
	if err != nil {
		o.t.Fatal(err)
	}
	for _, e := range entries {
		list = append(list, e.GetMessage().GetContent().GetText().GetText())
	}
	return list
}

func (o owner) stat() (contents int, live int64, saved int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, n := range o.term.st.live {
		live += n
	}
	return len(o.term.st.contents), live, o.term.logBytes
}

func newOwner(t *testing.T, l Ledgers, epoch int64, o Options) owner {
	return owner{t: t, Range: newRange(t, l, o), epoch: epoch}
}

// TestAMessageStaysForItsRetentionAtMost follows messages over the limit, with a new
// owner, a retry, a copy that comes late, and a checkpoint that moves them.
func TestAMessageStaysForItsRetentionAtMost(t *testing.T) {
	f, c := newFake(1), &clock{now: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
	o := Options{Now: c.Now, Retention: 20 * day, MoveBelow: 1}
	start := c.Now()
	one := newOwner(t, f, 1, o)
	bob, carol, late := userlog.UserID(uuid.New()), userlog.UserID(uuid.New()), userlog.UserID(uuid.New())
	text := strings.Repeat("a", 5000)
	one.save(bob, "m1", text, start)
	one.save(carol, "m1", text, start)
	if n, live, _ := one.stat(); n != 1 || live > 5100 {
		t.Errorf("one message for two people is there %d times, %d bytes", n, live)
	}

	c.add(10 * day)
	if err := one.Checkpoint(t.Context()); err != nil { // copies the content
		t.Fatal(err)
	}
	one.save(late, "m1", text, start) // the copy for somebody else comes late
	two := newOwner(t, f, 2, o)       // and the owner changes
	c.add(10*day - time.Millisecond)
	for name, u := range map[string]userlog.UserID{"bob": bob, "carol": carol, "late": late} {
		if got := two.texts(u); len(got) != 1 || got[0] != text {
			t.Errorf("a millisecond before the end %s has %d messages", name, len(got))
		}
	}
	c.add(time.Millisecond)
	for name, u := range map[string]userlog.UserID{"bob": bob, "carol": carol, "late": late} {
		if got := two.texts(u); len(got) != 0 {
			t.Errorf("after 20 days %s still has %d messages", name, len(got))
		}
	}
	// Its id stays, so that a late retry is known.
	if ids, err := two.IDs(t.Context(), bob, []string{"m1"}); err != nil || ids["m1"] == nil {
		t.Errorf("the id is gone: %v, %v", ids, err)
	}
	// A copy that comes after the end is refused, and is not there afterwards.
	last := userlog.UserID(uuid.New())
	two.save(last, "m1", text, start)
	if got := two.texts(last); len(got) != 0 {
		t.Error("a copy that came after the end is there")
	}
	// Then all of its bytes go.
	if err := two.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := f.bytes(); n > 4000 {
		t.Errorf("%d bytes are left", n)
	}
	// An owner whose clock is wrong does not bring it back.
	c.add(-15 * day)
	three := newOwner(t, f, 3, o)
	if got := three.texts(bob); len(got) != 0 {
		t.Error("the message is back")
	}
}

// TestExpiredPlainEntryIsRefused checks the store's own limit.
func TestExpiredPlainEntryIsRefused(t *testing.T) {
	f, c := newFake(1), &clock{now: time.Now()}
	o := newOwner(t, f, 1, Options{Now: c.Now, Retention: 20 * day})
	id := userlog.UserID(uuid.New())
	o.claim(id)
	e := message("m", "text", 1, c.Now().Add(-20*day))
	if err := o.WritePlain(t.Context(), id, userlog.PlainWrite{Entries: []*chatv1.LogEntry{e}}); !errors.Is(err, actor.ErrExpired) {
		t.Errorf("error %v", err)
	}
	e = message("m", "text", 1, c.Now().Add(-20*day+time.Minute))
	if err := o.WritePlain(t.Context(), id, userlog.PlainWrite{Entries: []*chatv1.LogEntry{e}}); err != nil {
		t.Error(err)
	}
}

// TestLedgersGoWhenNobodyNeedsThem writes and confirms many messages while one
// old message keeps waiting. It must not hold back the disk of the others.
func TestLedgersGoWhenNobodyNeedsThem(t *testing.T) {
	f, c := newFake(1), &clock{now: time.Now()}
	o := newOwner(t, f, 1, Options{Now: c.Now, Retention: 20 * day, Tick: time.Millisecond, RotateBytes: 50_000, CheckpointBytes: 200_000})
	away, busy := userlog.UserID(uuid.New()), userlog.UserID(uuid.New())
	o.save(away, "old", strings.Repeat("o", 1000), c.Now())
	written := 0
	for i := range 1000 {
		text := strings.Repeat("x", 1000)
		seq := o.save(busy, fmt.Sprint("m", i), text, c.Now())
		written += len(text)
		if err := o.WritePlain(t.Context(), busy, userlog.PlainWrite{DeleteMessagesTo: seq}); err != nil {
			t.Fatal(err)
		}
	}
	if err := o.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := o.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := o.texts(away); len(got) != 1 || len(got[0]) != 1000 {
		t.Errorf("the old message is gone: %d", len(got))
	}
	o.mu.Lock()
	if n, rows := len(o.term.st.expiring), o.term.st.rows; int64(n) > 2*rows+1001 {
		t.Errorf("%d times are kept for %d rows", n, rows)
	}
	o.mu.Unlock()
	t.Logf("%d bytes of messages written, %d bytes in ledgers in the end, %d ledgers deleted", written, f.bytes(), len(f.deleted))
	if f.bytes() > 200_000 { // 1,000 id rows stay for 60 days
		t.Errorf("%d bytes are left", f.bytes())
	}
}
