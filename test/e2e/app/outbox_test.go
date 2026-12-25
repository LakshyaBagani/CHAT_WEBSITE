package app

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

var start = time.UnixMilli(1_766_650_000_000)

func ids(list []*Outgoing) []string {
	names := []string{}
	for _, m := range list {
		names = append(names, m.ID)
	}
	return names
}

func wantIDs(t *testing.T, what string, got []*Outgoing, want ...string) {
	t.Helper()
	if !slices.Equal(ids(got), want) {
		t.Fatalf("%s: got %v, want %v", what, ids(got), want)
	}
}

func fill(o *Outbox, chat Chat, names ...string) {
	for _, name := range names {
		o.Add(name, chat, Say(name))
	}
}

func TestAtMostSixteenMessagesWait(t *testing.T) {
	o := NewOutbox()
	for i := range 20 {
		fill(o, Direct("bob"), fmt.Sprint(i))
	}
	if n := len(o.Next(start)); n != maxInFlight {
		t.Fatalf("%d messages were sent at once, want %d", n, maxInFlight)
	}
	o.Saved("0", 1)
	wantIDs(t, "after one answer", o.Next(start), "16")
}

func TestNoAnswerSendsTheSameMessageAgain(t *testing.T) {
	o := NewOutbox()
	fill(o, Direct("bob"), "a")
	wantIDs(t, "first", o.Next(start), "a")
	wantIDs(t, "just before 10 s", o.Next(start.Add(answerWait-time.Millisecond)))
	wantIDs(t, "at 10 s it starts to wait", o.Next(start.Add(answerWait)))
	wantIDs(t, "after the wait", o.Next(start.Add(answerWait+firstRetry)), "a")
}

func TestLaterMessagesFollowAFailedOne(t *testing.T) {
	o := NewOutbox()
	fill(o, Direct("bob"), "a", "b", "c")
	wantIDs(t, "all", o.Next(start), "a", "b", "c")
	o.Failed("a", "unavailable", true, 0, start)
	o.Rejected("b", "prev_missing", "", start)
	o.Rejected("c", "prev_missing", "", start)
	wantIDs(t, "nothing goes before a", o.Next(start))
	wantIDs(t, "again, in order", o.Next(start.Add(firstRetry)), "a", "b", "c")
	if len(o.complaints) > 0 {
		t.Error(o.complaints)
	}
}

func TestRefusedMessageLeavesTheChain(t *testing.T) {
	o := NewOutbox()
	fill(o, Direct("bob"), "a", "b", "c")
	o.Next(start)
	o.Saved("a", 1)
	o.Rejected("b", "too_late", "", start)
	o.Rejected("c", "prev_missing", "a", start)
	next := o.Next(start.Add(maxRetryWait))
	wantIDs(t, "the rest", next, "c")
	if next[0].prev != "a" {
		t.Errorf("c follows %q, want a", next[0].prev)
	}
	o.Saved("c", 2)
	if got := o.Confirmed(Direct("bob")); !slices.Equal(got, []string{"a", "c"}) {
		t.Errorf("confirmed %v", got)
	}
}

func TestForgottenMessageIsAComplaint(t *testing.T) {
	o := NewOutbox()
	fill(o, Direct("bob"), "a", "b")
	o.Next(start)
	o.Saved("a", 1)
	o.Rejected("b", "prev_missing", "", start)
	if len(o.complaints) != 1 {
		t.Errorf("complaints: %v", o.complaints)
	}
}

// A server that follows the contract, behind a connection that loses answers
// and breaks: every message is saved once and in order.
func TestOutboxWithABadConnection(t *testing.T) {
	for seed := range uint64(200) {
		random := rand.New(rand.NewPCG(seed, 1))
		o, now := NewOutbox(), start
		var saved []string
		last, times := "", map[string]int64{}
		for i := range 40 {
			fill(o, Direct("bob"), fmt.Sprint(i))
		}
		for step := 0; o.Waiting() > 0; step++ {
			if step > 100_000 {
				t.Fatalf("seed %d: %d messages are left", seed, o.Waiting())
			}
			now = now.Add(time.Duration(random.IntN(500)) * time.Millisecond)
			for _, m := range o.Next(now) {
				lost := random.IntN(10) == 0
				switch {
				case random.IntN(10) == 0:
					o.Failed(m.ID, "unavailable", true, 0, now)
				case times[m.ID] != 0 && !lost:
					o.Saved(m.ID, times[m.ID])
				case times[m.ID] != 0:
				case m.prev != last && !lost:
					o.Rejected(m.ID, "prev_missing", last, now)
				case m.prev != last:
				default:
					saved, last = append(saved, m.ID), m.ID
					times[m.ID] = int64(len(saved))
					if !lost {
						o.Saved(m.ID, times[m.ID])
					}
				}
			}
			if random.IntN(20) == 0 {
				o.Disconnected()
			}
		}
		if got := o.Confirmed(Direct("bob")); !slices.Equal(got, saved) || len(got) != 40 {
			t.Fatalf("seed %d: saved %v, confirmed %v", seed, saved, got)
		}
		if len(o.complaints) > 0 || o.inFlight != 0 {
			t.Fatalf("seed %d: complaints %v, %d in flight", seed, o.complaints, o.inFlight)
		}
	}
}
