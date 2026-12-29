package userlog

import (
	"errors"
	"testing"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
)

// Without the fix a website starts at the end of the log, as it always did, also
// when numbers are set aside for ticks.
func TestAWebsiteStartsAtTheEndOfTheLog(t *testing.T) {
	t.Parallel()
	for name, split := range map[string]Split{"today": {}, "split": {Read: true, Receipts: true, Tasks: true, Progress: true}} {
		t.Run(name, func(t *testing.T) {
			u := newUser(t, bob)
			u.s.limits.Split = split
			u.register(bobPhone, phone, "")
			u.sendNew(alice, "")
			last := u.s.LastSeq()
			u.register(bobWeb, web, "")
			if got := u.s.Device(must(ParseID[DeviceID](bobWeb))).AckedSeq; got != last || last == 0 {
				t.Errorf("starts at %d, want %d", got, last)
			}
		})
	}
}

// A group message names the one that its sender sent before it to the same group,
// from any device.
func TestAGroupMessageNamesTheOneBefore(t *testing.T) {
	t.Parallel()
	const other = "99999999-0000-4000-8000-000000000002"
	for name, fix := range map[string]bool{"fix off": false, "fix on": true} {
		t.Run(name, func(t *testing.T) {
			u := newUser(t, alice).with(Fixes{CopyOrder: fix})
			u.register(alicePhone, phone, "")
			u.register(aliceWeb, web, "")
			newest, prev, before := map[string]string{}, map[string]string{}, 0
			step := func(group, device string, c *chatv1.Content) {
				t.Helper()
				r := toTeam(newID(), prev[group+device], c)
				r.Chat, r.SendRequest.Chat, r.Sender.DeviceId = Group(group), Group(group), device
				want(t, u.send(r), saved)
				var got *chatv1.CopyTask
				for _, task := range u.s.Tasks()[before:] {
					if task.GetCopy() != nil {
						got = task.GetCopy()
					}
				}
				before = len(u.s.Tasks())
				if after := newest[group]; got == nil || fix && got.AfterMessageId != after || !fix && got.AfterMessageId != "" {
					t.Errorf("the copy task is %v, want it after %q", got, after)
				}
				newest[group], prev[group+device] = r.MessageId, r.MessageId
			}
			step(team, alicePhone, text("1"))
			step(team, alicePhone, text("2"))
			step(team, aliceWeb, text("3")) // after one of the phone
			step(other, aliceWeb, text("4"))
			step(team, alicePhone, text("5")) // after one of the website
			step(team, alicePhone, edit(newest[team]))
			step(team, alicePhone, text("6")) // an edit counts too
			step(other, alicePhone, text("7"))
			// The rows of a removed device still count.
			_ = u.do(func(b *Batch) error { u.s.setDevice(b, aliceWeb, removed); return nil })
			before = len(u.s.Tasks())
			step(other, alicePhone, text("8"))
		})
	}
}

// A direct message names the one that the same device sent before to the same
// person: its copy goes to the sender's other devices.
func TestADirectMessageNamesTheOneBefore(t *testing.T) {
	t.Parallel()
	for name, fix := range map[string]bool{"fix off": false, "fix on": true} {
		t.Run(name, func(t *testing.T) {
			u := newUser(t, bob).with(Fixes{CopyOrder: fix})
			u.register(bobPhone, phone, "")
			prev := map[string]string{}
			for _, device := range []string{alicePhone, alicePhone, aliceWeb, alicePhone, aliceWeb} {
				r := fromAlice(newID(), prev[device], text("x"))
				r.Sender.DeviceId = device
				want(t, u.send(r), saved)
				var got *chatv1.CopyTask
				for _, task := range u.s.Tasks() {
					if task.GetCopy() != nil {
						got = task.GetCopy()
					}
				}
				if after := prev[device]; fix && got.AfterMessageId != after || !fix && got.AfterMessageId != "" {
					t.Errorf("the copy task is %v, want it after %q", got, after)
				}
				prev[device] = r.MessageId
			}
		})
	}
}

func TestCheckOrder(t *testing.T) {
	t.Parallel()
	u := newUser(t, bob)
	u.register(bobPhone, phone, "")
	first, second, third := newID(), newID(), newID()
	from := func(sender, device, id, after string) error {
		m := &chatv1.Message{MessageId: id, SenderId: sender, SenderDeviceId: device, Chat: Group(team), Content: text("x"), SavedAtMs: 1}
		e := &chatv1.LogEntry{EntryId: id, Body: &chatv1.LogEntry_Message{Message: m}}
		return u.do(func(b *Batch) error {
			if err := u.s.CheckOrder(b, e, after); err != nil {
				return err
			}
			return u.s.PlanAppend(b, e, nil)
		})
	}
	add := func(id, after string) error { return from(alice, alicePhone, id, after) }
	for _, step := range []struct {
		name, id, after string
		want            error
		entries         int
	}{
		{"too early", second, first, ErrOutOfOrder, 0},
		{"nothing before it", first, "", nil, 1},
		{"the next", second, first, nil, 2},
		{"a repeat", first, newID(), nil, 2},
		{"too early again", third, newID(), ErrOutOfOrder, 2},
		{"without the check", third, "", nil, 3},
	} {
		if err := add(step.id, step.after); !errors.Is(err, step.want) || len(u.entries()) != step.entries {
			t.Errorf("%s: error %v and %d entries, want %v and %d", step.name, err, len(u.entries()), step.want, step.entries)
		}
	}
	// Bob's own message, from his phone. With one device nobody needs it.
	own := newID()
	if err := from(bob, bobPhone, own, newID()); err != nil || len(u.entries()) != 3 {
		t.Errorf("an own message without another device: %v and %d entries", err, len(u.entries()))
	}
	u.register(bobWeb, web, "")
	if err := from(bob, bobPhone, own, newID()); !errors.Is(err, ErrOutOfOrder) {
		t.Errorf("an own message that is too early for the website: %v", err)
	}
	if err := errors.Join(from(bob, bobPhone, own, ""), from(bob, bobPhone, newID(), own)); err != nil || len(u.entries()) != 5 {
		t.Errorf("own messages in order: %v and %d entries", err, len(u.entries()))
	}
	// A log that is deleted takes everything, and keeps nothing.
	if err := u.do(u.s.PlanDeleteAccount); err != nil {
		t.Fatal(err)
	}
	if err := add(newID(), newID()); err != nil {
		t.Errorf("a deleted account: %v", err)
	}
}
