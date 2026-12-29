package simulation

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ticktest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// gaps are long absences. After them the sender's phone shows for each message: 1
// sent, 2 delivered, 3 read. old is what it shows without the fix for expired
// messages.
var gaps = []struct {
	name       string
	play       func(s *scene) []*message
	right, old string
}{
	{"the receiver is away for 31 days, and a message expires", func(s *scene) []*message {
		first := s.write(1)[0]
		time.Sleep(time.Second)
		s.disconnect(s.ravi.phone)
		expires := s.write(1)[0]
		time.Sleep(31 * 24 * time.Hour)
		last := s.write(1)[0]
		s.connect(s.ravi.phone)
		time.Sleep(5 * time.Second)
		s.read(s.ravi.phone, last)
		time.Sleep(5 * time.Second)
		s.wantMessage(s.ravi, expires, false)
		return []*message{first, expires, last}
	}, "313", "333"},
	{"the same in a group", func(s *scene) []*message {
		group := s.group(s.asha.user, s.ravi.user)
		say := func() *message { return s.say(s.asha, userlog.Group(group)) }
		first := say()
		time.Sleep(time.Second)
		s.disconnect(s.ravi.phone)
		expires := say()
		time.Sleep(31 * 24 * time.Hour)
		last := say()
		time.Sleep(time.Second)
		s.connect(s.ravi.phone)
		time.Sleep(5 * time.Second)
		s.read(s.ravi.phone, last)
		time.Sleep(5 * time.Second)
		s.wantMessage(s.ravi, expires, false)
		return []*message{first, expires, last}
	}, "313", "333"},
	{"the sender is away for 31 days, and the tick expires", func(s *scene) []*message {
		s.disconnect(s.ravi.phone)
		first := s.write(1)[0]
		s.disconnect(s.asha.phone)
		s.connect(s.ravi.phone)
		time.Sleep(5 * time.Second)
		s.wantMessage(s.ravi, first, true)
		time.Sleep(31 * 24 * time.Hour)
		s.connect(s.asha.phone)
		time.Sleep(5 * time.Second)
		return []*message{first}
	}, "1", "1"}, // the tick was kept for 30 days, too: not false, but too little
	{"the next message repairs it", func(s *scene) []*message {
		s.disconnect(s.ravi.phone)
		first := s.write(1)[0]
		s.disconnect(s.asha.phone)
		s.connect(s.ravi.phone)
		time.Sleep(31 * 24 * time.Hour)
		s.connect(s.asha.phone)
		time.Sleep(5 * time.Second)
		next := s.write(1)[0]
		time.Sleep(5 * time.Second)
		return []*message{first, next}
	}, "22", "22"},
}

func TestGaps(t *testing.T) {
	t.Parallel()
	for _, s := range settings {
		for _, c := range gaps {
			for _, fixed := range []bool{true, false} {
				want, setting := c.right, s.setting
				if s.Journal && fixed {
					continue // the journal cannot have this fix
				}
				if !fixed {
					want, setting.off = c.old, func(f *userlog.Fixes) { f.ExpiredTicks = false }
				}
				t.Run(fmt.Sprintf("%s/%s/fixed %v", s.name, c.name, fixed), func(t *testing.T) {
					t.Parallel()
					tel()
					synctest.Test(t, func(t *testing.T) {
						w := newWorld(t, 7, setting, 1<<30)
						w.heal()
						quick := delay{20 * time.Millisecond, 40 * time.Millisecond}
						sc := &scene{world: w, asha: w.person(true, false, quick), ravi: w.person(true, false, quick)}
						time.Sleep(time.Second)
						list := c.play(sc)
						if shown := sc.shows(list); shown != want {
							t.Errorf("shown %s, want %s", shown, want)
						}
						w.end()
					})
				})
			}
		}
	}
}

// shows is what the phone of Asha shows for messages to Ravi.
func (s *scene) shows(list []*message) (shown string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range list {
		chat := s.ravi.user
		if s.groups[m.chat] != nil {
			chat = m.chat
		}
		arrived := s.asha.phone.ticks[tick{chat, s.ravi.user, delivered}]
		switch {
		case ticktest.Read(arrived, s.asha.phone.ticks[tick{chat, s.ravi.user, wasRead}], m.at):
			shown += "3"
		case arrived.Has(m.at):
			shown += "2"
		default:
			shown += "1"
		}
	}
	return shown
}
