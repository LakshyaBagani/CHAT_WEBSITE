//go:build integration

package integration

import (
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// TestHistoryOnServers is the history of 30 days with real servers, as far as a test
// without a clock of its own can see it: all devices confirm everything, all Chat
// servers are killed, and a phone that was never there gets all of it, in order and
// over several pages. It does so again after another restart.
func TestHistoryOnServers(t *testing.T) {
	c := startCluster(t, installation{copies: 3, index: true, settings: []string{"CHAT_KEEP_HISTORY=true"}})
	alice, bob, carol := c.user(t), c.user(t), c.user(t)
	group := c.team(t, alice, bob, carol)
	const each = 700 // more than one page
	var wg sync.WaitGroup
	wg.Go(func() {
		for range each {
			alice.mustSend(direct(bob), text())
		}
	})
	wg.Go(func() {
		for range each / 2 {
			alice.mustSend(group, text())
		}
	})
	wg.Wait()
	private, common := alice.chain(direct(bob)).ids, alice.chain(group).ids
	testkit.Eventually(t, 2*time.Minute, "everything at the first devices", func() bool {
		return slices.Equal(bob.messagesFrom(alice, alice.user), private) && slices.Equal(bob.messagesFrom(alice, group.Id), common) &&
			slices.Equal(carol.messagesFrom(alice, group.Id), common)
	})
	testkit.Eventually(t, time.Minute, "the ticks", func() bool {
		return alice.ticked(bob.user, bob.user, delivered) == private[len(private)-1]
	})
	time.Sleep(5 * time.Second) // so that the confirmations are saved, and whatever they delete is deleted
	for round := range 2 {
		for _, s := range c.servers {
			s.signal(syscall.SIGKILL)
		}
		for _, s := range c.servers {
			_ = s.wait()
			c.start(s)
		}
		c.waitForMasters()
		began := time.Now()
		for _, who := range []struct {
			old  *device
			chat string
		}{{bob, alice.user}, {alice, bob.user}} {
			fresh := c.device(t, who.old.user, phone)
			fresh.connect()
			testkit.Eventually(t, 2*time.Minute, "the history on a new phone", func() bool {
				return len(fresh.messagesFrom(alice, who.chat)) >= len(private) && len(fresh.messagesFrom(alice, group.Id)) >= len(common)
			})
			if !slices.Equal(fresh.messagesFrom(alice, who.chat), private) || !slices.Equal(fresh.messagesFrom(alice, group.Id), common) {
				t.Errorf("round %d: a new phone has the history twice, or in another order", round)
			}
			if err := fresh.healthy(); err != nil {
				t.Error(err)
			}
		}
		stranger := c.user(t)
		if n := len(stranger.messagesFrom(alice, group.Id)); n > 0 {
			t.Errorf("somebody who is not in the group has %d of its messages", n)
		}
		t.Logf("round %d: two new phones have %d and %d messages after %v", round+1, len(private), len(common), time.Since(began).Round(time.Millisecond))
	}
}
