package simulation

import (
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// TestHistoryStaysThirtyDays follows a direct chat and a group over a month. All
// devices confirm all messages on the first day. Then each new phone, linked after
// all masters were replaced, must get everything that is younger than 30 days, in
// order and over many pages, and nothing older. A phone that was away since the
// second day gets what it has missed on day 26.
func TestHistoryStaysThirtyDays(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	for _, m := range []mode{
		{"journal in memory", setting{Split: journal.Split, history: true}},
		{"journal on BookKeeper", setting{Split: journal.Split, history: true, bk: true}},
	} {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			tel()
			synctest.Test(t, func(t *testing.T) {
				w := newWorld(t, 1, m.setting, 0)
				quick := delay{20 * time.Millisecond, 40 * time.Millisecond}
				asha, ravi := w.person(true, false, quick), w.person(true, false, quick)
				group := w.group(asha.user, ravi.user)
				time.Sleep(time.Second)
				chats := []*commonv1.ChatRef{userlog.Direct(ravi.user), userlog.Group(group)}
				say := func(n int) (sent []*message) {
					for i := range n {
						sent = append(sent, w.say(asha, chats[i%2]))
					}
					time.Sleep(time.Minute)
					return sent
				}
				started := time.Now()
				until := func(age time.Duration) { time.Sleep(time.Until(started.Add(age))) }
				// check links a new phone after all masters were replaced.
				check := func(when string, sent []*message, there bool) {
					t.Helper()
					for i := range shardCount {
						w.takeOver(shardID(i))
					}
					for _, p := range []*person{asha, ravi} {
						phone := w.addDevice(p.user, false, w.delays(quick))
						w.connect(phone)
						began := time.Now()
						all := func() bool {
							w.mu.Lock()
							defer w.mu.Unlock()
							return !slices.ContainsFunc(sent, func(m *message) bool { return phone.came[m.id] == 0 })
						}
						for time.Since(began) < 5*time.Minute && !all() {
							time.Sleep(time.Second)
						}
						took := time.Since(began)
						w.mu.Lock()
						n, last, turned, gone := 0, map[string]int{}, 0, []int(nil)
						for i, m := range sent {
							if phone.came[m.id] == 0 && there {
								gone = append(gone, i)
							}
							if came := phone.came[m.id]; came > 0 {
								n++
								if came < last[m.chat] {
									turned++
								}
								last[m.chat] = came
							}
						}
						w.mu.Unlock()
						want := 0
						if there {
							want = len(sent)
						}
						t.Logf("%s: %d of %d messages in %v", when, n, len(sent), took)
						if n != want || turned > 0 {
							t.Errorf("%s: a new phone has %d of %d messages, want %d; %d are out of order; missing %s, own phone of the sender: %t", when, n, len(sent), want, turned, ends(gone), p == asha)
						}
						w.remove(phone)
					}
				}
				old := say(1500)
				check("on the first day", old, true)

				until(2 * day)
				w.mu.Lock()
				w.cut(ravi.phone)
				w.mu.Unlock()
				missed := say(20)
				until(21 * day)
				check("on day 21", old, true)
				until(26 * day)
				w.connect(ravi.phone)
				time.Sleep(time.Minute)
				w.mu.Lock()
				for _, m := range missed {
					if ravi.phone.came[m.id] == 0 {
						t.Errorf("message %s did not wait for the phone", m.id)
					}
				}
				w.mu.Unlock()
				until(30*day - 15*time.Minute)
				check("just before the end", old, true)
				until(30*day + 10*time.Minute)
				check("just after the end", old, false)
				check("what is two days younger", missed, true)
				until(32*day + time.Hour)
				check("two days later", missed, false)
				w.end()
			})
		})
	}
}

func ends(list []int) string {
	if len(list) == 0 {
		return "none"
	}
	return fmt.Sprintf("%d to %d", list[0], list[len(list)-1])
}
