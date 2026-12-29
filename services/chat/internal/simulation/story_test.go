package simulation

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// event is one line in the story of a world. A seed does not repeat a world,
// because goroutines run in another order each time. So a world that fails tells
// what happened in it: that is the recipe for a scenario with the same points.
type event struct {
	at     time.Time
	server string // that did it; empty: none, or any
	what   string // a point (points_test.go), or a place outside Chat
	fault  string // what went wrong or was changed; empty: nothing
	user   string // whose log or device it is, if known
}

const (
	storyLines      = 60
	oracleComplains = "the oracle complains"
)

// note adds an event to the story.
func (w *world) note(e event) { w.mu.Lock(); w.noted(e); w.mu.Unlock() }

// noted is note for a caller that holds w.mu.
func (w *world) noted(e event) { e.at = time.Now(); w.story = append(w.story, e) }

var anID = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f-]{27}`)

// suspect notes whom a complaint is about, the ids of messages, devices and people
// in it, and perhaps when it happened. w.mu is held.
func (w *world) suspect(complaint string, at ...time.Time) {
	w.badTimes = append(w.badTimes, at...)
	for _, id := range anID.FindAllString(complaint, -1) {
		w.suspects[id] = true
	}
}

// storyOf returns the part of the story that belongs to the complaints: what
// went wrong anywhere, and what was done for the people in them, nearest to the
// time of their messages.
func (w *world) storyOf() (lines []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	people, times := map[string]bool{}, slices.Clone(w.badTimes)
	for id := range w.suspects {
		if d := w.devices[id]; d != nil {
			people[d.user] = true
		}
		if m := w.sent[id]; m != nil {
			times = append(times, time.UnixMilli(m.at.SavedAtMs))
			if people[m.sender] = true; w.groups[m.chat] == nil {
				people[m.chat] = true
			}
		}
	}
	far := func(e event) time.Duration { // from the nearest message, or from the end
		nearest := time.Since(e.at)
		for i, at := range times {
			if d := e.at.Sub(at).Abs(); i == 0 || d < nearest {
				nearest = d
			}
		}
		if e.fault == "" {
			return 4 * nearest // what went wrong says more
		}
		return nearest
	}
	list := slices.DeleteFunc(slices.Clone(w.story), func(e event) bool {
		return e.fault == "" && !people[e.user] || e.fault != "" && e.user != "" && len(people) > 0 && !people[e.user]
	})
	total := len(list)
	slices.SortStableFunc(list, func(a, b event) int { return cmp.Compare(far(a), far(b)) })
	list = list[:min(len(list), storyLines)]
	slices.SortStableFunc(list, func(a, b event) int { return a.at.Compare(b.at) })
	lines = append(lines, fmt.Sprintf("the story, %d of %d events; seconds since the start, server, point, fault, person", len(list), total))
	for _, e := range list {
		lines = append(lines, fmt.Sprintf("%9.3f %-6s %-22s %s %s", e.at.Sub(w.began).Seconds(), e.server, e.what, e.fault, short(e.user)))
	}
	return lines
}

func short(id string) string { return id[:min(8, len(id))] }

// tellStory logs the story of a world that has failed.
func (w *world) tellStory() {
	if w.t.Failed() {
		w.t.Log(strings.Join(w.storyOf(), "\n"))
	}
}

// witness is a test that expects complaints. It keeps them, and does not fail.
type witness struct {
	testing.TB

	mu   sync.Mutex
	said []string // complaints
	logs []string
}

func (n *witness) Helper()                   {}
func (n *witness) Error(args ...any)         { n.say(&n.said, fmt.Sprint(args...)) }
func (n *witness) Errorf(f string, a ...any) { n.say(&n.said, fmt.Sprintf(f, a...)) }
func (n *witness) Log(args ...any)           { n.say(&n.logs, fmt.Sprint(args...)) }
func (n *witness) Logf(f string, a ...any)   { n.say(&n.logs, fmt.Sprintf(f, a...)) }

func (n *witness) Failed() bool { n.mu.Lock(); defer n.mu.Unlock(); return len(n.said) > 0 }

// harm reports whether the oracle, or the check beside it, has complained about a
// message or a tick.
func (n *witness) harm() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.ContainsFunc(n.said, func(s string) bool { return strings.HasPrefix(s, oracleComplains) })
}

func (n *witness) say(to *[]string, text string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	*to = append(*to, text)
}
