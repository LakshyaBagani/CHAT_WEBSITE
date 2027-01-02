package phone

import (
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// The names of what is counted, and in which unit. Times are in microseconds
// and belong to the window in which they began.
const (
	Due       = "due"       // messages that the plan wants
	Sent      = "sent"      // first tries
	Retried   = "retried"   // further tries
	FirstTry  = "first_try" // confirmed within FirstTryLimit, without a second try
	Confirmed = "confirmed" // single ticks, in the window in which they came
	Refused   = "refused"
	OfStage   = "of_stage"       // confirmed in the stage in which they were written, in the window of the tick
	TooLate   = "confirmed_late" // confirmed more than FirstTryLimit after the plan, in the window of the tick
	CutOff    = "cut_off"        // the same, but the phone had no network because the tool had cut it off. In the window of the plan
	Copies    = "copies"         // messages that others wrote, shown for the first time
	Resent    = "resent"         // the same entry again
	Waited    = "waited"         // copies that were waiting while the phone was away
	Overdue   = "overdue"        // copies that a connected phone got only at its next connection
	Unknown   = "unknown"        // ids that nobody has written
	Gaps      = "gaps"           // a message is missing in a chain for too long
	Receipts  = "receipts"
	Opened    = "opened"
	Lost      = "lost"   // connections that ended although the phone wanted to stay
	Failed    = "failed" // connections that could not be opened
	LoggedOut = "logged_out"
	Problems  = "problems" // the backend broke the contract

	// Resting is no counter but a state: phones that are away for a few seconds
	// because the tool itself wants it.
	Resting = "resting"

	CopiesDue = "copies_due" // copies that the written messages must have
	AwayDue   = "away_due"   // those of them for people who are away at that time
	Fetched   = "fetched"    // copies that people who are mostly away got when they came online
	FetchTime = "fetch_us"   // how long that took, in microseconds: the sum of all these people

	Behind = "behind" // planned until written: how late the tool itself is
	Lag    = "lag"    // planned until first sent
	Tick   = "tick"   // first sent until the single tick
	Total  = "total"  // planned until the single tick
	// SincePlan is the same in the window of the plan, and only up to FirstTryLimit:
	// what is missing there, took longer or never came.
	SincePlan = "since_plan"
	Direct    = "direct"    // written until shown to the other person
	InGroup   = "group"     // the same for groups up to 101 people
	InHuge    = "huge"      // and for bigger ones
	TwoTicks  = "two_ticks" // written until the sender sees "delivered"
	Connect   = "connect"   // dialling until "welcome"
	Back      = "back"      // connection lost until "welcome"
	CatchUp   = "catch_up"  // "welcome" until a waiting message is shown
	Refresh   = "refresh"   // a new token over HTTP
	Watch     = "watch"     // asking for the state of a person

	PresenceOn  = "presence_on"  // app opened until somebody else sees "online"
	PresenceOff = "presence_off" // app left until somebody else sees "last seen"

	PairTick  = "pair_tick"  // the first two users alone
	PairShown = "pair_shown" // the same
)

// Seconds are the ten seconds of a window: OfStage in each of them.
var Seconds = [10]string{"second_0", "second_1", "second_2", "second_3", "second_4", "second_5", "second_6", "second_7", "second_8", "second_9"}

// FirstTryLimit is how long a first try may take to count as a success.
const FirstTryLimit = 2 * time.Second

// World is what all phones of a worker share.
type World struct {
	Backend *Backend
	Shape   fleet.Shape
	Run     uint16
	Start   time.Time // of the run
	Stats   *stats.Recorder
	Log     *evidence.Writer
	OnCall  func(p *Phone, f app.Frame) // for call frames that are no answers; it must not block
	// OnMessage is for each message of somebody else that a phone gets for the first
	// time. The phone holds its lock, so it must not block or use the phone.
	OnMessage func(p *Phone, a Arrival)
	// Daily says that the run imitates a day: people read, answer and react in their
	// own time, and the evidence says what each message holds.
	Daily bool
	Dials chan struct{} // as many as may connect at the same time; nil for no limit

	stage   atomic.Uint32
	resting atomic.Int64 // phones that wait after a Cut
	users   []uuid.UUID
	groups  []uuid.UUID

	numbers map[uuid.UUID]fleet.User
	indexes map[uuid.UUID]fleet.Group
	toggles atomic.Int64 // of the second user, that the first one has seen

	mu       sync.Mutex
	problems map[string]int
}

// Know tells everybody who the users and groups are, by their numbers. Call it
// before the phones connect.
func (w *World) Know(users, groups []uuid.UUID) {
	w.users, w.groups = users, groups
	w.numbers = make(map[uuid.UUID]fleet.User, len(users))
	for i, u := range users {
		w.numbers[u] = fleet.User(i)
	}
	w.indexes = make(map[uuid.UUID]fleet.Group, len(groups))
	for i, g := range groups {
		w.indexes[g] = fleet.Group(i)
	}
}

// UserID is the backend's id of a user.
func (w *World) UserID(u fleet.User) string { return w.users[u].String() }

// GroupID is the backend's id of a group.
func (w *World) GroupID(g fleet.Group) string { return w.groups[g].String() }

// UserOf finds the number of a user.
func (w *World) UserOf(id string) (fleet.User, bool) {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return 0, false
	}
	u, ok := w.numbers[parsed]
	return u, ok
}

// SetStage says which stage new records belong to.
func (w *World) SetStage(i int) { w.stage.Store(uint32(i)) }

// Resting is how many phones have been cut off by the tool, and wait until they may
// connect again.
func (w *World) Resting() int { return int(w.resting.Load()) }

// problem counts something that the contract does not allow. The texts must
// come from a short list, because they become keys.
func (w *World) problem(what string) {
	w.Stats.Count(time.Now(), Problems, 1)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.problems == nil {
		w.problems = map[string]int{}
	}
	if _, known := w.problems[what]; known || len(w.problems) < 100 {
		w.problems[what]++
	}
}

// Problems returns what has gone wrong so far, and how often.
func (w *World) Problems() map[string]int {
	w.mu.Lock()
	defer w.mu.Unlock()
	all := make(map[string]int, len(w.problems))
	for k, v := range w.problems {
		all[k] = v
	}
	return all
}

// The second user goes to the background and comes back on a fixed clock, so
// that the first one can measure how long it takes to see that, also in another
// worker.
const (
	pairEvery  = 30 * time.Second
	pairWatch  = 5 * time.Second  // after the start, the first one looks
	pairToggle = 15 * time.Second // and the second one changes
)

// PairWatch counts how often the first user should have looked, from 0.
func PairWatch(start, now time.Time) int { return turns(now.Sub(start) - pairWatch) }

// PairToggle counts how often the second user should have changed, from 0, and
// whether the app is open since then.
func PairToggle(start, now time.Time) (k int, open bool) {
	k = turns(now.Sub(start) - pairToggle)
	return k, k%2 != 0
}

func turns(d time.Duration) int {
	if d < 0 {
		return -1
	}
	return int(d / pairEvery)
}

func (w *World) pairPresence(data json.RawMessage, now time.Time) {
	var update struct {
		UserID string `json:"user_id"`
		Online bool   `json:"online"`
	}
	k, open := PairToggle(w.Start, now)
	if json.Unmarshal(data, &update) != nil || k < 0 || update.UserID != w.UserID(1) || update.Online != open {
		return
	}
	if seen := int64(k) + 1; w.toggles.Swap(seen) == seen {
		return // the server says the same again from time to time
	}
	name := PresenceOff
	if open {
		name = PresenceOn
	}
	w.Stats.Time(name, w.Start.Add(pairToggle+time.Duration(k)*pairEvery), now)
}

func (w *World) chat(to fleet.User, g fleet.Group) app.Chat {
	if g >= 0 {
		return app.Group(w.GroupID(g))
	}
	return app.Direct(w.UserID(to))
}

var text = func() string {
	const words = "the quick brown fox jumps over the lazy dog and runs back home "
	b := make([]byte, 0, 4096)
	for len(b) < 4000 {
		b = append(b, words...)
	}
	return string(b[:4000])
}()

// Words is a text of a length.
func Words(n int) string { return text[:min(n, len(text))] }

func parse(id string) uuid.UUID {
	parsed, _ := uuid.Parse(id) // the nil UUID belongs to nobody
	return parsed
}

func microseconds(t time.Time) int64 { return evidence.Micros(t) }

func label(prefix string, value any) string { return fmt.Sprintf("%s_%v", prefix, value) }
