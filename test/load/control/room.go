package control

import (
	"cmp"
	"fmt"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// Money knows what a run costs. *budget.Prices does it.
type Money interface {
	// Forecast is what everything costs if the load ends at a time.
	Forecast(now, end time.Time, u budget.Used) float64
	// Short says why no more load may be paid for, or "". It also says no if nobody
	// knows the cost.
	Short(now, end time.Time, u budget.Used) string
	// Over says that everything costs more than was hoped, or "". That ends
	// nothing.
	Over(now, end time.Time, u budget.Used) string
}

const (
	reserve     = 0.02 // of each setting: it is never used to the last
	staleAfter  = time.Minute
	waitsLong   = 10.0 // seconds; below it, the oldest work is not old
	waitsAcross = time.Minute
)

// reason is why there must be no more load. An empty one is none.
type reason struct {
	why     string
	ceiling search.Ceiling
}

// room says how much load is allowed now.
func (r *run) room() search.Room {
	poor := r.afford()
	r.mu.Lock()
	defer r.mu.Unlock()
	q, now := r.quest, time.Now()
	spread := 1.0
	if q.state.Spread != nil {
		spread = float64(*q.state.Spread)
	}
	room := caps(r.Site, r.manifest.Shape, spread)
	room.Hold, room.Broken = q.hold, q.broken
	if q.hold != "" {
		room.Broken.To = now.Sub(r.start)
	}
	most := 0
	for _, s := range r.placed {
		most = max(most, s.level(s.until).Users)
	}
	checks := []reason{
		{poor, search.Money},
		{late(now, r.End, r.recovery()), search.Clock},
		{q.lame, search.Down},
		{behind(most+r.manifest.Shape.Pool, r.Site.CatchUpPerSecond, q.used.Messages*q.waits-q.fetched, r.Site.Caps.CatchUpCopies), search.Safety},
		{piles(q.oldest), search.Safety},
	}
	if r.Watch != nil {
		checks = append(checks, reason{r.old(now), search.Safety})
		if q.state.DiskLeft != nil {
			full := time.Duration(float64(*q.state.DiskLeft)*float64(time.Second)) - r.age(now)
			checks = append(checks, reason{fills(full, r.over().Sub(now)), search.Safety})
		}
	}
	for _, c := range checks {
		if c.why != "" {
			room.Full, room.Ceiling = c.why, c.ceiling
			break
		}
	}
	return room
}

// age is how old the numbers of the monitor are. It needs mu.
func (r *run) age(now time.Time) time.Duration {
	return time.Duration(r.quest.state.Age*float64(time.Second)) + now.Sub(r.quest.seen)
}

// old says that they are too old, or "". It needs mu.
func (r *run) old(now time.Time) string {
	if r.Watch == nil {
		return ""
	}
	return stale(r.age(now))
}

// over is when the load will end, as far as anybody can say. In the time after
// the plan, it is one more hold and the way back from now on.
func (r *run) over() time.Time {
	longest := time.Duration(0)
	for _, s := range r.timeline {
		longest = max(longest, s.Hold)
	}
	plan := r.start.Add(r.timeline.Length())
	end := earlier(time.Now().Add(longest+r.recovery()), plan.Add(r.manifest.Extra))
	if end.Before(plan) {
		end = plan
	}
	if !r.End.IsZero() {
		end = earlier(end, r.End)
	}
	return end
}

// recovery is how long the way back to the first two users takes.
func (r *run) recovery() (sum time.Duration) {
	for _, s := range r.timeline {
		if s.Phase == plan.Recovery {
			sum += s.Length()
		}
	}
	return sum
}

// afford asks whether there is money for the rest of the plan. Once there is not,
// it stays so.
func (r *run) afford() string {
	if r.Money == nil {
		return ""
	}
	r.mu.Lock()
	q := r.quest
	poor, noted := q.poor, q.over
	used := q.used
	used.Copies += max(used.Messages*q.waits-q.fetched, 0) // they are saved, and they will be fetched
	if n := len(r.windows); n > 0 {
		used.At = r.start.Add(time.Duration(n) * stats.Width)
	}
	r.mu.Unlock()
	if poor != "" {
		return poor
	}
	now, end := time.Now(), r.over()
	poor = r.Money.Short(now, end, used)
	r.Log.Info("money", "forecast", r.Money.Forecast(now, end, used), "short", poor)
	if poor != "" {
		_ = r.keep(entry{Known: &known{Poor: poor}}) // the run ends if it cannot be kept
	}
	over := noted
	if noted == "" {
		if over = r.Money.Over(now, end, used); over != "" {
			_ = r.keep(entry{Known: &known{Over: over}})
		}
	}
	r.mu.Lock()
	first := q.over == "" && over != ""
	q.poor, q.over = cmp.Or(q.poor, poor), cmp.Or(q.over, over)
	poor = q.poor
	r.mu.Unlock()
	if first {
		r.decide("the run costs more than was hoped, and goes on", over)
	}
	return poor
}

// caps is what the servers and the workers take. The connections are never spread
// evenly, and the server with the most is full first.
func caps(s *site.Site, shape fleet.Shape, spread float64) search.Room {
	use := func(each float64, n int) float64 { return each * float64(n) * (1 - reserve) }
	var room search.Room
	for _, users := range []float64{
		use(float64(s.Caps.ServerUsers), len(s.Admin.Connection)) / max(spread, 1),
		use(float64(s.Caps.WorkerUsers), writers(s)),
	} {
		if n := int(users); n > 0 && (room.Users == 0 || n < room.Users) {
			room.Users = n
		}
	}
	room.Sends = use(s.Caps.WorkerSends, writers(s))
	if people := int(use(float64(s.Caps.WorkerCalls), s.Count(site.Media))); people > 0 {
		room.Calls = max((people-plan.GroupCallPeople*shape.Rooms)/2, 1) // 0 would be no limit
	}
	return room
}

// late says that only the way back still fits into the time.
func late(now, end time.Time, recovery time.Duration) string {
	if end.IsZero() || now.Add(recovery).Before(end) {
		return ""
	}
	return "the time is over: the rest is for the recovery"
}

// stale says that the numbers of the monitor are too old.
func stale(age time.Duration) string {
	if age <= staleAfter {
		return ""
	}
	if age > 24*time.Hour {
		return "the monitor has given no numbers yet"
	}
	return fmt.Sprintf("the numbers of the monitor are %.0f s old", age.Seconds())
}

// fills says that a disk with messages, of BookKeeper, will be too full before the end.
func fills(full, left time.Duration) string {
	if full > left {
		return ""
	}
	return fmt.Sprintf("a disk with messages will be 80%% full in %.0f minutes, and the load ends in %.0f", max(full, 0).Minutes(), left.Minutes())
}

// piles says that the oldest waiting work gets older, or at least not younger.
func piles(oldest []gate.Waiting) string {
	if len(oldest) == 0 {
		return ""
	}
	last := oldest[len(oldest)-1]
	if last.N < waitsLong {
		return ""
	}
	for i := len(oldest) - 1; i >= 0; i-- {
		if before := oldest[i]; last.At-before.At >= waitsAcross {
			if last.N < before.N {
				return ""
			}
			return fmt.Sprintf("work has waited for %.0f s, and a minute ago for %.0f s", last.N, before.N)
		}
	}
	return "" // it may still get less
}

// behind says that not everybody could fetch in time what waits for them. Copies
// count only if somebody has measured how many can be fetched in a second.
func behind(people int, perSecond, copies, copiesPerSecond float64) string {
	need := float64(people) / perSecond
	if copiesPerSecond > 0 {
		need = max(need, copies/copiesPerSecond)
	}
	if need <= catchUpMost.Seconds()*(1-reserve) {
		return ""
	}
	return fmt.Sprintf("%d people with %.0f waiting copies need %.0f minutes to catch up, and there are %.0f", people, max(copies, 0), need/60, catchUpMost.Minutes())
}
