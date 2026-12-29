package actor

import (
	"container/list"
	"context"
	"slices"
	"sync"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	sendTasks = 100

	lookAtKafka = 5 * time.Second // after a record was sent, and between two looks
	reportWait  = 10 * time.Second
	silentWait  = 30 * time.Second
	maxReports  = 4096
	maxTries    = 8 // direct ones at the same time; each waits for a write in another log
)

// Reasons for a direct try, in the metrics.
const (
	tryNotSent = "not_sent" // Kafka did not take the task
	tryLeft    = "left"     // a worker could not reach everybody
	tryLost    = "lost"     // the workers have read past it without a report
	trySilent  = "silent"   // Kafka does not say how far the workers are
)

// delivery is what an actor knows about the way of its tasks. Only the journal
// needs it: Kafka and its workers are the fast first try for copies and ticks, and
// they are finished only when every log has them. The rest this server does itself,
// without Kafka. All of it is only in memory: after a load everything that is
// unfinished starts again. Each event costs the same however many tasks are open.
type delivery struct {
	mu      sync.Mutex
	reports []Report // for the actor; the fields below belong to its goroutine

	state  *userlog.State // the one that the tasks are from
	seen   userlog.Seen
	works  map[string]*work // by key
	events map[string]*work // copies and ticks by event id
	lines  map[string]*line
	over   []string // done while the log was not in memory

	final []*work // notifications and media links that Kafka gets now
	held  timers  // notifications that wait for the phone

	fresh     []*work // copies and ticks that Kafka gets now
	sending   bool
	inKafka   list.List // of *work, the oldest first
	lookAt    time.Time
	lookWait  time.Duration
	unwatched timers // the workers have read past them

	tries  timers
	trying int // direct tries that run
}

// phoneConnected reports whether a push can wait for an ack.
func (a *Actor) phoneConnected() bool {
	for device := range a.routes {
		if a.state.Device(device).GetKind() == commonv1.DeviceKind_DEVICE_KIND_PHONE {
			return true
		}
	}
	return false
}

// dueAt says when a task may be sent.
func (a *Actor) dueAt(t *chatv1.TaskRow, phone bool) time.Time {
	push := t.GetPush()
	if push == nil || push.NotBeforeMs == 0 || a.routesKnown && !phone {
		return time.Time{}
	}
	return time.UnixMilli(push.NotBeforeMs)
}

// nextTask is when the next task is due.
func (a *Actor) nextTask() time.Time {
	if a.state == nil {
		return time.Time{}
	}
	if a.split().Journal {
		return a.nextStep()
	}
	if a.sending {
		return time.Time{}
	}
	var next time.Time
	phone := a.phoneConnected()
	for _, t := range a.state.Tasks() {
		if a.done[t.Key] {
			continue
		}
		at := a.dueAt(t.TaskRow, phone)
		if at.Before(a.sendAt) {
			at = a.sendAt
		}
		if at.IsZero() {
			return time.Now()
		}
		next = earliest(next, at)
	}
	return next
}

// startTasks sends the tasks that are due to Kafka, in order. With the journal, it
// also takes every other step that is due for a task.
func (a *Actor) startTasks(now time.Time) {
	if a.split().Journal {
		a.takeSteps(now)
		return
	}
	if a.sending || a.state.TaskCount() == 0 || now.Before(a.sendAt) {
		return
	}
	var due []userlog.Task
	phone := a.phoneConnected()
	for _, t := range a.state.Tasks() {
		if !a.done[t.Key] && !now.Before(a.dueAt(t.TaskRow, phone)) {
			if due = append(due, t); len(due) == sendTasks {
				break
			}
		}
	}
	if len(due) == 0 {
		return
	}
	a.sending = true
	a.help(func(ctx context.Context) func() {
		taken, err := a.registry.deps.Tasks.Send(ctx, a.user, due)
		return func() {
			a.sending = false
			for key := range taken {
				a.finished(key)
			}
			if err == nil {
				a.sendAt, a.sendWait = time.Time{}, 0
				return
			}
			var wait time.Duration
			a.sendWait, wait = longer(a.sendWait)
			a.sendAt = time.Now().Add(wait)
			a.log.Warn("tasks wait for Kafka", "tasks", len(due), "err", err)
		}
	})
}

// nextStep is nextTask with the journal. takeSteps has just started everything that
// was due, so only what waits for a time is here.
func (a *Actor) nextStep() time.Time {
	d := &a.delivery
	next := earliest(d.lookAt, d.unwatched.next())
	next = earliest(next, d.held.next())
	if len(d.final) > 0 && !a.sending {
		next = earliest(next, a.sendAt)
	}
	if d.trying < maxTries {
		next = earliest(next, d.tries.next())
	}
	return next
}

func (a *Actor) takeSteps(now time.Time) {
	d := &a.delivery
	a.noteTasks(now)
	a.takeReports(now)
	a.lookIntoKafka(now)
	for w := d.unwatched.due(now); w != nil; w = d.unwatched.due(now) {
		a.tryDirectly(w, now, tryLost)
	}
	a.sendFinal(now)
	a.sendFresh(now)
	a.tryNext(now)
	a.measure() // the write that deletes the rows of finished tasks can come much later
}

// noteTasks looks for new tasks. After the log was loaded again, it keeps what is
// known about those that are still open: it does not depend on the state, and
// Kafka need not get them once more just because Cassandra was slow.
func (a *Actor) noteTasks(now time.Time) {
	d := &a.delivery
	again := d.state != a.state
	if again {
		d.state, d.seen = a.state, userlog.Seen{}
	}
	if d.works == nil {
		d.works, d.events, d.lines = map[string]*work{}, map[string]*work{}, map[string]*line{}
	}
	for _, key := range d.over {
		if a.state.HasTask(key) {
			a.finished(key)
		}
	}
	over := d.over
	d.over = nil
	var tasks []userlog.Task
	tasks, d.seen = a.state.NewTasks(d.seen)
	if again && len(d.works) > 0 {
		open := make(map[string]string, len(tasks))
		for _, t := range tasks {
			open[t.Key], _ = eventOf(t.TaskRow)
		}
		for key, w := range d.works {
			if event, ok := open[key]; !ok || event != w.event || a.done[key] {
				a.drop(w, now)
			}
		}
	}
	for _, t := range tasks {
		if d.works[t.Key] == nil && !a.done[t.Key] && !slices.Contains(over, t.Key) {
			a.noteTask(t)
		}
	}
}

func (a *Actor) noteTask(t userlog.Task) {
	d := &a.delivery
	event, reported := eventOf(t.TaskRow)
	w := &work{Task: t, event: event}
	d.works[t.Key] = w
	if !reported {
		if at := a.dueAt(t.TaskRow, a.phoneConnected()); at.IsZero() {
			d.final = append(d.final, w)
		} else {
			d.held.set(w, at)
		}
		return
	}
	if event != "" && d.events[event] == nil {
		d.events[event] = w
	}
	key := lineOf(t.TaskRow)
	if w.line = d.lines[key]; w.line == nil {
		w.line = &line{key: key, owed: map[string]*queue{}}
		d.lines[key] = w.line
	}
	w.line.add(w)
	d.fresh = append(d.fresh, w)
}

// complete ends a task that is done. If the log is just not in memory, the state
// hears of it after the next load.
func (a *Actor) complete(w *work, now time.Time) {
	if w.line != nil {
		a.registry.deps.Metrics.SettleSeconds.WithLabelValues().Observe(now.Sub(time.UnixMilli(createdMs(w.TaskRow))).Seconds())
	}
	a.drop(w, now)
	if a.state == nil {
		a.delivery.over = append(a.delivery.over, w.Key)
	} else {
		a.finished(w.Key)
	}
}

// drop forgets a work and wakes those that waited for it.
func (a *Actor) drop(w *work, now time.Time) {
	d := &a.delivery
	delete(d.works, w.Key)
	if d.events[w.event] == w {
		delete(d.events, w.event)
	}
	w.unset()
	d.notInKafka(w)
	w.stage = stageOver // final, fresh and a try that runs skip it
	if w.trying {
		w.stop() // perhaps it only waits for its place
	}
	if w.line == nil {
		return
	}
	if !w.known {
		d.wakeBehind(w, now)
	}
	for _, q := range w.left {
		d.wake(w.line.paid(q, w), now)
	}
	if w.line.remove(w); len(w.line.open) == 0 {
		delete(d.lines, w.line.key)
	}
}

func (d *delivery) notInKafka(w *work) {
	if w.inKafka == nil {
		return
	}
	d.inKafka.Remove(w.inKafka)
	if w.inKafka = nil; d.inKafka.Len() == 0 {
		d.lookAt, d.lookWait = time.Time{}, 0
	}
}

// wake lets the next direct try of w begin at once. Something that it waited for
// has changed.
func (d *delivery) wake(w *work, now time.Time) {
	switch {
	case w == nil || w.stage != stageDirect:
	case w.trying:
		w.woken = true
	default:
		d.tries.set(w, now)
	}
}

// wakeBehind is called when it becomes known who is without w. Up to now that has
// held up the later ones, up to the next one of which it is not known.
func (d *delivery) wakeBehind(w *work, now time.Time) {
	for _, later := range w.line.open[w.line.index(w)+1:] {
		if later.behind {
			later.behind = false
			d.wake(later, now)
		}
		if !later.known {
			return
		}
	}
}

// narrow notes who can still be without w. Only those in asked were asked; nil:
// everybody. Whoever has it once has it for good, so the list only gets shorter,
// in whatever order the answers come. It reports whether that finishes w.
func (a *Actor) narrow(w *work, asked, left []string, now time.Time) (over bool) {
	d := &a.delivery
	still := make(map[string]bool, len(left))
	for _, user := range left {
		if !w.known && !still[user] {
			w.line.owes(user, w)
		}
		still[user] = true
	}
	if !w.known {
		w.known = true
		d.wakeBehind(w, now)
	} else {
		all := asked == nil
		wasAsked := make(map[string]bool, len(asked))
		for _, user := range asked {
			wasAsked[user] = true
		}
		w.left = slices.DeleteFunc(w.left, func(q *queue) bool {
			if still[q.user] || !all && !wasAsked[q.user] {
				return false
			}
			d.wake(w.line.paid(q, w), now)
			return true
		})
	}
	if len(w.left) > 0 {
		return false
	}
	a.complete(w, now)
	return true
}

// takeReports handles what workers have told.
func (a *Actor) takeReports(now time.Time) {
	d := &a.delivery
	d.mu.Lock()
	reports := d.reports
	d.reports = nil
	d.mu.Unlock()
	for _, r := range reports {
		w := d.events[r.EventID]
		if w == nil {
			continue // it was finished before
		}
		if !a.narrow(w, nil, r.Left, now) && w.stage != stageDirect {
			var wait time.Duration
			w.wait, wait = longer(0)
			a.tryDirectly(w, now.Add(wait), tryLeft)
		}
	}
}

// lookIntoKafka looks for records that the workers have read past, and that nobody
// has reported. As long as the workers are only slow nothing happens: another try
// would give them even more to do.
func (a *Actor) lookIntoKafka(now time.Time) {
	d := &a.delivery
	if d.lookAt.IsZero() || now.Before(d.lookAt) {
		return
	}
	soon := false
	unread := map[Place]bool{} // partitions; what was sent later is unread too
	var next *list.Element
	for e := d.inKafka.Front(); e != nil; e = next {
		next = e.Next()
		w := e.Value.(*work)
		if now.Before(w.placedAt.Add(lookAtKafka)) {
			break
		}
		partition := Place{Topic: w.place.Topic, Partition: w.place.Partition}
		passed, known := false, true
		if !unread[partition] {
			passed, known = a.registry.deps.Tasks.Passed(w.place)
		}
		switch {
		case !known && w.silent.IsZero():
			w.silent, soon = now, true
		case !known && now.Sub(w.silent) >= silentWait:
			a.tryDirectly(w, now, trySilent)
		case !known:
			soon = true
		case passed:
			d.notInKafka(w)
			w.stage, soon = stageRead, true
			d.unwatched.set(w, now.Add(reportWait))
		default:
			w.silent, unread[partition] = time.Time{}, true
		}
	}
	oldest := d.inKafka.Front()
	if oldest == nil {
		return // notInKafka has cleared lookAt
	}
	if d.lookWait = min(2*d.lookWait, longestWait); soon || d.lookWait == 0 {
		d.lookWait = lookAtKafka
	}
	d.lookAt = now.Add(d.lookWait)
	if at := oldest.Value.(*work).placedAt.Add(lookAtKafka); at.After(now) {
		d.lookAt, d.lookWait = at, 0
	}
}

// sendFinal gives Kafka the notifications and media links that are due. That
// finishes them.
func (a *Actor) sendFinal(now time.Time) {
	d := &a.delivery
	if !a.routesKnown || a.phoneConnected() {
		for w := d.held.due(now); w != nil; w = d.held.due(now) {
			d.final = append(d.final, w)
		}
	} else {
		for len(d.held) > 0 {
			w := d.held[0]
			w.unset()
			d.final = append(d.final, w)
		}
	}
	if a.sending || len(d.final) == 0 || now.Before(a.sendAt) {
		return
	}
	var batch []*work
	var tasks []userlog.Task
	for len(d.final) > 0 && len(batch) < sendTasks {
		w := d.final[0]
		d.final = d.final[1:]
		switch {
		case w.stage == stageOver:
		case !a.state.HasTask(w.Key): // the message was read in the meantime
			a.drop(w, now)
		default:
			batch, tasks = append(batch, w), append(tasks, w.Task)
		}
	}
	if len(batch) == 0 {
		return
	}
	a.sending = true
	a.help(func(ctx context.Context) func() {
		taken, err := a.registry.deps.Tasks.Send(ctx, a.user, tasks)
		return func() {
			a.sending = false
			now := time.Now()
			var rest []*work
			for _, w := range batch {
				if _, ok := taken[w.Key]; !ok {
					rest = append(rest, w)
				} else if w.stage != stageOver {
					a.complete(w, now)
				}
			}
			d.final = append(rest, d.final...)
			if err == nil {
				a.sendAt, a.sendWait = time.Time{}, 0
				return
			}
			var wait time.Duration
			a.sendWait, wait = longer(a.sendWait)
			a.sendAt = now.Add(wait)
			a.log.Warn("tasks wait for Kafka", "tasks", len(rest), "err", err)
		}
	})
}

// sendFresh gives Kafka the copies and ticks that are new. They have a helper of
// their own, because they do not wait for a Kafka that is away.
func (a *Actor) sendFresh(now time.Time) {
	d := &a.delivery
	if d.sending {
		return
	}
	var batch []*work
	var tasks []userlog.Task
	for len(d.fresh) > 0 && len(batch) < sendTasks {
		w := d.fresh[0]
		d.fresh = d.fresh[1:]
		if w.stage != stageWaiting {
			continue // over, or an earlier master has given it to Kafka too, and its report came
		}
		w.stage = stageSending
		t := w.Task
		t.Report = true
		earlier, _ := w.line.before(w)
		t.After = after(w, earlier)
		batch, tasks = append(batch, w), append(tasks, t)
	}
	if len(batch) == 0 {
		return
	}
	d.sending = true
	a.help(func(ctx context.Context) func() {
		taken, err := a.registry.deps.Tasks.Send(ctx, a.user, tasks)
		return func() {
			d.sending = false
			if err != nil { // the sender warns once for all users
				a.log.Debug("Kafka did not take copies or ticks", "tasks", len(batch)-len(taken), "err", err)
			}
			now := time.Now()
			for _, w := range batch {
				if w.stage != stageSending {
					continue // a worker was faster than Kafka's answer
				}
				if place, ok := taken[w.Key]; ok {
					a.awaitReport(w, place, now)
				} else {
					a.tryDirectly(w, now, tryNotSent)
				}
			}
		}
	})
}

// awaitReport is called when Kafka has w.
func (a *Actor) awaitReport(w *work, place Place, now time.Time) {
	d := &a.delivery
	w.stage, w.place, w.placedAt = stageInKafka, place, now
	w.inKafka = d.inKafka.PushBack(w)
	if d.lookAt.IsZero() {
		d.lookAt = now.Add(lookAtKafka)
	}
}

// tryDirectly plans the first try without Kafka. There is no way back.
func (a *Actor) tryDirectly(w *work, at time.Time, reason string) {
	a.registry.deps.Metrics.DirectTasks.WithLabelValues(reason).Inc()
	a.delivery.notInKafka(w)
	w.stage = stageDirect
	a.delivery.tries.set(w, at)
}

// tryNext makes the direct tries that are due. Those that run at the same time are
// for different users or lines: in a line, each user is asked only for his first work.
func (a *Actor) tryNext(now time.Time) {
	d := &a.delivery
	for d.trying < maxTries {
		w := d.tries.due(now)
		if w == nil {
			return
		}
		if t, ok := w.line.directTry(w); ok {
			a.give(w, t)
		}
	}
}

// give makes a direct try.
func (a *Actor) give(w *work, t userlog.Task) {
	d := &a.delivery
	ctx, stop := context.WithCancel(a.ctx) // no time limit: Give knows how long it waits, and for what
	d.trying++
	w.trying, w.stop = true, stop
	a.help(func(context.Context) func() {
		defer stop()
		left, err := a.registry.deps.Tasks.Give(ctx, a.user, t)
		return func() {
			d.trying--
			w.trying = false
			if w.stage == stageOver {
				return // a report came first
			}
			now := time.Now()
			if err != nil {
				a.log.Warn("a direct try has failed", "err", err)
			} else if a.narrow(w, t.Left, left, now) {
				return
			}
			var wait time.Duration
			if w.wait, wait = longer(w.wait); w.woken {
				wait, w.woken = 0, false
			}
			d.tries.set(w, now.Add(wait))
		}
	})
}

// quiet reports whether no copy and no tick is open. An actor that left before
// would soon be started again by the sweep, and give all of them to Kafka again.
func (d *delivery) quiet() bool { return len(d.lines) == 0 }

// Settle passes on what became of tasks of a user. It reports whether the user has
// an actor here that takes it. It starts none, because a new one gives all tasks to
// Kafka again, and it never waits.
func (r *Registry) Settle(u userlog.UserID, reports []Report) bool {
	r.mu.Lock()
	a := r.actors[u]
	r.mu.Unlock()
	return a != nil && a.report(reports)
}

func (a *Actor) report(reports []Report) bool {
	d := &a.delivery
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.reports) >= maxReports {
		return false // these tasks are tried directly later
	}
	first := len(d.reports) == 0
	d.reports = append(d.reports, reports...)
	if first {
		select {
		case a.internal <- func() {}: // the actor looks at the reports after every event
		default: // it has enough events
		}
	}
	return true
}
