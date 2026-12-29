package actor

import (
	"container/heap"
	"container/list"
	"context"
	"slices"
	"strings"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// stage is how far a task has come. Only copies and ticks go further than
// stageSending.
type stage int

const (
	stageWaiting stage = iota // to be given to Kafka
	stageSending
	stageInKafka // a worker will tell who is left
	stageRead    // the workers have read past it; the report must come soon
	stageDirect  // this server does the rest itself
	stageOver
)

// work is a task on its way.
type work struct {
	userlog.Task
	event string // the name in reports
	stage stage

	// For copies and ticks.
	line  *line
	known bool     // a worker or a direct try has said who is left
	left  []*queue // these, if it is known; never empty while the work is open

	place    Place // in Kafka
	placedAt time.Time
	inKafka  *list.Element
	silent   time.Time // since then Kafka does not say how far the workers are

	timer
	wait   time.Duration // the last one between two direct tries
	trying bool
	stop   context.CancelFunc // of this try
	woken  bool               // while it was tried: the next try need not wait
	behind bool               // its next try depends on an earlier work of which nobody knows who is left
}

// line has the open works that must come in order: the copies of one chat, or the
// ticks for one user. A user who is without one of them gets no later one. So for
// each user only the first is tried, however many wait behind it.
type line struct {
	key  string
	open []*work // by key, which is the order in the log
	owed map[string]*queue
}

// queue has the works that one user is known to be without, by key.
type queue struct {
	user  string
	works []*work
}

func byKey(w *work, key string) int { return strings.Compare(w.Key, key) }

// lineOf names the line of a copy or of ticks. All direct copies in one log are
// about messages to its owner, and go to the devices of the person who sent them.
func lineOf(t *chatv1.TaskRow) string {
	if ticks := t.GetReceipts(); ticks != nil {
		return "t:" + ticks.ToUserId
	}
	if group := t.GetCopy().GetGroup(); group != nil {
		return "g:" + group.GroupId
	}
	return "d:" + t.GetCopy().GetMessage().GetSenderId()
}

// eventOf is the id in the reports about a task, or empty: Kafka finishes it.
func eventOf(t *chatv1.TaskRow) (id string, reported bool) {
	switch {
	case t.GetCopy() != nil:
		return t.GetCopy().GetMeta().GetEventId(), true
	case t.GetReceipts() != nil:
		return t.GetReceipts().GetMeta().GetEventId(), true
	}
	return "", false
}

func (l *line) add(w *work) {
	i, _ := slices.BinarySearchFunc(l.open, w.Key, byKey)
	l.open = slices.Insert(l.open, i, w)
}

func (l *line) index(w *work) int {
	i, _ := slices.BinarySearchFunc(l.open, w.Key, byKey)
	return i
}

func (l *line) remove(w *work) {
	i := l.index(w)
	l.open = slices.Delete(l.open, i, i+1)
}

// before returns the nearest open work before w, and the nearest one of which
// nobody knows who is left. nil: there is none.
func (l *line) before(w *work) (nearest, unknown *work) {
	i := l.index(w)
	if i > 0 {
		nearest = l.open[i-1]
	}
	for i--; i >= 0; i-- {
		if !l.open[i].known {
			return nearest, l.open[i]
		}
	}
	return nearest, nil
}

// owes notes that a user is without w.
func (l *line) owes(user string, w *work) {
	q := l.owed[user]
	if q == nil {
		q = &queue{user: user}
		l.owed[user] = q
	}
	i, _ := slices.BinarySearchFunc(q.works, w.Key, byKey)
	q.works = slices.Insert(q.works, i, w)
	w.left = append(w.left, q)
}

// paid notes that a user is not without w any more. It returns the work that is
// his next one now, if w was in its way.
func (l *line) paid(q *queue, w *work) (next *work) {
	i, _ := slices.BinarySearchFunc(q.works, w.Key, byKey)
	q.works = slices.Delete(q.works, i, i+1)
	if len(q.works) == 0 {
		delete(l.owed, q.user)
		return nil
	}
	if i == 0 {
		return q.works[0]
	}
	return nil
}

// after names the copy that w must follow, for logs that then decide themselves.
func after(w, earlier *work) string {
	if earlier == nil {
		return ""
	}
	return earlier.GetCopy().GetMessage().GetMessageId() // ticks have none
}

// directTry says what a direct try of w has to do now. ok is false if it has to
// wait for an earlier work, which wakes it.
func (l *line) directTry(w *work) (t userlog.Task, ok bool) {
	nearest, unknown := l.before(w)
	w.behind = unknown != nil && w.GetCopy() != nil
	if unknown != nil && unknown.stage == stageDirect {
		w.behind = true // that one is tried first
		return t, false
	}
	t = w.Task
	t.Report = true
	if !w.known {
		t.After = after(w, nearest)
		return t, true
	}
	for _, q := range w.left {
		if q.works[0] == w {
			t.Left = append(t.Left, q.user)
		}
	}
	t.After = after(w, unknown)
	return t, len(t.Left) > 0
}

// timer is the place of a work in one of the lists of timers.
type timer struct {
	at  time.Time
	in  *timers
	pos int
}

// timers has works by time. It implements heap.Interface.
type timers []*work

func (t timers) Len() int { return len(t) }
func (t timers) Less(i, j int) bool {
	if c := t[i].at.Compare(t[j].at); c != 0 {
		return c < 0
	}
	return t[i].Key < t[j].Key
}
func (t timers) Swap(i, j int) { t[i], t[j] = t[j], t[i]; t[i].pos, t[j].pos = i, j }
func (t *timers) Push(w any)   { *t = append(*t, w.(*work)) }
func (t *timers) Pop() any {
	last := len(*t) - 1
	w := (*t)[last]
	(*t)[last] = nil
	*t = (*t)[:last]
	return w
}

// set plans w for this time, and only here.
func (t *timers) set(w *work, at time.Time) {
	w.unset()
	w.at, w.in, w.pos = at, t, len(*t)
	heap.Push(t, w)
}

func (w *work) unset() {
	if w.in != nil {
		heap.Remove(w.in, w.pos)
		w.in = nil
	}
}

// due takes out the next work whose time has come, or returns nil.
func (t *timers) due(now time.Time) *work {
	if len(*t) == 0 || now.Before((*t)[0].at) {
		return nil
	}
	w := (*t)[0]
	w.unset()
	return w
}

// next is the time of the first work, or zero.
func (t timers) next() time.Time {
	if len(t) == 0 {
		return time.Time{}
	}
	return t[0].at
}
