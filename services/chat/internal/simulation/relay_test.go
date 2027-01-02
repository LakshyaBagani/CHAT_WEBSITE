package simulation

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cluster"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// The relay: copies and ticks that a server gives to the logs itself. Nothing of it is
// saved but the task in the log of its user, so all of it can get lost at any moment.

// relayLogs is how the relay of a master reaches the logs. A scenario can stop the server
// there, hold a call back, and let it get lost, come late, or come twice.
type relayLogs struct {
	*cluster.Router
	m *master
}

// Append implements events.Logs.
func (l relayLogs) Append(ctx context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult {
	w, point, topic := l.m.w, pointRelayTick, receipts
	if items[0].Entry.GetMessage() != nil {
		point, topic = pointRelayCopy, copies
	}
	w.set(func() { w.given[topic] = append(w.given[topic], items) })
	answers := make(chan []chatv1.AppendResult, 2) // it can come twice
	give := func() error {
		now := ctx
		if ctx.Err() != nil { // nobody waits for it any more, and it comes all the same
			late, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			now = late
		}
		w.add(point, 1)
		if !w.isMaster(l.m) {
			w.add("given by an old master", 1)
		}
		answers <- l.Router.Append(now, items)
		return nil
	}
	err := throughErr(l.m, items[0].UserId, []string{point}, func() error {
		// The copies for a group wait before somebody reads who is in it: see relayMembers.
		group := items[0].Entry.GetMessage().GetChat().GetKind() == commonv1.ChatKind_CHAT_KIND_GROUP
		switch {
		case !group && !w.goesOn(ctx, topic):
			return ctx.Err()
		case w.relayLoses(topic):
			return errGone
		case w.faults == nil:
			return give()
		}
		return w.faults.carry(point, true, give)
	})
	if err != nil {
		return make([]chatv1.AppendResult, len(items)) // nobody knows
	}
	return <-answers
}

// relayMembers is how a relay reads who is in a group.
type relayMembers struct{ w *world }

// AllMembers implements events.Members.
func (r relayMembers) AllMembers(ctx context.Context, group string, atLeast int64) (access.GroupAcl, error) {
	if group == nobodys {
		r.w.mu.Lock()
		full := r.w.full
		r.w.mu.Unlock()
		select {
		case <-full:
		case <-ctx.Done():
		}
		return access.GroupAcl{}, errors.New("this copy only took a place")
	}
	if !r.w.goesOn(ctx, copies) {
		return access.GroupAcl{}, ctx.Err()
	}
	return r.w.members.AllMembers(ctx, group, atLeast)
}

// goesOn waits if a scenario holds the topic back, until it is released. false: the
// time of the call is over.
func (w *world) goesOn(ctx context.Context, topic string) bool {
	w.mu.Lock()
	if w.holdBack != topic {
		w.mu.Unlock()
		return true
	}
	released := make(chan struct{})
	w.onHold = append(w.onHold, released)
	w.mu.Unlock()
	select {
	case <-released:
		return true
	case <-ctx.Done():
		w.set(func() { w.onHold = slices.DeleteFunc(w.onHold, func(c chan struct{}) bool { return c == released }) })
		return false
	}
}

// relayLoses reports whether this call of a relay gets lost: see forgetNext.
func (w *world) relayLoses(topic string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.loseNext[topic] == 0 {
		return false
	}
	w.loseNext[topic]--
	w.n["lost by the relay"]++
	w.noted(event{what: "the relay", fault: "loses a call with " + topic})
	return true
}

func (w *world) isMaster(m *master) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, now := range w.masters {
		if now == m {
			return true
		}
	}
	return false
}

// mergeTicks is events.MergeTicks. The write that saves the entry is a point.
func (w *world) mergeTicks(entries []*chatv1.LogEntry) *chatv1.LogEntry {
	e := events.MergeTicks(entries)
	w.set(func() { w.gathered[e.EntryId] = true })
	return e
}

func (w *world) hasGathered(p userlog.PlainWrite) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.ContainsFunc(p.Entries, func(e *chatv1.LogEntry) bool { return w.gathered[e.EntryId] })
}

// wayOf is the point at which the copies or ticks of a topic leave the server of their
// task. It is also the name of their number in the counts.
func (s *scene) wayOf(topic string) string {
	switch {
	case !s.setting.relayed():
		return "kafka " + topic
	case topic == copies:
		return pointRelayCopy
	}
	return pointRelayTick
}

// giveAgain repeats everything that the relays have given, as calls that come late.
func (s *scene) giveAgain(topic string) {
	s.mu.Lock()
	list := slices.Clone(s.given[topic])
	s.mu.Unlock()
	if len(list) == 0 {
		s.t.Errorf("the relays have given nothing of %s", topic)
	}
	for _, items := range list {
		s.calls.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			s.running().router.Append(ctx, items)
		})
	}
}

// nobodys is a group that is only in the copies that fill a relay.
const nobodys = "nobody's"

// noKafka takes nothing.
type noKafka struct{}

func (noKafka) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	promise(r, errors.New("there is no Kafka here"))
}

// fillRelays takes all places in the relays of all masters, so that what comes now goes
// to Kafka, until free is called. That must be before the first of these copies gives up,
// after 15 seconds.
func (s *scene) fillRelays() (free func()) {
	full := make(chan struct{})
	s.mu.Lock()
	s.full = full
	masters := slices.Collect(maps.Values(s.masters))
	s.mu.Unlock()
	batch := make([]userlog.Task, 1024)
	for i := range batch {
		batch[i] = userlog.Task{Key: fmt.Sprint(i), Report: true, TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Copy{Copy: &chatv1.CopyTask{
			Message: &chatv1.Message{}, Target: &chatv1.CopyTask_Group{Group: &chatv1.GroupCopy{GroupId: nobodys}},
		}}}}
	}
	fill := func(tasks *events.Tasks, batch []userlog.Task) {
		for taken := len(batch); taken == len(batch); {
			places, _ := tasks.Send(context.Background(), userlog.UserID(uuid.Max), batch) // the error is that the relay is full
			taken = len(places)
		}
	}
	var all []*events.Tasks
	for _, m := range masters {
		tasks := events.NewTasks(noKafka{}, tel())
		tasks.Use(m.relay)
		fill(tasks, batch)
		all = append(all, tasks)
	}
	s.calls.Go(func() { // the tries that were under way give their places back
		for {
			select {
			case <-full:
				return
			case <-time.After(10 * time.Millisecond):
			}
			for _, tasks := range all {
				fill(tasks, batch[:1])
			}
		}
	})
	return func() { close(full) }
}

// whileFull is meanwhile, and after ten seconds the relays are full for a while. Before
// and after that they give everything. So the point, which is a record in Kafka, is the
// moment of a change: the copies of a person are in both ways then.
func (s *scene) whileFull(point string, how change) {
	s.calls.Go(func() {
		time.Sleep(10 * time.Second)
		free := s.fillRelays()
		time.Sleep(12 * time.Second)
		free()
	})
	s.meanwhile(point, how)
	n := s.counted()
	for _, way := range []string{pointRelayCopy, pointRelayTick, "kafka " + copies, "kafka " + receipts} {
		if n[way] == 0 {
			s.t.Errorf("nothing went the way %q", way)
		}
	}
}

// goesWrong is what can happen to one call.
var goesWrong = []string{"is lost", "works without an answer", "arrives late"}

// twins are scenarios about what waits in Kafka, played once more with the relay in its
// place.
func twins(of []scenario, names ...string) (list []scenario) {
	for _, name := range names {
		i := slices.IndexFunc(of, func(c scenario) bool { return strings.HasPrefix(c.name, name+" ") })
		if i < 0 {
			panic("there is no scenario " + name)
		}
		c := of[i]
		c.name += ", in the relay"
		list = append(list, c)
	}
	return list
}

// relayCases are played with the relay, whatever the flags say. The crashes at its points
// are in TestCrashPoints.
var relayCases = fast(slices.Concat(
	twins(scenarios, "04", "10", "14", "15", "18", "19", "44", "45", "45b"),
	twins(matrix, "M08 the", "J17"),
	each("K01 the first copy for a website ", goesWrong, func(s *scene, how string) {
		s.connect(s.web(s.asha))
		time.Sleep(time.Second)
		s.goWrong(pointRelayCopy, pointRelayCopy, how)
		s.write(3)
	}),
	each("K02 the first copy for a group ", goesWrong, func(s *scene, how string) {
		_, users := s.people(10, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		s.goWrong(pointRelayCopy, pointRelayCopy, how)
		for range 3 {
			s.say(s.asha, userlog.Group(group))
		}
	}),
	each("K03 the first tick ", goesWrong, func(s *scene, how string) {
		s.goWrong(pointRelayTick, pointRelayTick, how)
		s.write(3)
	}),
	each("K04 the tick of a message that was read ", goesWrong, func(s *scene, how string) {
		m := s.write(3)[2]
		time.Sleep(5 * time.Second)
		s.goWrong(pointRelayTick, pointRelayTick, how)
		s.read(s.ravi.phone, m)
	}),
	each("K05 the write of gathered ticks ", goesWrong, func(s *scene, how string) {
		_, users := s.people(20, false)
		group := s.group(append(users, s.asha.user)...)
		time.Sleep(time.Second)
		s.goWrong(pointGathered, "store", how)
		for range 3 {
			s.say(s.asha, userlog.Group(group))
		}
	}),
	crashes("K06 crash before the relay gives a tick", "before "+pointRelayTick),
	crashes("K07 crash after the relay has given a tick, before it is noted", "after "+pointRelayTick),
	each("K08 a server stops for a minute and goes on, ", around(pointRelayCopy, pointRelayTick, pointGathered), func(s *scene, point string) {
		s.meanwhile(point, pausedMinute)
	}),
	for_(func(s setting) bool { return s.bk }, each("K09 a server stops for a minute and goes on, ", around(pointProof), func(s *scene, point string) {
		s.meanwhile(point, pausedMinute)
	})),
	each("K10 the relay is full, and a server is killed, ", around("kafka "+copies, "kafka "+receipts), func(s *scene, point string) {
		s.whileFull(point, killed)
	}),
	each("K11 the relay is full, and a server is paused and replaced, ", around("kafka "+copies, "kafka "+receipts), func(s *scene, point string) {
		s.whileFull(point, pausedLong)
	}),
))

// goWrong lets the first call to a place go wrong that comes after a point.
func (s *scene) goWrong(point, place, how string) {
	s.at("before "+point, func(*master) { s.set(func() { s.faults.next[place] = how }) })
}

// TestRelay plays what can go wrong between the servers when they give copies and ticks
// to the logs themselves.
func TestRelay(t *testing.T) {
	t.Parallel()
	for _, s := range modes {
		for _, c := range relayCases {
			if s.Journal && (c.only == nil || c.only(s.setting)) { // the relay needs the journal
				t.Run(s.name+"/"+c.name, func(t *testing.T) { t.Parallel(); c.run(t, s.setting) })
			}
		}
	}
}
