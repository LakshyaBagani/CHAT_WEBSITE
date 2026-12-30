package simulation

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// What a world has for the journal: reports of the workers, direct tries of the
// masters, the committed offsets of Kafka, and the count of heavy writes.

// settler tells the masters what became of their tasks, from one of the servers.
type settler struct{ w *world }

func (s settler) Settle(ctx context.Context, done []*chatv1.Settled) {
	w := s.w
	if len(done) == 0 {
		return
	}
	source := w.ownerOf(done[0].UserId)
	w.reach("before "+pointReport, source)
	at := w.running()
	tell := func() error {
		at.router.Settle(ctx, done)
		if source != nil && source.at == at { // otherwise it comes with a call: see line
			w.reported(done)
		}
		return nil
	}
	w.add("report", len(done))
	if w.faults != nil {
		_ = w.faults.carry("report", true, tell)
		return
	}
	_ = tell()
}

func (w *world) reported(done []*chatv1.Settled) {
	if len(done) > 0 {
		w.reach("after "+pointReport, w.ownerOf(done[0].UserId))
	}
}

// ownerOf returns the master of a user, or nil.
func (w *world) ownerOf(user string) *master {
	u, err := userlog.ParseID[userlog.UserID](user)
	if err != nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.masters[w.shardOf(u)]
}

// sender is the way of a master's tasks.
type sender struct {
	*events.Tasks
	m *master
}

// Give implements actor.TaskSender.
func (s sender) Give(ctx context.Context, u userlog.UserID, t userlog.Task) ([]string, error) {
	s.m.w.add("direct try", 1)
	if t.Left == nil {
		s.m.w.add("direct try for everybody", 1)
	}
	s.m.w.add("asked directly", len(t.Left))
	return through(s.m, u.String(), []string{pointDirect}, func() ([]string, error) { return s.Tasks.Give(ctx, u, t) })
}

var _ actor.TaskSender = sender{}

// askKafka says how far the workers have come.
func (s *server) askKafka(_ context.Context, topic, _ string) (map[int32]events.Progress, error) {
	if err := s.step(); err != nil {
		return nil, err
	}
	s.w.sleep(time.Millisecond, 5*time.Millisecond)
	all := map[int32]events.Progress{}
	err := s.w.faults.carryIf("kafka", func() error {
		s.w.mu.Lock()
		defer s.w.mu.Unlock()
		for i, p := range s.w.topics[topic].parts {
			all[int32(i)] = events.Progress{Next: int64(p.saved), End: int64(len(p.records))}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return all, s.step()
}

// carryIf is carry for a world that perhaps has no faults.
func (f *faults) carryIf(where string, do func() error) error {
	if f == nil {
		return do()
	}
	return f.carry(where, false, do)
}

// use is what a number was used for.
type use struct {
	entry string
	heavy bool
}

// numbered notes the numbers of a write without a condition. Whatever becomes of
// it, nobody may use them again.
func (w *world) numbered(u userlog.UserID, p userlog.PlainWrite) {
	w.mu.Lock()
	defer w.mu.Unlock()
	last := int64(0)
	for _, e := range p.Entries {
		w.number(u, e, false)
		if e.Seq <= last {
			w.t.Errorf("the numbers of a write do not grow: %d after %d", e.Seq, last)
		}
		last = e.Seq
	}
}

// number notes the number of an entry. w.mu is held.
func (w *world) number(u userlog.UserID, e *chatv1.LogEntry, heavy bool) {
	if w.used[u] == nil {
		w.used[u] = map[int64]use{}
	}
	if before, again := w.used[u][e.Seq]; again {
		w.suspect(u.String()+" "+e.EntryId, time.Now())
		w.t.Errorf("number %d of %s is used twice: for %s (heavy: %t), and for %s (heavy: %t)", e.Seq, u, before.entry, before.heavy, e.EntryId, heavy)
	}
	w.used[u][e.Seq] = use{e.EntryId, heavy}
	if e.PrevSeq == nil || e.GetPrevSeq() >= e.Seq {
		w.t.Errorf("entry %d of %s names %v as the one before it", e.Seq, u, e.PrevSeq)
	}
}

// applied is called for each heavy write that is saved.
func (w *world) applied(u userlog.UserID, b *userlog.Batch) {
	w.mu.Lock()
	defer w.mu.Unlock()
	kinds := map[string]bool{}
	for _, r := range b.Puts {
		switch body := r.Body.(type) {
		case *chatv1.LogEntry:
			w.number(u, body, true)
		case *chatv1.TaskRow:
			if body.GetCopy() != nil {
				kinds["message"] = true
			}
		case *chatv1.DeviceRow:
			kinds["device"] = true
		case *chatv1.HiddenRow:
			kinds["hidden"] = true
		}
	}
	kind := "other"
	switch {
	case kinds["message"]:
		kind = "message"
	case kinds["hidden"]:
		kind = "hidden"
	case kinds["device"]:
		kind = "device"
	case len(b.Puts) == 0 && b.Static.DevicesCheckedAtMs > time.Now().Add(-time.Minute).UnixMilli():
		kind = "daily check"
	case b.Static.LogSeq >= w.logSeq[u]+500: // it sets numbers aside
		kind = "numbers"
	}
	w.n["heavy: "+kind]++
	if kind == "other" {
		w.noted(event{what: "a heavy write", fault: fmt.Sprintf("without a message or anything rare: %d rows, %d deletes", len(b.Puts), len(b.Deletes)), user: u.String()})
	}
}

// pointsOfJournal is pointsOfPlain with the journal: one write can have everything.
func pointsOfJournal(w userlog.PlainWrite) (names []string) {
	has := map[string]bool{pointPlain: true, pointCursor: len(w.Confirmed)+len(w.Groups) > 0, "ack": len(w.Confirmed) > 0, pointIDs: len(w.IDs) > 0,
		pointDelete: len(w.Burnt) > 0 || w.DeleteEntriesTo > 0 || w.DeleteTasksTo != "" || w.DeleteMessagesTo > 0 || w.DeleteLogTasksTo != ""}
	for _, e := range w.Entries {
		if e.GetMessage() != nil {
			has[pointCopy] = true
		} else if e.GetReceipts() != nil {
			has["ticks"] = true
		}
	}
	for _, work := range []userlog.Work{userlog.WorkCopy, userlog.WorkReceipts, userlog.WorkMediaLink, userlog.WorkPush, userlog.WorkDelivered} {
		if w.Finished[work] > 0 {
			has["tasks"], has[pointFinished] = true, true
		}
	}
	for _, name := range []string{pointCopy, "ticks", "ack", "tasks", pointIDs, pointDelete, pointPlain, pointCursor, pointFinished} {
		if has[name] {
			names = append(names, name)
		}
	}
	return names
}

// scatters reports whether the next plain write reaches one replica only.
func (w *world) scatters() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.faults == nil || !w.setting.Journal {
		return false
	}
	if w.faults.next["plain"] != "" {
		delete(w.faults.next, "plain")
		return true
	}
	return !w.faults.healed && w.rnd.IntN(w.faults.rare) == 0
}

// scatter saves a plain write on one replica, without an answer. A read of a table
// finds its part there or not, until Cassandra repairs the others. So the parts
// become visible one after the other.
func (w *world) scatter(u userlog.UserID, p userlog.PlainWrite) error {
	w.set(func() {
		w.n["cassandra has it on one replica"]++
		w.noted(event{what: "cassandra", fault: "has a plain write on one replica only", user: u.String()})
	})
	for _, part := range []userlog.PlainWrite{
		{DeleteMessagesTo: p.DeleteMessagesTo, DeleteLogTasksTo: p.DeleteLogTasksTo},
		{Entries: p.Entries, Burnt: p.Burnt, DeleteEntriesTo: p.DeleteEntriesTo},
		{IDs: p.IDs},
		{Tasks: p.Tasks, DeleteTasksTo: p.DeleteTasksTo},
		{Finished: p.Finished},
		{Confirmed: p.Confirmed},
		{Groups: p.Groups},
	} {
		if !part.Empty() {
			w.calls.Go(func() {
				if w.random(2) == 0 {
					w.sleep(0, 40*time.Second)
				}
				_ = w.store.WritePlain(context.Background(), u, part)
			})
		}
	}
	w.sleep(0, 2*time.Second)
	return actor.ErrUnknown
}

// amidLoad stops a load between its reads now and then, so that writes of an old
// master, or the late part of a write, land there.
func (w *world) amidLoad(string) {
	w.mu.Lock()
	stops := w.faults != nil && !w.faults.healed && w.rnd.IntN(4) == 0
	if stops {
		w.n["cassandra load stopped between its reads"]++
	}
	w.mu.Unlock()
	if stops {
		w.sleep(0, 2*time.Second)
	}
}

// redisIsEmpty says that Redis has lost everything and is not filled again yet.
// w.mu is held.
func (w *world) redisIsEmpty() bool { return time.Now().Before(w.noRedis) }

// emptyRedis takes everything away that Redis has. The Connection servers write
// their devices again within half a minute, and tell Chat.
func (w *world) emptyRedis() {
	wait := w.between(5*time.Second, 30*time.Second)
	w.set(func() {
		w.noRedis = time.Now().Add(wait)
		w.n["redis emptied"]++
		w.noted(event{what: "redis", fault: "loses everything"})
	})
	w.calls.Go(func() {
		time.Sleep(wait)
		for i := range shardCount {
			w.attachAgain(shardID(i))
		}
	})
}

// orphan leaves a shard without a master for a while.
func (w *world) orphan(id shardroute.ShardID, wait time.Duration) {
	f := w.faults
	w.mu.Lock()
	m := w.masters[id]
	if f.busy[id] {
		w.mu.Unlock()
		return
	}
	f.busy[id], m.dead = true, true
	w.n["master missing"]++
	w.noted(event{server: m.at.addr, what: "master of " + string(id), fault: fmt.Sprintf("is gone, and nobody takes over for %v", wait)})
	w.mu.Unlock()
	w.calls.Go(m.registry.Close)
	time.Sleep(wait)
	w.takeOver(id)
	w.set(func() { f.busy[id] = false })
}

// moreTrouble is what only the journal must survive, or what is new with it.
func (w *world) moreTrouble() {
	topic := []string{copies, receipts}[w.random(2)]
	for_ := func(d time.Duration, what string, on, off func()) {
		w.set(func() { on(); w.noted(event{what: what, fault: fmt.Sprintf("begins, for %v", d)}) })
		w.calls.Go(func() { time.Sleep(d); w.set(off) })
	}
	switch w.random(8) {
	case 0:
		w.forgetNext(topic, 1+w.random(3))
	case 1:
		w.forgetEnd(topic)
	case 2:
		w.forgetTopic(topic)
	case 3:
		id, wait := shardID(w.random(shardCount)), w.between(10*time.Second, time.Minute)
		w.calls.Go(func() { w.orphan(id, wait) })
	case 4:
		w.emptyRedis()
	case 5:
		d, slow := w.between(time.Second, 20*time.Second), w.between(0, 3*time.Second)
		where := []string{"zookeeper", "kafka"}[w.random(2)]
		for_(d, where+" is slow", func() { w.faults.slowed(where, slow) }, func() { w.faults.slowed(where, 0) })
	case 6:
		where := []string{"zookeeper", "kafka"}[w.random(2)]
		for_(w.between(time.Second, 20*time.Second), where+" is away", func() { w.faults.down = where }, func() { w.faults.down = "" })
	case 7:
		s := w.servers[w.random(serverCount)]
		w.calls.Go(func() { w.faults.changeServer(s, pausedMinute) })
	}
}

// slowed makes a place slow. w.mu is held.
func (f *faults) slowed(where string, by time.Duration) {
	if f.slow == nil {
		f.slow = map[string]time.Duration{}
	}
	f.slow[where] = by
}

// checkJournal is called when everybody has been idle for long: nothing may be
// left that a later master would have to do or to clean up.
func (w *world) checkJournal(users []userlog.UserID) {
	w.t.Helper()
	for _, u := range users {
		rows := w.store.Plain(u)
		for key, t := range rows.Tasks {
			// After a takeover, the row of a finished tick above the highest entry stays
			// until the next entry: only that one shows that the row is not needed.
			seq := must(strconv.ParseInt(key[:16], 16, 64))
			if t.GetReceipts() == nil || seq > rows.Finished[userlog.WorkReceipts] || seq <= w.highest(u) {
				w.t.Errorf("task %s is left in plain_tasks of %s, finished up to %v", key, u, rows.Finished)
			} else {
				w.add("finished ticks left", 1)
			}
		}
		highest := int64(0)
		for _, seq := range rows.Confirmed {
			highest = max(highest, seq)
		}
		if told := rows.Finished[userlog.WorkDelivered]; told < highest {
			w.t.Errorf("the devices of %s have everything up to %d, and the ticks are told up to %d", u, highest, told)
		}
		w.checkProgress(u)
		w.mu.Lock()
		var ids []string
		for _, d := range w.devices {
			if d.user == u.String() {
				for id, m := range d.got {
					if !w.setting.shared || m.Chat.GetKind() != commonv1.ChatKind_CHAT_KIND_GROUP || m.SenderId == d.user {
						ids = append(ids, id)
					}
				}
			}
		}
		w.mu.Unlock()
		if unknown := slices.DeleteFunc(ids, func(id string) bool { return w.store.Knows(u, id) }); len(unknown) > 0 {
			w.t.Errorf("%s has %d messages whose ids are not saved: a repeat would come twice", u, len(unknown))
			w.set(func() { w.suspect(u.String() + " " + unknown[0]) })
		}
	}
	n := w.counted()
	w.t.Logf("heavy writes: %d for %d messages, %d for devices, %d hidden, %d numbers, %d other, %d claims; %d plain writes, %d reports, %d direct tries",
		n["heavy: message"], w.messages(), n["heavy: device"], n["heavy: hidden"], n["heavy: numbers"], n["heavy: other"], n["claim"], n["ordinary"], n["report"], n["direct try"])
}

// highest is the highest number of an entry that a device of somebody has.
func (w *world) highest(u userlog.UserID) (seq int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, d := range w.devices {
		if d.user == u.String() {
			seq = max(seq, d.saved)
		}
	}
	return seq
}

func (w *world) messages() int { w.mu.Lock(); defer w.mu.Unlock(); return len(w.sent) }

// journalWritten is false until the actors have the journal.
func journalWritten() (yes bool) {
	defer func() { yes = recover() == nil }()
	s := userlog.NewState(userlog.UserID{}, userlog.Limits{Split: journal.Split}, userlog.Static{}, userlog.Loaded{}, time.Now())
	s.NewPlain(time.Now())
	return true
}
