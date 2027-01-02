package simulation

import (
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

// The names of the exact moments at which a scenario can stop, kill or pause a
// server: "before " or "after " and one of these. Before means that nothing has
// happened yet, after means that it has happened outside, and that the server
// does not know it yet. The older names (message, ticks, ack, tasks, progress and
// "kafka <topic>") say the same with the content of a write.
const (
	pointClaim    = "claim"            // a server becomes the owner of a user
	pointLoad     = "load"             // it reads what the user has
	pointAppend   = "append"           // a message is accepted
	pointAnswer   = "answer"           // the sender hears that it is saved
	pointHint     = "hint"             // a user may have unfinished work
	pointRefill   = "refill"           // numbers are set aside
	pointPlain    = "plain write"      // any write without a condition
	pointConfirm  = "confirm"          // the look at ZooKeeper
	pointPublish  = "publish"          // a record of any topic goes to Kafka
	pointPush     = "push"             // entries go to a device
	pointCursor   = "cursor"           // what a device has confirmed is saved
	pointFinished = "finished numbers" // which work is done is saved
	pointIDs      = "id rows"          // an id counts as known from now on
	pointDelete   = "delete"           // messages, ticks or finished work are deleted
	pointCopy     = "copy"             // the copy of a message gets into a log, with the journal
	pointReport   = "report"           // a worker says who has a copy or a tick, with the journal
	pointDirect   = "direct try"       // a master gives them itself, with the journal

	// Only with the relay, or with a store that proves who the master is.
	pointRelayCopy = "relay copy"     // the relay gives a copy to the logs
	pointRelayTick = "relay tick"     // the relay gives the ticks of a moment to the logs
	pointGathered  = "gathered ticks" // ticks from several servers get into a log as one entry
	pointProof     = "proof write"    // an empty write that only shows who the master is
)

// pointsOf returns the names of a batch.
func pointsOf(b *userlog.Batch, refill bool) []string {
	names := []string{contentOf(b)}
	has := map[string]bool{}
	for _, r := range b.Puts {
		switch r.Body.(type) {
		case *chatv1.IdRow:
			has[pointIDs] = true
		case *chatv1.DeviceRow:
			has[pointCursor] = true
		}
	}
	has[pointAppend] = names[0] == "message"
	has[pointDelete] = len(b.Deletes) > 0 || b.DeleteMessagesUpTo > 0
	has[pointRefill] = refill
	return append(names, listed(has)...)
}

// pointsOfPlain returns the names of a write without a condition.
func pointsOfPlain(w userlog.PlainWrite, journal bool) []string {
	if journal {
		return pointsOfJournal(w)
	}
	names := []string{"progress"}
	switch {
	case len(w.Entries) > 0:
		names[0] = "ticks"
	case len(w.Finished) > 0:
		names[0] = "tasks"
	}
	return append(names, listed(map[string]bool{
		pointPlain: true, pointCursor: len(w.Confirmed) > 0, pointFinished: len(w.Finished) > 0, pointDelete: w.DeleteEntriesTo > 0,
	})...)
}

func listed(has map[string]bool) (names []string) {
	for _, name := range []string{pointAppend, pointRefill, pointPlain, pointCursor, pointFinished, pointIDs, pointDelete} {
		if has[name] {
			names = append(names, name)
		}
	}
	return names
}

// through does something with the world outside for a user, and passes the points
// before and after it.
func through[T any](m *master, u string, names []string, call func() (T, error)) (T, error) {
	for _, name := range names {
		m.w.reach("before "+name, m)
	}
	return outside(m, func() (T, error) {
		answer, err := call()
		e := event{server: m.at.addr, what: names[0], user: u}
		if err != nil {
			e.fault = err.Error()
		}
		m.w.note(e)
		for _, name := range names {
			m.w.reach("after "+name, m)
		}
		return answer, err
	})
}

func throughErr(m *master, u string, names []string, call func() error) error {
	_, err := through(m, u, names, func() (struct{}, error) { return struct{}{}, call() })
	return err
}

// refills reports whether a batch sets numbers aside. One that does not raises
// the number only by what it holds.
func (w *world) refills(u userlog.UserID, b *userlog.Batch) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return b.Static.LogSeq > w.logSeq[u]+int64(len(b.Puts))+1
}

// accepts returns the master on a server that saves the message of a request, or
// nil: then the server passes it on, or it is another request.
func (w *world) accepts(s *server, request proto.Message) *master {
	r, ok := request.(*chatv1.SendRequest)
	if !ok {
		return nil
	}
	owner := r.GetSender().GetUserId()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.groups[r.GetChat().GetId()] == nil {
		owner = r.GetChat().GetId()
	}
	u, err := userlog.ParseID[userlog.UserID](owner)
	if err != nil {
		return nil
	}
	id := w.shardOf(u)
	for _, m := range []*master{w.masters[id], w.old[id]} {
		if m != nil && m.at == s && !m.dead {
			return m
		}
	}
	return nil
}
