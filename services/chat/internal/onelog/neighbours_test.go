package onelog

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	copies   = "copies"
	receipts = "receipts"
	others   = "others"
)

// neighbour is the log of somebody else. Its fields are guarded by world.mu.
type neighbour struct {
	id    string
	away  time.Time // until then nobody can write into it
	has   map[string]bool
	last  map[string]int64            // highest source_seq, by group
	ticks map[line]*commonv1.Position // delivered, by the group in which it sent, or ""
	reads map[line]*commonv1.Position
}

// neighbour returns the log of a user, and makes it if it is new.
func (w *world) neighbour(id string) *neighbour {
	n := w.around[id]
	if n == nil {
		n = &neighbour{id: id, has: map[string]bool{}, last: map[string]int64{},
			ticks: map[line]*commonv1.Position{}, reads: map[line]*commonv1.Position{}}
		w.around[id] = n
	}
	return n
}

// topic is a topic of Kafka with one partition, and the worker that reads it.
type topic struct {
	records []userlog.Task // guarded by world.mu
	done    int            // the worker has read past so many
	stuck   time.Time
	more    chan struct{}
}

func topicOf(t userlog.Task) string {
	switch t.Work.(type) {
	case *chatv1.TaskRow_Copy:
		return copies
	case *chatv1.TaskRow_Receipts:
		return receipts
	}
	return others
}

// Send implements actor.TaskSender: Kafka.
func (s *server) Send(_ context.Context, _ userlog.UserID, tasks []userlog.Task) (map[string]actor.Place, error) {
	w := s.w
	w.mu.Lock()
	for _, t := range tasks {
		w.checkTick(t)
	}
	w.mu.Unlock()
	taken := map[string]actor.Place{}
	_, err := call(s, "kafka", func() (struct{}, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		for i, t := range tasks {
			if w.rare > 0 && i > 0 && w.rnd.IntN(4*w.rare) == 0 {
				return struct{}{}, errors.New("Kafka has taken only some")
			}
			name := topicOf(t)
			w.note("%s gives task %s of %s to Kafka, report %v", s.name, t.Key, name, t.Report)
			place := actor.Place{Topic: name}
			if topic := w.kafka[name]; topic != nil {
				place.Offset = int64(len(topic.records))
				topic.records = append(topic.records, t)
				select {
				case topic.more <- struct{}{}:
				default:
				}
			} else {
				w.pushed[t.GetPush().GetCommand().GetMessage().GetMessageId()] = true
			}
			taken[t.Key] = place
		}
		return struct{}{}, nil
	})
	if errors.Is(err, actor.ErrUnknown) { // nothing is known about any of them
		return nil, errors.New("Kafka does not answer")
	}
	return taken, err
}

// Passed implements actor.TaskSender.
func (s *server) Passed(p actor.Place) (passed, known bool) {
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	topic := s.w.kafka[p.Topic]
	if topic == nil || time.Now().Before(s.w.down["kafka"]) {
		return false, false
	}
	return int64(topic.done) > p.Offset, true
}

// Give implements actor.TaskSender: a direct try.
func (s *server) Give(_ context.Context, _ userlog.UserID, t userlog.Task) ([]string, error) {
	w := s.w
	w.mu.Lock()
	w.checkTick(t)
	w.mu.Unlock()
	left, err := call(s, "give", func() ([]string, error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.give(t), nil
	})
	if err != nil {
		return nil, errors.New("no answer from the other logs")
	}
	return left, nil
}

// give tries once for everybody who needs a copy or ticks. It returns those who
// are still without. w.mu is held.
func (w *world) give(t userlog.Task) (left []string) {
	var targets []string
	c := t.GetCopy()
	switch {
	case c.GetGroup() != nil:
		targets = w.members
	case c != nil:
		targets = []string{c.Message.SenderId}
	default:
		targets = []string{t.GetReceipts().ToUserId}
	}
	if t.Left != nil {
		targets = t.Left
	}
	for _, id := range targets {
		n := w.neighbour(id)
		if time.Now().Before(n.away) || w.rare > 0 && w.rnd.IntN(w.rare) == 0 {
			left = append(left, id)
			continue
		}
		if c == nil {
			for _, r := range t.GetReceipts().Receipts {
				kept := n.ticks
				if r.Kind == chatv1.ReceiptKind_RECEIPT_KIND_READ {
					kept = n.reads
				}
				raise(kept, line{id, groupOf(r.Chat)}, r.UpTo)
			}
			continue
		}
		message := c.Message.MessageId
		if n.has[message] {
			continue
		}
		if after := cmp.Or(t.After, c.AfterMessageId); after != "" && !n.has[after] {
			left = append(left, id)
			continue
		}
		chat := c.GetGroup().GetGroupId()
		if last := n.last[chat]; c.SourceSeq < last {
			w.wrong("%s got the copy with source seq %d after %d", short(id), c.SourceSeq, last)
		}
		n.has[message], n.last[chat] = true, c.SourceSeq
	}
	return left
}

// work is the worker of a topic.
func (w *world) work(topic *topic) {
	for {
		w.mu.Lock()
		if topic.done == len(topic.records) {
			w.mu.Unlock()
			select {
			case <-topic.more:
				continue
			case <-w.ctx.Done():
				return
			}
		}
		t, stuck := topic.records[topic.done], time.Until(topic.stuck)
		lost := t.Report && w.rare > 0 && w.rnd.IntN(4*w.rare) == 0 // by Kafka
		again := w.rare > 0 && w.rnd.IntN(4*w.rare) == 0
		w.mu.Unlock()
		if stuck > 0 && !w.sleep(stuck) || !w.sleep(w.between(time.Millisecond, 10*time.Millisecond)) {
			return
		}
		if !lost && !w.handle(t) {
			return
		}
		if again {
			continue
		}
		w.mu.Lock()
		topic.done++
		w.mu.Unlock()
	}
}

// handle does one record. With Report the worker tries once and tells the master
// who is left. Otherwise it tries until everybody has it.
func (w *world) handle(t userlog.Task) (goOn bool) {
	for {
		w.mu.Lock()
		left := w.give(t)
		if t.Report {
			event := t.GetCopy().GetMeta().GetEventId()
			if event == "" {
				event = t.GetReceipts().GetMeta().GetEventId()
			}
			w.note("report for task %s: %d are left", t.Key, len(left))
			s, lost := w.newest, w.rare > 0 && w.rnd.IntN(2*w.rare) == 0
			w.mu.Unlock()
			if !lost && !s.isDead() {
				s.actors.Settle(w.owner, []actor.Report{{EventID: event, Left: left}})
			}
			return true
		}
		w.mu.Unlock()
		if len(left) == 0 {
			return true
		}
		t.Left = slices.Clone(left)
		if !w.sleep(w.between(100*time.Millisecond, time.Second)) {
			return false
		}
	}
}
