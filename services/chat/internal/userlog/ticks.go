package userlog

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
)

// Double ticks of the journal. When the acks of a write are saved, the senders of
// everything that is newly confirmed get their ticks. These tasks are only in
// memory, in rounds. Saved is only the seq up to which all are told: the one before
// the first round that is not over. After a crash the rest is made again from the
// entries, which is harmless: a sender can get the same position twice.

// maxRounds are the rounds that can be open. Then the next one waits, and covers
// more.
const maxRounds = 64

// tickRounds holds the rounds that are not over, the oldest first.
type tickRounds struct {
	made   int64
	rounds []tickRound
	tasks  int
	size   int
}

type tickRound struct {
	after int64  // the ticks of everything up to here are in earlier rounds
	open  []Task // by key; never empty
}

// newTickRounds begins after a load. The ticks of everything up to told are told.
func newTickRounds(told int64) tickRounds { return tickRounds{made: told} }

// madeTo is the seq up to which ticks were made, and toldTo the one up to which all
// of them are told.
func (r *tickRounds) madeTo() int64 { return r.made }
func (r *tickRounds) toldTo() int64 {
	if len(r.rounds) > 0 {
		return r.rounds[0].after
	}
	return r.made
}

// full reports whether another round must wait.
func (r *tickRounds) full() bool { return len(r.rounds) >= maxRounds }

// add makes the next round, for everything after the last one up to upTo, and gives
// the tasks their keys. It is over at once if nobody needs a tick.
func (r *tickRounds) add(upTo int64, tasks []Task) {
	if upTo <= r.made {
		return
	}
	if len(tasks) > 0 {
		open := slices.Clone(tasks)
		for i := range open {
			// '~' sorts after the keys of saved tasks. The result of a task can come
			// after the state was loaded again, and rounds begin anew. With the id in
			// the key it can only end a task that says the same.
			open[i].Key = "~" + SeqKey(upTo) + ":" + open[i].GetReceipts().GetMeta().GetEventId()
			r.size += tickSize(open[i])
		}
		slices.SortFunc(open, func(a, b Task) int { return strings.Compare(a.Key, b.Key) })
		r.tasks += len(open)
		r.rounds = append(r.rounds, tickRound{after: r.made, open: open})
	}
	r.made = upTo
}

// finish ends a task. It reports false if it is none of the open ones.
func (r *tickRounds) finish(key string) bool {
	for i := range r.rounds {
		round := &r.rounds[i]
		at, found := slices.BinarySearchFunc(round.open, key, func(t Task, key string) int { return strings.Compare(t.Key, key) })
		if !found {
			continue
		}
		r.tasks--
		r.size -= tickSize(round.open[at])
		if round.open = slices.Delete(round.open, at, at+1); len(round.open) == 0 {
			r.rounds = slices.Delete(r.rounds, i, i+1)
		}
		return true
	}
	return false
}

// open returns the tasks that are not finished, in order. Their keys sort after all
// saved ones. In the life of an actor, the same key always means the same ticks.
func (r *tickRounds) open() []Task {
	list := make([]Task, 0, r.tasks)
	for _, round := range r.rounds {
		list = append(list, round.open...)
	}
	return list
}

// count and bytes are those of the open tasks.
func (r *tickRounds) count() int { return r.tasks }
func (r *tickRounds) bytes() int { return r.size }

func tickSize(t Task) int { return proto.Size(t.TaskRow) + rowOverhead }

// TicksDue returns the range (after, upTo] of entries that need double ticks now.
// Those up to readUpTo are not in memory and must be read from both tables; see
// InGap. It is empty if after >= upTo.
func (s *State) TicksDue() (after, upTo, readUpTo int64) { return s.ticksDue(s.deliveredTo()) }

func (s *State) ticksDue(delivered int64) (after, upTo, readUpTo int64) {
	made := s.journal.rounds.madeTo()
	if s.Deleted || delivered <= made || s.journal.rounds.full() {
		return made, made, made
	}
	return made, delivered, max(made, min(delivered, s.tailFrom))
}

// MakeTicks makes the round for the range of TicksDue, from memory and from older,
// which has the ticks of the entries up to readUpTo. It reports false, and does
// nothing, if that is not enough any more: while they were read, later ones have
// left the memory too. Then ask TicksDue again.
func (s *State) MakeTicks(upTo, readUpTo int64, older Ticks, now time.Time) bool {
	r := &s.journal.rounds
	if s.Deleted || upTo <= r.madeTo() || r.full() || max(r.madeTo(), readUpTo) < min(upTo, s.tailFrom) {
		return false
	}
	ticks := Ticks{}
	for key, p := range older {
		ticks.raise(key, p)
	}
	from, _ := s.find(r.madeTo() + 1)
	for _, it := range s.tail[from:] {
		if it.entry.Seq > upTo {
			break
		}
		if s.limits.Fixes.ExpiredTicks && !it.expires.After(now) {
			continue // it was there for too long
		}
		ticks.Add(s.owner, it.entry)
	}
	r.add(upTo, s.deliveredTasks(ticks, now))
	return true
}

// deliveredTasks makes a task for each sender who gets double ticks.
func (s *State) deliveredTasks(ticks Ticks, now time.Time) []Task {
	const kind = chatv1.ReceiptKind_RECEIPT_KIND_DELIVERED
	receipts := receiptsOf(s.owner, ticks, kind, func(key tickKey, p *commonv1.Position) []*chatv1.TimeRange {
		return s.exceptions(key, p, s.hidden[everyone], s.hidden[key.sender])
	})
	tasks := make([]Task, 0, len(receipts))
	for _, sender := range sortedKeys(receipts) {
		meta := &commonv1.EventMeta{EventId: tickID(s.owner, sender, kind, receipts[sender]), OccurredAtMs: now.UnixMilli()}
		tasks = append(tasks, Task{Report: true, TaskRow: &chatv1.TaskRow{Work: &chatv1.TaskRow_Receipts{
			Receipts: &chatv1.ReceiptBatch{Meta: meta, ToUserId: sender, Receipts: receipts[sender]},
		}}})
	}
	return tasks
}

// tickID is made from what the ticks say. After a crash the same ticks are made
// again and have the same id, and others never do.
func tickID(owner UserID, to string, kind chatv1.ReceiptKind, receipts []*chatv1.Receipt) string {
	var b strings.Builder
	fmt.Fprintf(&b, "ticks %q %d", to, kind)
	for _, r := range receipts {
		fmt.Fprintf(&b, "\n%d %q %d %q", r.Chat.GetKind(), r.Chat.GetId(), r.UpTo.GetSavedAtMs(), r.UpTo.GetMessageId())
		for _, e := range r.Except {
			fmt.Fprintf(&b, " %d-%d", e.FirstMs, e.LastMs)
		}
	}
	return uuid.NewSHA1(uuid.UUID(owner), []byte(b.String())).String()
}

// receiptsOf returns the receipts for each sender, always in the same order.
func receiptsOf(owner UserID, ticks Ticks, kind chatv1.ReceiptKind, except func(tickKey, *commonv1.Position) []*chatv1.TimeRange) map[string][]*chatv1.Receipt {
	receipts := map[string][]*chatv1.Receipt{}
	keys := make([]tickKey, 0, len(ticks))
	for key := range ticks {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b tickKey) int {
		return cmp.Or(cmp.Compare(a.sender, b.sender), cmp.Compare(a.kind, b.kind), cmp.Compare(a.chat, b.chat))
	})
	for _, key := range keys {
		chat := Group(key.chat)
		if key.kind == commonv1.ChatKind_CHAT_KIND_DIRECT {
			chat = Direct(owner.String()) // as the sender sees it
		}
		receipts[key.sender] = append(receipts[key.sender], &chatv1.Receipt{
			Chat: chat, FromUserId: owner.String(), Kind: kind, UpTo: ticks[key], Except: except(key, ticks[key]),
		})
	}
	return receipts
}
