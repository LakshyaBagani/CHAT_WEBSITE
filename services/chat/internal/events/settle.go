package events

import (
	"context"
	"errors"
	"slices"
	"time"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
)

// With the journal, the master of the log that has a task looks after it until
// everybody has got it. So a worker tries once for each user and reports who is
// left. What the master does itself later goes through the same functions.

// Settler tells the masters what became of their tasks: a *cluster.Router. It
// never blocks. A report can get lost: then the master tries itself.
type Settler interface {
	Settle(ctx context.Context, done []*chatv1.Settled)
}

// tryCopy gives a copy once to everybody who should have it, and returns who is
// left. After an error nobody knows. patience is as in once.
func (f *fanout) tryCopy(ctx context.Context, m Members, t *chatv1.CopyTask, patience time.Duration) (left []string, err error) {
	users := []string{t.Message.SenderId} // a direct chat: for the sender's other devices
	item, ready := &chatv1.AppendItem{Entry: copyEntry(t), AfterMessageId: t.AfterMessageId}, true
	if group := t.GetGroup(); group.GetGroupId() != "" {
		acl, err := m.AllMembers(ctx, group.GroupId, group.Version)
		if err != nil && !errors.Is(err, access.ErrNotFound) { // a deleted group has no members
			return nil, err
		}
		users = acl.Receivers(t.Message.SenderId, group.Version, t.Message.SavedAtMs)
		if f.groups != nil && err == nil {
			var place *chatv1.LogPlace
			if place, ready, err = f.toGroup(ctx, t); err != nil {
				return nil, err
			}
			if f.shared && ready {
				if place == nil {
					return nil, nil // it has expired
				}
				item = sharedItem(t, place)
			}
			if f.shared { // his log counts the messages of the group too
				users = append(users, t.Message.SenderId)
			}
		}
	}
	if len(t.OnlyUserIds) > 0 {
		only := make(map[string]bool, len(t.OnlyUserIds))
		for _, u := range t.OnlyUserIds {
			only[u] = true
		}
		users = slices.DeleteFunc(users, func(u string) bool { return !only[u] })
	}
	if !ready { // the group does not have the one before it yet, so nobody gets this one
		slices.Sort(users)
		return users, nil
	}
	return f.try(ctx, item, users, patience)
}

// tryTicks gives ticks for one user once, as one entry.
func (f *fanout) tryTicks(ctx context.Context, batches []*chatv1.ReceiptBatch) (left []string, err error) {
	entry := ticksEntry(batches)
	if entry == nil {
		return nil, nil
	}
	return f.try(ctx, &chatv1.AppendItem{Entry: entry}, []string{batches[0].ToUserId}, 0)
}

// byReader has one list for each user who gets ticks, in the order of batches.
func byReader(batches []*chatv1.ReceiptBatch) (lists [][]*chatv1.ReceiptBatch) {
	at := map[string]int{}
	for _, b := range batches {
		i, known := at[b.ToUserId]
		if !known {
			i, at[b.ToUserId] = len(lists), len(lists)
			lists = append(lists, nil)
		}
		lists[i] = append(lists[i], b)
	}
	return lists
}

// ticksEntry makes one entry of ticks for one user, or nil if there are none.
func ticksEntry(batches []*chatv1.ReceiptBatch) *chatv1.LogEntry {
	receipts := merge(batches)
	if len(receipts) == 0 {
		return nil
	}
	return &chatv1.LogEntry{EntryId: ticksID(batches), Body: &chatv1.LogEntry_Receipts{Receipts: &chatv1.Receipts{Receipts: receipts}}}
}

// try fails only if ctx was canceled. If its time is over, those who were not
// reached are left, and what is done stays done: a large group makes progress also
// while the servers are slow.
func (f *fanout) try(ctx context.Context, item *chatv1.AppendItem, users []string, patience time.Duration) (left []string, err error) {
	left, early := f.once(ctx, item, users, map[string]bool{}, patience)
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, ctx.Err()
	}
	left = append(left, early...)
	slices.Sort(left)
	return left, nil
}

// report does a copy whose master wants to know who is left. Its only error is
// the context's: then another worker gets the record.
func (c *copies) report(ctx context.Context, t *chatv1.CopyTask) error {
	left, err := c.fanout.tryCopy(ctx, c.members, t, lastOnes)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil { // without a report the master sees that the record is done
		c.fanout.log.WarnContext(ctx, "members cannot be read, the master of the sender tries again", "err", err)
		return nil
	}
	c.settler.Settle(ctx, []*chatv1.Settled{{UserId: t.SourceUserId, EventId: t.Meta.GetEventId(), LeftUserIds: left}})
	return nil
}

// reportTicks does the same for ticks. Those of one user become one entry. Each batch
// has its own master.
func reportTicks(ctx context.Context, f *fanout, to Settler, batches []*chatv1.ReceiptBatch) error {
	if len(batches) == 0 {
		return nil
	}
	var items []*chatv1.AppendItem
	for _, list := range byReader(batches) {
		if entry := ticksEntry(list); entry != nil {
			items = append(items, &chatv1.AppendItem{UserId: list[0].ToUserId, Entry: entry})
		}
	}
	left := map[string][]string{}
	for _, user := range f.each(ctx, items) {
		left[user] = []string{user}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var done []*chatv1.Settled
	for _, b := range batches {
		if len(b.Receipts) > 0 {
			done = append(done, &chatv1.Settled{UserId: b.Receipts[0].FromUserId, EventId: b.Meta.GetEventId(), LeftUserIds: left[b.ToUserId]})
		}
	}
	to.Settle(ctx, done)
	return nil
}
