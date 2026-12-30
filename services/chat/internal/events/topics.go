package events

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const (
	moveOnAfter     = time.Minute
	collectReceipts = 200 * time.Millisecond
)

func isID(text string) bool { return len(text) == 36 && uuid.Validate(text) == nil }

func decode(value []byte, into proto.Message) error {
	if err := proto.Unmarshal(value, into); err != nil {
		return fmt.Errorf("not a %s", into.ProtoReflect().Descriptor().Name())
	}
	return nil
}

func decodeCopy(value []byte) (*chatv1.CopyTask, error) {
	t := &chatv1.CopyTask{}
	if err := decode(value, t); err != nil {
		return nil, err
	}
	m := t.GetMessage()
	switch {
	case !isID(t.SourceUserId), !isID(m.GetMessageId()), !isID(m.GetSenderId()), !isID(m.GetSenderDeviceId()), m.GetSavedAtMs() < 1:
		return nil, errors.New("an id or time of the message is not valid")
	case !isID(t.GetGroup().GetGroupId()) && !isID(t.GetDirect().GetReceiverId()):
		return nil, errors.New("the target is not valid")
	case slices.ContainsFunc(t.OnlyUserIds, func(u string) bool { return !isID(u) }):
		return nil, errors.New("only_user_ids is not valid")
	}
	return t, nil
}

// copies puts messages into the logs of everyone who gets a copy.
type copies struct {
	fanout   *fanout
	settler  Settler
	members  Members
	producer Producer
	tel      *telemetry.Telemetry
	limit    time.Duration // then the rest goes to the retry topic; 0: never
}

// Copies handles new messages.
func Copies(d FanoutDeps, p Producer, tel *telemetry.Telemetry) Topic[*chatv1.CopyTask] {
	c := &copies{newFanout(d, topicCopies), d.Settler, d.Members, p, tel, moveOnAfter}
	return Topic[*chatv1.CopyTask]{Name: topicCopies, Group: groupCopies, Decode: decodeCopy, Handle: c.handle}
}

// CopyRetries handles the copies that took too long.
func CopyRetries(d FanoutDeps, tel *telemetry.Telemetry) Topic[*chatv1.CopyTask] {
	c := &copies{fanout: newFanout(d, topicCopyRetry), settler: d.Settler, members: d.Members, tel: tel}
	return Topic[*chatv1.CopyTask]{Name: topicCopyRetry, Group: "chat-copies-retry", Decode: decodeCopy, Handle: c.handle}
}

func (c *copies) handle(ctx context.Context, tasks []*chatv1.CopyTask) error {
	for _, t := range tasks {
		do := c.copy
		if t.Report {
			do = c.report
		}
		if err := do(ctx, t); err != nil {
			return err
		}
	}
	return nil
}

// copyEntry is what the logs get.
func copyEntry(t *chatv1.CopyTask) *chatv1.LogEntry {
	m := proto.CloneOf(t.Message)
	if group := t.GetGroup().GetGroupId(); group != "" {
		m.Chat = userlog.Group(group)
	} else {
		m.Chat = userlog.Direct(t.GetDirect().GetReceiverId())
	}
	return &chatv1.LogEntry{EntryId: m.MessageId, Body: &chatv1.LogEntry_Message{Message: m}}
}

func (c *copies) copy(ctx context.Context, t *chatv1.CopyTask) error {
	group, sender := t.GetGroup().GetGroupId(), t.Message.SenderId
	item := &chatv1.AppendItem{Entry: copyEntry(t), AfterMessageId: t.AfterMessageId}
	later := func(users []string) error { return c.later(ctx, t, users) }
	if group != "" && c.fanout.groups != nil {
		place, err := c.fanout.toGroupSurely(ctx, t)
		switch {
		case err != nil:
			return err
		case c.fanout.shared && place == nil:
			return nil // it has expired
		case c.fanout.shared:
			item = sharedItem(t, place)
		}
	}
	left, err := c.fanout.giveInOrder(ctx, item, c.limit, func(ctx context.Context) ([]string, error) {
		if group == "" {
			return []string{sender}, nil // for the sender's other devices
		}
		// The list as it is now, not when the message was sent.
		acl, err := c.members.AllMembers(ctx, group, 0)
		if errors.Is(err, access.ErrNotFound) {
			return nil, nil // nobody is left
		} else if err != nil {
			return nil, fmt.Errorf("read members: %w", err)
		}
		users := acl.Receivers(sender, t.GetGroup().GetVersion(), t.Message.SavedAtMs)
		if len(t.OnlyUserIds) > 0 {
			users = slices.DeleteFunc(users, func(u string) bool { return !slices.Contains(t.OnlyUserIds, u) })
		}
		return users, nil
	}, later)
	if err != nil || len(left) == 0 {
		return err
	}
	c.fanout.log.WarnContext(ctx, "copies take too long and are done later", "users", len(left))
	return later(left)
}

// later moves the copies of some users to the retry topic. There the records of
// one sender are done one after the other, each until all its users have it. So
// whoever misses a message must get all later ones of that sender this way too,
// until nothing is left there: their logs refuse to take one directly.
func (c *copies) later(ctx context.Context, t *chatv1.CopyTask, users []string) error {
	rest := proto.CloneOf(t)
	rest.OnlyUserIds, rest.AfterMessageId = users, ""
	value, err := proto.Marshal(rest)
	if err != nil {
		return fmt.Errorf("encode the rest of a copy: %w", err)
	}
	return produce(ctx, c.producer, c.tel, &kgo.Record{Topic: topicCopyRetry, Key: []byte(t.SourceUserId), Value: value})
}

// Receipts gives ticks to the senders of messages. Those that come within a
// short time become one entry.
func Receipts(d FanoutDeps) Topic[*chatv1.ReceiptBatch] {
	f := newFanout(d, topicReceipts)
	return Topic[*chatv1.ReceiptBatch]{
		Name: topicReceipts, Group: groupReceipts, Collect: collectReceipts, Together: d.TicksTogether,
		Decode: func(value []byte) (*chatv1.ReceiptBatch, error) {
			b := &chatv1.ReceiptBatch{}
			if err := decode(value, b); err != nil {
				return nil, err
			}
			if !isID(b.ToUserId) {
				return nil, errors.New("to_user_id is not valid")
			}
			return b, nil
		},
		Handle: func(ctx context.Context, batches []*chatv1.ReceiptBatch) error {
			// First those with one try: the others can take long.
			var once, repeat []*chatv1.ReceiptBatch
			for _, b := range batches {
				if b.Report {
					once = append(once, b)
				} else {
					repeat = append(repeat, b)
				}
			}
			if err := reportTicks(ctx, f, d.Settler, once); err != nil {
				return err
			}
			for _, batches := range byReader(repeat) {
				entry := ticksEntry(batches)
				if entry == nil {
					continue
				}
				if !d.Fixes.TickIDs {
					entry.EntryId = batches[0].Meta.GetEventId()
				}
				if _, err := f.give(ctx, entry, 0, func(context.Context) ([]string, error) {
					return []string{batches[0].ToUserId}, nil
				}); err != nil {
					return err
				}
			}
			return nil
		},
	}
}

// ticksID names an entry after all events in it. An app skips an entry whose id
// it knows. After a crash Kafka repeats events, perhaps together with others:
// then the entry holds more than before and must have another id.
func ticksID(batches []*chatv1.ReceiptBatch) string {
	ids := make([]string, len(batches))
	for i, b := range batches {
		ids[i] = b.Meta.GetEventId()
	}
	slices.Sort(ids)
	if ids = slices.Compact(ids); len(ids) == 1 {
		return ids[0]
	}
	return uuid.NewSHA1(uuid.Nil, []byte("ticks:"+strings.Join(ids, ","))).String()
}

// merge keeps the highest position of each person in each chat.
func merge(batches []*chatv1.ReceiptBatch) []*chatv1.Receipt {
	type key struct {
		from, chat string
		chatKind   commonv1.ChatKind
		kind       chatv1.ReceiptKind
	}
	var merged []*chatv1.Receipt
	at := map[key]int{}
	for _, b := range batches {
		for _, r := range b.Receipts {
			k := key{r.FromUserId, r.Chat.GetId(), r.Chat.GetKind(), r.Kind}
			i, known := at[k]
			if !known {
				at[k] = len(merged)
				merged = append(merged, r)
			} else if userlog.Later(r.UpTo, merged[i].UpTo) {
				merged[i] = r
			}
		}
	}
	return merged
}

// UserChanges passes an event of the User service to the user's log: a
// *cluster.Router.
type UserChanges interface {
	UserEvent(ctx context.Context, e *userv1.UserEvent) error
}

// Users handles removed devices, deleted accounts and changed accounts.
func Users(changes UserChanges) Topic[*userv1.UserEvent] {
	return Topic[*userv1.UserEvent]{
		Name: "user.events", Group: "chat-user-events",
		Decode: func(value []byte) (*userv1.UserEvent, error) {
			e := &userv1.UserEvent{}
			if err := decode(value, e); err != nil {
				return nil, err
			}
			removed, out := e.GetDeviceRemoved(), e.GetDeviceLoggedOut()
			if !isID(e.UserId) || !isID(e.Meta.GetEventId()) ||
				removed != nil && !isID(removed.DeviceId) || out != nil && !isID(out.DeviceId) {
				return nil, errors.New("an id is not valid")
			}
			return e, nil
		},
		Handle: func(ctx context.Context, events []*userv1.UserEvent) error {
			for _, e := range events {
				if err := changes.UserEvent(ctx, e); status.Code(err) == codes.InvalidArgument {
					return fmt.Errorf("%w: refused", errHopeless)
				} else if err != nil {
					return fmt.Errorf("change the log: %w", err)
				}
			}
			return nil
		},
	}
}

// Groups tells members about changes of their group.
func Groups(d FanoutDeps) Topic[*groupv1.GroupEvent] {
	f := newFanout(d, topicGroups)
	return Topic[*groupv1.GroupEvent]{
		Name: topicGroups, Group: "chat-group-events",
		Decode: func(value []byte) (*groupv1.GroupEvent, error) {
			e := &groupv1.GroupEvent{}
			if err := decode(value, e); err != nil {
				return nil, err
			}
			if !isID(e.GroupId) || !isID(e.Meta.GetEventId()) ||
				slices.ContainsFunc(e.GetMembersRemoved().GetUserIds(), func(u string) bool { return !isID(u) }) {
				return nil, errors.New("an id is not valid")
			}
			return e, nil
		},
		Handle: func(ctx context.Context, events []*groupv1.GroupEvent) error {
			for _, e := range events {
				if e.Change == nil || e.GetDeleted() != nil {
					continue // newer than this code, or nobody is left
				}
				entry := &chatv1.LogEntry{EntryId: e.Meta.EventId, Body: &chatv1.LogEntry_GroupEvent{GroupEvent: e}}
				_, err := f.give(ctx, entry, 0, func(ctx context.Context) ([]string, error) {
					users, err := membersOf(ctx, d.Members, e.GroupId, e.Meta.Version, "")
					users = append(users, e.GetMembersRemoved().GetUserIds()...)
					slices.Sort(users)
					return slices.Compact(users), err
				})
				if err != nil {
					return err
				}
			}
			return nil
		},
	}
}
