package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const (
	callItems = 256
	callBytes = 1 << 20
	callLimit = 5 * time.Second
	eachItems = 64 // with an entry for each: a call ends with its slowest user
	// A worker with a report to write does not wait longer for the last ones, once
	// half of the users have answered: their master asks them again. Otherwise one
	// log that is stuck would hold up all the records behind this one.
	lastOnes = 500 * time.Millisecond
)

// Logs adds entries to the logs of users on any server: a *cluster.Router.
type Logs interface {
	Append(ctx context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult
	ShardOf(user string) (shardroute.ShardID, bool)
}

// Members knows who is in a group now: a *access.Checker.
type Members interface {
	AllMembers(ctx context.Context, group string, atLeast int64) (access.GroupAcl, error)
}

// FanoutDeps are what the topics need that give an entry to many users.
type FanoutDeps struct {
	Logs    Logs
	Members Members
	Calls   int // calls to Chat servers at the same time, for each topic
	Fixes   userlog.Fixes
	Settler Settler // gets the reports of records that want one
	// Groups: each group has a log of its own, which gets a message before the members
	// do. nil: only the members have it.
	Groups GroupLogs
	// SharedGroups: the members read messages in the log of the group, and get only the
	// news that one is there.
	SharedGroups bool
	// TicksTogether is only for ticks with a report: a call to a Chat server has those
	// of many users, not of one.
	TicksTogether bool
	Metrics       *metrics.Metrics
	Log           *slog.Logger
}

// fanout gives the same entry to many users.
type fanout struct {
	logs   Logs
	groups GroupLogs // may be nil
	shared bool
	calls  chan struct{} // one place for each call that is running
	wait   prometheus.Observer
	log    *slog.Logger
}

func newFanout(d FanoutDeps, topic string) *fanout {
	return &fanout{logs: d.Logs, groups: d.Groups, shared: d.SharedGroups, calls: make(chan struct{}, d.Calls), wait: d.Metrics.FanoutWait.WithLabelValues(topic), log: d.Log}
}

// give adds the entry to the logs of the users that targets returns, until all
// have it. It asks targets again before each try, so somebody who was removed in
// the meantime gets nothing. With a limit it stops after that time and returns
// the users that are left.
func (f *fanout) give(ctx context.Context, entry *chatv1.LogEntry, limit time.Duration,
	targets func(context.Context) ([]string, error),
) (left []string, err error) {
	return f.giveInOrder(ctx, &chatv1.AppendItem{Entry: entry}, limit, targets, nil)
}

// giveInOrder is give for an entry that a log takes only after another one. It
// passes the users who do not have that one to putOff, once. item has no user.
func (f *fanout) giveInOrder(ctx context.Context, item *chatv1.AppendItem, limit time.Duration,
	targets func(context.Context) ([]string, error), putOff func([]string) error,
) (left []string, err error) {
	start := time.Now()
	has := map[string]bool{}
	for failed := 0; ; failed++ {
		users, err := targets(ctx)
		if err != nil {
			return nil, err // nobody knows who is left; the caller starts again
		}
		users = slices.DeleteFunc(users, func(u string) bool { return has[u] })
		var early []string
		left, early = f.once(ctx, item, users, has, 0)
		if len(early) > 0 {
			if err := putOff(early); err != nil {
				return nil, err
			}
			for _, u := range early {
				has[u] = true
			}
		}
		switch {
		case len(left) == 0:
			return nil, nil
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case limit > 0 && time.Since(start) >= limit:
			return left, nil
		}
		if failed == 0 {
			f.log.WarnContext(ctx, "some users did not get an entry, trying again", "users", len(left))
		}
		if !pause(ctx, failed) {
			return nil, ctx.Err()
		}
	}
}

// once tries each user one time with an item like this one. It notes in has who has the entry, and returns
// the others. For those in early it comes before the one that they need first.
// When half of the users have answered, the others have only so long as patience,
// if it is not 0.
func (f *fanout) once(ctx context.Context, item *chatv1.AppendItem, users []string, has map[string]bool, patience time.Duration) (left, early []string) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	byShard := map[shardroute.ShardID][]string{}
	for _, u := range users {
		shard, known := f.logs.ShardOf(u)
		if !known {
			left = append(left, u)
			continue
		}
		byShard[shard] = append(byShard[shard], u)
	}
	perCall := max(1, min(callItems, callBytes/(proto.Size(item)+64)))
	var wg sync.WaitGroup
	var mu sync.Mutex // guards has, left, early, answered and hurry
	var answered int
	var hurry *time.Timer
	for _, list := range byShard {
		for part := range slices.Chunk(list, perCall) {
			wg.Go(func() {
				items := make([]*chatv1.AppendItem, len(part))
				for i, u := range part {
					items[i] = &chatv1.AppendItem{UserId: u, Entry: item.Entry, AfterMessageId: item.AfterMessageId,
						Place: item.Place, Shared: item.Shared}
				}
				results := f.call(ctx, items)
				mu.Lock()
				defer mu.Unlock()
				for i, u := range part {
					switch results[i] {
					case chatv1.AppendResult_APPEND_RESULT_DONE:
						has[u] = true
					case chatv1.AppendResult_APPEND_RESULT_OUT_OF_ORDER:
						early = append(early, u)
					default:
						left = append(left, u)
					}
				}
				if answered += len(part); patience > 0 && hurry == nil && 2*answered >= len(users) {
					hurry = time.AfterFunc(patience, cancel)
				}
			})
		}
	}
	wg.Wait()
	if hurry != nil {
		hurry.Stop()
	}
	return left, early
}

// each gives each user an entry of his own, one time, and returns the users who do
// not have it then.
func (f *fanout) each(ctx context.Context, items []*chatv1.AppendItem) (left []string) {
	byShard := map[shardroute.ShardID][]*chatv1.AppendItem{}
	for _, item := range items {
		if shard, known := f.logs.ShardOf(item.UserId); known {
			byShard[shard] = append(byShard[shard], item)
		} else {
			left = append(left, item.UserId)
		}
	}
	var wg sync.WaitGroup
	var mu sync.Mutex // guards left
	for _, list := range byShard {
		for len(list) > 0 {
			n, bytes := 0, 0
			for ; n < len(list) && n < eachItems; n++ {
				if bytes += proto.Size(list[n]); n > 0 && bytes > callBytes {
					break
				}
			}
			part := list[:n]
			list = list[n:]
			wg.Go(func() {
				for i, result := range f.call(ctx, part) {
					if result != chatv1.AppendResult_APPEND_RESULT_DONE {
						mu.Lock()
						left = append(left, part[i].UserId)
						mu.Unlock()
					}
				}
			})
		}
	}
	wg.Wait()
	return left
}

func (f *fanout) call(ctx context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult {
	start := time.Now()
	select {
	case f.calls <- struct{}{}:
		f.wait.Observe(time.Since(start).Seconds())
	case <-ctx.Done():
		return make([]chatv1.AppendResult, len(items))
	}
	defer func() { <-f.calls }()
	ctx, cancel := context.WithTimeout(ctx, callLimit)
	defer cancel()
	return f.logs.Append(ctx, items)
}

// membersOf returns the members of a group, without some users. A group that
// does not exist any more has none.
func membersOf(ctx context.Context, m Members, group string, atLeast int64, without string) ([]string, error) {
	acl, err := m.AllMembers(ctx, group, atLeast)
	if errors.Is(err, access.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read members: %w", err)
	}
	users := make([]string, 0, len(acl.Roles))
	for u := range acl.Roles {
		if u != without {
			users = append(users, u)
		}
	}
	slices.Sort(users)
	return users, nil
}
