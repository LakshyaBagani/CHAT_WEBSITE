// Package cluster finds the master of a user among the Chat servers, which can
// be this one.
package cluster

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/clients"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const (
	hopsHeader = "x-chat-hops"
	maxHops    = 2

	forwardFor = 3 * time.Second
)

var (
	// ErrNoMaster means that no server is responsible for the user now.
	ErrNoMaster = status.Error(codes.Unavailable, "the shard has no master")
	errLoop     = status.Error(codes.Unavailable, "passed on too often")
)

// Shard is this server's part in one shard.
type Shard interface {
	ID() shardroute.ShardID
	Actors(u userlog.UserID) (*actor.Registry, bool)
}

// Table has the masters: a *shardroute.Watcher.
type Table interface{ Table() *shardroute.Table }

// Router reaches the actor of any user.
type Router struct {
	self   string
	shards map[shardroute.ShardID]Shard
	table  Table
	peers  *clients.Pool
	trace  func(context.Context) map[string]string
}

// NewRouter makes a router. trace returns the headers of the current trace.
func NewRouter(self string, shards []Shard, table Table, peers *clients.Pool, trace func(context.Context) map[string]string) *Router {
	r := &Router{self: self, shards: map[shardroute.ShardID]Shard{}, table: table, peers: peers, trace: trace}
	for _, s := range shards {
		r.shards[s.ID()] = s
	}
	return r
}

// Prepare makes the operation, after the checks that need other services. Its
// errors must have a gRPC status.
type Prepare func(ctx context.Context) (actor.Op, error)

// Just is for an operation that needs no checks.
func Just(op actor.Op) Prepare { return func(context.Context) (actor.Op, error) { return op, nil } }

// Do prepares and runs an operation if this server is the master of the user.
// Otherwise it calls the master with forward, and here is false. An operation
// that was not checked here is never run here. Its errors have a gRPC status.
func (r *Router) Do(ctx context.Context, u userlog.UserID, prepare Prepare, forward func(context.Context, *grpc.ClientConn) error) (answer any, here bool, err error) {
	if actors, ok := r.local(u); ok {
		op, err := prepare(ctx)
		if err != nil {
			return nil, true, err
		}
		answer, err := actors.Do(ctx, u, op)
		return answer, true, statusOf(err)
	}
	master, ok := r.table.Table().MasterOf(uuid.UUID(u))
	if !ok {
		return nil, true, ErrNoMaster
	}
	return nil, false, r.forward(ctx, master, forward)
}

func (r *Router) local(u userlog.UserID) (*actor.Registry, bool) {
	for _, s := range r.shards {
		if actors, ok := s.Actors(u); ok {
			return actors, true
		}
	}
	return nil, false
}

// forward calls the master once; only the first caller repeats calls.
func (r *Router) forward(ctx context.Context, m shardroute.Master, call func(context.Context, *grpc.ClientConn) error) error {
	if m.Addr == r.self {
		return ErrNoMaster // this server is about to become master, or was it until now
	}
	hops := 0
	if in, ok := metadata.FromIncomingContext(ctx); ok {
		if v := in.Get(hopsHeader); len(v) > 0 {
			hops, _ = strconv.Atoi(v[0]) // not a number: as if it were missing
		}
	}
	if hops >= maxHops {
		return errLoop
	}
	ctx = metadata.AppendToOutgoingContext(ctx, hopsHeader, strconv.Itoa(hops+1))
	return r.peers.Try(ctx, m.Addr, forwardFor, call)
}

// Append adds entries to the logs of any users. The entries of one user keep
// their order. A result other than DONE means that the item must be repeated.
func (r *Router) Append(ctx context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult {
	results := make([]chatv1.AppendResult, len(items))
	for i := range results {
		results[i] = chatv1.AppendResult_APPEND_RESULT_RETRY
	}
	trace := r.trace(ctx)
	waits := map[int]func() (any, error){}
	refused := map[string]bool{} // users whose later entries must wait too
	remote := map[shardroute.Master][]int{}
	table := r.table.Table()
	for i, item := range items {
		u, err := userlog.ParseID[userlog.UserID](item.UserId)
		if err != nil || refused[item.UserId] {
			continue
		}
		if actors, ok := r.local(u); ok {
			wait, err := actors.Start(ctx, u, actor.Append{Entry: item.Entry, After: item.AfterMessageId, Trace: trace})
			if err != nil {
				refused[item.UserId] = true
				continue
			}
			waits[i] = wait
		} else if master, ok := table.MasterOf(uuid.UUID(u)); ok {
			remote[master] = append(remote[master], i)
		}
	}
	var wg sync.WaitGroup
	var mu sync.Mutex // guards results
	for master, indexes := range remote {
		wg.Go(func() {
			part := &chatv1.AppendRequest{}
			for _, i := range indexes {
				part.Items = append(part.Items, items[i])
			}
			var resp *chatv1.AppendResponse
			err := r.forward(ctx, master, func(ctx context.Context, conn *grpc.ClientConn) (err error) {
				resp, err = chatv1.NewChatServiceClient(conn).Append(ctx, part)
				return err
			})
			if err != nil || len(resp.Results) != len(indexes) {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			for n, i := range indexes {
				results[i] = resp.Results[n]
			}
		})
	}
	for i, wait := range waits {
		_, err := wait()
		mu.Lock()
		if err == nil {
			results[i] = chatv1.AppendResult_APPEND_RESULT_DONE
		} else if errors.Is(err, userlog.ErrOutOfOrder) {
			results[i] = chatv1.AppendResult_APPEND_RESULT_OUT_OF_ORDER
		}
		mu.Unlock()
	}
	wg.Wait()
	return results
}

// ShardOf returns the shard of a user; false while the ring is not known.
func (r *Router) ShardOf(user string) (shardroute.ShardID, bool) {
	u, err := uuid.Parse(user)
	ring := r.table.Table().Ring()
	if err != nil || ring == nil {
		return "", false
	}
	return ring.Owner(shardroute.SlotOf(u)), true
}

// UserEvent applies an event of the User service at the user's master.
func (r *Router) UserEvent(ctx context.Context, e *userv1.UserEvent) error {
	u, err := userlog.ParseID[userlog.UserID](e.UserId)
	if err != nil {
		return status.Error(codes.InvalidArgument, "user_id is not a UUID")
	}
	_, _, err = r.Do(ctx, u, Just(actor.UserEvent{Event: e, Trace: r.trace(ctx)}), func(ctx context.Context, conn *grpc.ClientConn) error {
		return forwardUserEvent(ctx, conn, e)
	})
	return err
}

// statusOf turns the errors of an actor into a gRPC status.
func statusOf(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, actor.ErrBusy):
		return status.Error(codes.ResourceExhausted, "too much at once, try again")
	case errors.Is(err, actor.ErrUnavailable):
		return status.Error(codes.Unavailable, "try again")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "no time left")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	}
	return err // the operation's own errors; the handler knows them
}
