package clients

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/lane"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// masterWait is the longest wait for a new master before the next try.
const masterWait = 200 * time.Millisecond

// Chat calls the master of each user's shard.
type Chat struct {
	masters    connection.Masters
	opts       []grpc.DialOption
	setBreaker func(dependency string, open bool)
	lanes      func(*grpc.ClientConn) *lane.Client // nil: each call has its own stream
	closing    sync.WaitGroup                      // goroutines that close connections to old masters

	mu     sync.Mutex
	shards map[shardroute.ShardID]*shard
}

// shard is the client of the present master of one shard. A new master starts
// with new breakers.
type shard struct {
	addr    string
	conn    *grpc.ClientConn
	lane    *lane.Client   // nil: none
	guard   *guard         // of all calls but Send
	sending *guard         // of Send
	calls   sync.WaitGroup // in progress
}

// NewChat makes the client. Call Close when nobody uses it any more.
func NewChat(m connection.Masters, setBreaker func(string, bool), opts ...grpc.DialOption) *Chat {
	return &Chat{masters: m, opts: opts, setBreaker: setBreaker, shards: map[shardroute.ShardID]*shard{}}
}

// Manners say how the calls to Chat travel in a lane. An ack is one way: when it is
// lost, Chat sends the entries again and the app confirms them again. Messages and
// what else the app waits for are urgent.
func Manners(ackWait time.Duration) map[string]lane.Manners {
	return map[string]lane.Manners{chatv1.ChatService_AckLog_FullMethodName: {Wait: ackWait, OneWay: true}}
}

// UseLanes makes the calls to one master travel together, see package lane. Call it
// before the first call.
func (c *Chat) UseLanes(open func(*grpc.ClientConn) *lane.Client) { c.lanes = open }

func (s *shard) api() chatv1.ChatServiceClient {
	if s.lane != nil {
		return chatv1.NewChatServiceClient(s.lane)
	}
	return chatv1.NewChatServiceClient(s.conn)
}

func (s *shard) close() {
	if s.lane != nil {
		s.lane.Close()
	}
	_ = s.conn.Close() // it only reports that it was closed before
}

// Close closes all connections to Chat.
func (c *Chat) Close() {
	defer c.closing.Wait() // calls have a time limit, so this is short
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, s := range c.shards {
		s.close()
		delete(c.shards, id)
	}
}

// shard returns the client of a master. The caller must call calls.Done.
func (c *Chat) shard(m shardroute.Master) (*shard, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.shards[m.Shard]
	if old != nil && old.addr == m.Addr {
		old.calls.Add(1)
		return old, nil
	}
	conn, err := dial("passthrough:///"+m.Addr, c.opts)
	if err != nil {
		return nil, err
	}
	name := "chat-" + string(m.Shard)
	fresh := &shard{addr: m.Addr, conn: conn}
	if c.lanes != nil {
		fresh.lane = c.lanes(conn)
	}
	guarded := func(name string) *guard {
		c.setBreaker(name, false)
		return newGuard(name, chatBreakFor, func(open bool) {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.shards[m.Shard] == fresh { // not a master from before
				c.setBreaker(name, open)
			}
		})
	}
	fresh.guard, fresh.sending = guarded(name), guarded(name+"-send")
	fresh.calls.Add(1)
	c.shards[m.Shard] = fresh
	if old != nil {
		c.closing.Go(func() {
			old.calls.Wait()
			old.close()
		})
	}
	return fresh, nil
}

// onMaster calls the master of owner. Before the next try it waits until the
// list of masters changes, but not for long.
func (c *Chat) onMaster(ctx context.Context, owner string, l limits, call func(context.Context, chatv1.ChatServiceClient) error) error {
	id, err := uuid.Parse(owner)
	if err != nil {
		return status.Error(codes.InvalidArgument, "the id of the user is not valid")
	}
	var changed <-chan struct{}
	wait := func(ctx context.Context, _ int) bool { return sleep(ctx, masterWait, changed) }
	return retry(ctx, l, wait, func(ctx context.Context) error {
		changed = c.masters.Changed() // before the look, so that no change is missed
		master, ok := c.masters.MasterOf(connection.UserID(id))
		if !ok {
			return status.Error(codes.Unavailable, "the shard has no master")
		}
		s, err := c.shard(master)
		if err != nil {
			return status.Error(codes.Unavailable, err.Error())
		}
		defer s.calls.Done()
		if l.unheard {
			ctx, cancel := context.WithTimeout(ctx, l.try)
			defer cancel()
			return call(ctx, s.api())
		}
		g := s.guard
		if l.sending {
			g = s.sending
		}
		return g.try(ctx, l.try, func(ctx context.Context) error {
			return call(ctx, s.api())
		})
	})
}

// Send goes to the receiver's shard for a direct chat, the sender's for a group.
func (c *Chat) Send(ctx context.Context, r *chatv1.SendRequest) (resp *chatv1.SendResponse, err error) {
	owner := r.GetSender().GetUserId()
	if r.GetChat().GetKind() == commonv1.ChatKind_CHAT_KIND_DIRECT {
		owner = r.GetChat().GetId()
	}
	err = c.onMaster(ctx, owner, messages, func(ctx context.Context, chat chatv1.ChatServiceClient) (err error) {
		resp, err = chat.Send(ctx, r)
		return err
	})
	return resp, err
}

func (c *Chat) MarkRead(ctx context.Context, r *chatv1.MarkReadRequest) error {
	return c.onMaster(ctx, r.GetUserId(), usual, func(ctx context.Context, chat chatv1.ChatServiceClient) error {
		_, err := chat.MarkRead(ctx, r)
		return err
	})
}

func (c *Chat) DeleteChat(ctx context.Context, r *chatv1.DeleteChatRequest) error {
	return c.onMaster(ctx, r.GetUserId(), usual, func(ctx context.Context, chat chatv1.ChatServiceClient) error {
		_, err := chat.DeleteChat(ctx, r)
		return err
	})
}

// AckLog is tried once: Chat sends unconfirmed entries again.
func (c *Chat) AckLog(ctx context.Context, r *chatv1.AckLogRequest) error {
	limits := once
	limits.unheard = c.lanes != nil // see Manners
	return c.onMaster(ctx, r.GetUserId(), limits, func(ctx context.Context, chat chatv1.ChatServiceClient) error {
		_, err := chat.AckLog(ctx, r)
		return err
	})
}

// Attach is tried once: the connection repeats it until it works.
func (c *Chat) Attach(ctx context.Context, r *chatv1.AttachRequest) error {
	return c.onMaster(ctx, r.GetUserId(), once, func(ctx context.Context, chat chatv1.ChatServiceClient) error {
		_, err := chat.Attach(ctx, r)
		return err
	})
}

// Detach is tried once: Chat also finds out when it pushes the next entry.
func (c *Chat) Detach(ctx context.Context, r *chatv1.DetachRequest) error {
	return c.onMaster(ctx, r.GetUserId(), once, func(ctx context.Context, chat chatv1.ChatServiceClient) error {
		_, err := chat.Detach(ctx, r)
		return err
	})
}
