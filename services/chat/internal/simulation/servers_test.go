package simulation

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/ackbatch"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cluster"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/grpcapi"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const serverCount = 3

// server is one Chat process as the others see it: an address, its own router,
// and its own idea of who is master, which can be old. Everything that it does
// with the world outside stops when it is paused, and has no effect any more when
// it is dead: its own calls, and the calls to it.
type server struct {
	w       *world
	addr    string
	router  *cluster.Router
	offsets *events.Offsets
	acks    *ackbatch.Scheduler        // nil: each actor decides alone
	calls   map[string]grpc.MethodDesc // by full name
	impl    map[string]any

	// guarded by w.mu
	masters map[shardroute.ShardID]shardroute.Master
	dead    bool
	paused  chan struct{} // closed when it goes on; nil: it runs
}

// step waits while the process is paused, and fails when it is gone.
func (s *server) step() error {
	for {
		s.w.mu.Lock()
		dead, paused := s.dead, s.paused
		s.w.mu.Unlock()
		if dead {
			return errDead
		}
		if paused == nil {
			return nil
		}
		<-paused
	}
}

// running returns a server that is neither dead nor paused. One is left always.
func (w *world) running() *server {
	w.mu.Lock()
	defer w.mu.Unlock()
	var list []*server
	for _, s := range w.servers {
		if !s.dead && s.paused == nil {
			list = append(list, s)
		}
	}
	return list[w.rnd.IntN(len(list))]
}

func (w *world) newServer(i int, ids []shardroute.ShardID, checker *access.Checker) *server {
	s := &server{w: w, addr: fmt.Sprintf("chat-%d", i), calls: map[string]grpc.MethodDesc{}, impl: map[string]any{}, masters: map[shardroute.ShardID]shardroute.Master{}}
	var parts []cluster.Shard
	for _, id := range ids {
		parts = append(parts, shard{w, id, s})
	}
	noTrace := func(context.Context) map[string]string { return nil }
	s.router = cluster.NewRouter(s.addr, parts, s, peers{w, s}, noTrace)
	if w.setting.groupLog {
		s.router.GroupLogs, s.router.SharedGroups = s.groupLogs, w.setting.shared
	}
	s.offsets = events.OffsetsFrom(s.askKafka, discard)
	if w.setting.Journal {
		w.wg.Go(func() { _ = s.offsets.Run(w.ctx) })
	}
	if w.setting.acks {
		s.acks = ackbatch.New(ackbatch.Config{Acks: 512, Delay: 200 * time.Millisecond, Bytes: 64 << 20, Writes: 64}, time.Now, w.metrics.Acks)
		w.wg.Go(func() { _ = s.acks.Run(w.ctx) })
	}
	grpcapi.Register(s, grpcapi.Deps{Router: s.router, Access: checker, Trace: noTrace, Metrics: w.metrics, Log: discard, Journal: w.setting.Journal})
	return s
}

// RegisterService implements grpc.ServiceRegistrar.
func (s *server) RegisterService(d *grpc.ServiceDesc, impl any) {
	for _, m := range d.Methods {
		s.calls["/"+d.ServiceName+"/"+m.MethodName], s.impl["/"+d.ServiceName+"/"+m.MethodName] = m, impl
	}
}

// Table implements cluster.Table.
func (s *server) Table() *shardroute.Table {
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	return shardroute.NewTable(s.w.ring, maps.Clone(s.masters))
}

// hearOf tells all servers, one after the other, that a shard has a new master.
func (w *world) hearOf(id shardroute.ShardID, m *master) {
	now := shardroute.Master{Shard: id, Addr: m.at.addr, Epoch: m.epoch}
	for _, s := range w.servers {
		learn := func() {
			w.set(func() {
				if s.masters[id].Epoch < now.Epoch {
					s.masters[id] = now
				}
			})
		}
		if s == m.at || m.epoch == 1 {
			learn()
			continue
		}
		w.calls.Go(func() { w.sleep(0, 2*time.Second); _ = s.step(); learn() })
	}
}

// peers implements cluster.Peers: the calls from one Chat server to the others.
type peers struct {
	w    *world
	from *server
}

func (p peers) Try(ctx context.Context, addr string, within time.Duration, call func(context.Context, grpc.ClientConnInterface) error) error {
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	for _, s := range p.w.servers {
		if s.addr == addr {
			return call(ctx, line{p.w, "peer", p.from, func() *server { return s }})
		}
	}
	return status.Error(codes.Unavailable, "no such server")
}

// line is a gRPC connection. A call on it can be lost, late, slow, answered in
// vain, or arrive twice. So a later call can overtake it.
type line struct {
	w     *world
	place string  // for faults
	from  *server // nil: not a Chat server
	to    func() *server
}

func (l line) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, status.Error(codes.Unimplemented, "no streams")
}

func (l line) Invoke(ctx context.Context, method string, request, reply any, _ ...grpc.CallOption) error {
	w, to := l.w, l.to()
	w.add(l.place+" call", 1)
	if l.from != nil && l.from.step() != nil {
		return errGone
	}
	headers, _ := metadata.FromOutgoingContext(ctx)
	within := 5 * time.Second
	if end, ok := ctx.Deadline(); ok {
		within = time.Until(end)
	}
	serve := func() (proto.Message, error) {
		w.sleep(200*time.Microsecond, time.Millisecond)
		// The other server goes on when the caller has left. It knows how long the
		// caller waits, but not that the call was late.
		ctx, cancel := context.WithTimeout(metadata.NewIncomingContext(context.Background(), headers), within)
		defer cancel()
		copied := proto.CloneOf(request.(proto.Message))
		w.mu.Lock()
		slower := w.slowAt[to.addr]
		w.mu.Unlock()
		time.Sleep(slower)
		// A paused process reads the call when it goes on: it comes late.
		if to.step() != nil {
			return nil, errGone
		}
		answer, err := to.calls[method].Handler(to.impl[method], ctx, func(into any) error { proto.Merge(into.(proto.Message), copied); return nil }, nil)
		if m := w.accepts(to, copied); m != nil && err == nil {
			w.reach("before "+pointAnswer, m)
		}
		if r, ok := copied.(*chatv1.SettleRequest); ok {
			w.reported(r.Settled)
		}
		if to.step() != nil { // it answers when it goes on, and never when it is gone
			return nil, errGone
		}
		if err != nil {
			return nil, err
		}
		return answer.(proto.Message), nil
	}
	answers := make(chan error, 1) // room for the one answer that nobody waits for
	var answer proto.Message
	w.calls.Go(func() {
		if w.faults == nil {
			var err error
			answer, err = serve()
			answers <- err
			return
		}
		first := true
		err := w.faults.carry(l.place, true, func() error {
			if !first { // it came twice, or late: nobody hears the answer
				_, err := serve()
				return err
			}
			first = false
			var err error
			answer, err = serve()
			return err
		})
		if errors.Is(err, actor.ErrUnknown) {
			err = status.Error(codes.Unavailable, "the call was lost")
		}
		answers <- err
	})
	select {
	case err := <-answers:
		if err == nil {
			proto.Merge(reply.(proto.Message), answer)
			if m := w.accepts(to, request.(proto.Message)); m != nil {
				w.reach("after "+pointAnswer, m)
			}
		}
		return err
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

// front is what the Connection servers use. A call goes to any server: one that
// is not the user's master passes it on.
func (w *world) front() chatv1.ChatServiceClient {
	return chatv1.NewChatServiceClient(line{w, "connection", nil, func() *server { return w.servers[w.random(serverCount)] }})
}

// logs is what the consumers of Kafka use. They run on all servers. The ones of
// a server that is away have moved: see changeConsumer for the old ones.
type logs struct{ w *world }

func (l logs) Append(ctx context.Context, items []*chatv1.AppendItem) []chatv1.AppendResult {
	return l.w.running().router.Append(ctx, items)
}

func (l logs) AppendToGroup(ctx context.Context, item *chatv1.GroupAppendRequest) (*chatv1.LogPlace, chatv1.AppendResult) {
	return l.w.running().router.AppendToGroup(ctx, item)
}

func (l logs) ShardOf(user string) (shardroute.ShardID, bool) {
	return l.w.servers[0].router.ShardOf(user)
}

var errGone = status.Error(codes.Unavailable, "the process is gone")

// place says whether calls to it can arrive twice.
func (w *world) place(what string) bool {
	return strings.HasPrefix(what, "peer") || strings.HasPrefix(what, "connection")
}
