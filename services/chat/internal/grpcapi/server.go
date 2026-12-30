// Package grpcapi serves ChatService and ReplicaService. A handler checks the
// request and who may do it, and gives it to the user's actor or master.
package grpcapi

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cluster"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/shard"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

const (
	maxReads       = 100
	maxAppendItems = 256
	maxAppendBytes = 1 << 20
	requestLimit   = 5 * time.Second // for callers without a limit
)

// Deps are what the handlers use.
type Deps struct {
	Router  *cluster.Router
	Access  *access.Checker
	Shards  map[shardroute.ShardID]*shard.Shard
	Trace   func(context.Context) map[string]string
	Metrics *metrics.Metrics
	Log     *slog.Logger
	// Stopping ends the streams to the slaves.
	Stopping <-chan struct{}
	// Journal: a caller of Append hears who has the entries also if one of the logs
	// takes longer than he waits.
	Journal bool
}

type server struct {
	chatv1.UnimplementedChatServiceServer
	chatv1.UnimplementedReplicaServiceServer
	Deps
}

// Register adds both services, and the one for the other Chat servers.
func Register(r grpc.ServiceRegistrar, d Deps) {
	s := &server{Deps: d}
	chatv1.RegisterChatServiceServer(r, s)
	chatv1.RegisterReplicaServiceServer(r, s)
	cluster.RegisterPeer(r, d.Router)
}

func invalid(field string) error {
	return status.Errorf(codes.InvalidArgument, "%s is not valid", field)
}

// parse reads the user and device of a request.
func parse(user, device string) (userlog.UserID, userlog.DeviceID, error) {
	if !isID(user) {
		return userlog.UserID{}, userlog.DeviceID{}, invalid("user_id")
	}
	if !isID(device) {
		return userlog.UserID{}, userlog.DeviceID{}, invalid("device_id")
	}
	u, _ := userlog.ParseID[userlog.UserID](user) // checked above
	d, _ := userlog.ParseID[userlog.DeviceID](device)
	return u, d, nil
}

// do runs an operation at the user's master. call passes the request on; then
// here is false.
func do[Req, Resp any](ctx context.Context, s *server, u userlog.UserID, prepare cluster.Prepare, req *Req,
	call func(chatv1.ChatServiceClient, context.Context, *Req, ...grpc.CallOption) (*Resp, error),
) (resp *Resp, here bool, err error) {
	answer, here, err := s.Router.Do(ctx, u, prepare, func(ctx context.Context, conn grpc.ClientConnInterface) (err error) {
		resp, err = call(chatv1.NewChatServiceClient(conn), ctx, req)
		return err
	})
	switch {
	case errors.Is(err, userlog.ErrNoDevice):
		err = status.Error(codes.NotFound, "the device is not known")
	case errors.Is(err, userlog.ErrDeviceGone):
		err = status.Error(codes.PermissionDenied, "the device is not in use any more")
	}
	if err != nil {
		return nil, here, err
	}
	if here {
		if resp, _ = answer.(*Resp); resp == nil {
			resp = new(Resp)
		}
	}
	return resp, here, nil
}

func (s *server) Send(ctx context.Context, r *chatv1.SendRequest) (*chatv1.SendResponse, error) {
	start := time.Now()
	resp, here, err := s.send(ctx, r)
	if !here {
		return resp, err // the master counts it
	}
	result := strings.ToLower(strings.TrimPrefix(resp.GetResult().String(), "SEND_RESULT_"))
	if err != nil {
		result = strings.ToLower(status.Code(err).String())
	}
	s.Metrics.Sends.WithLabelValues(result).Inc()
	s.Metrics.SendSeconds.Observe(time.Since(start).Seconds())
	return resp, err
}

// errUnknownChat ends a send without asking the log: there must be no log for
// somebody who does not exist.
var errUnknownChat = errors.New("no such user")

// send returns with here = false if another server has answered.
func (s *server) send(ctx context.Context, r *chatv1.SendRequest) (_ *chatv1.SendResponse, here bool, err error) {
	sender, _, err := parse(r.GetSender().GetUserId(), r.GetSender().GetDeviceId())
	if err != nil {
		return nil, true, err
	}
	direct := r.GetChat().GetKind() == commonv1.ChatKind_CHAT_KIND_DIRECT
	content, ok := clean(r.Content)
	if !ok || !isMessageID(r.MessageId) || r.PrevId != "" && !isID(r.PrevId) || r.PrevId == r.MessageId ||
		!isChat(r.Chat) || direct && r.Chat.Id == sender.String() {
		return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_INVALID}, true, nil
	}
	op := userlog.Send{SendRequest: proto.CloneOf(r), Chat: r.Chat, Trace: s.Trace(ctx)}
	op.Content = content
	owner, check := sender, s.checkGroup
	if direct {
		owner, _ = userlog.ParseID[userlog.UserID](r.Chat.Id) // checked by isChat
		op.Chat, check = userlog.Direct(sender.String()), s.checkDirect
	}
	resp, here, err := do(ctx, s, owner, func(ctx context.Context) (actor.Op, error) {
		if err := check(ctx, &op); errors.Is(err, errUnknownChat) {
			return nil, err
		} else if err != nil {
			s.Log.WarnContext(ctx, "cannot check who may send", "err", err)
			return nil, status.Error(codes.Unavailable, "cannot check who may send, try again")
		}
		return actor.Send{Send: op}, nil
	}, r, chatv1.ChatServiceClient.Send)
	if errors.Is(err, errUnknownChat) {
		return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_UNKNOWN_CHAT}, true, nil
	}
	return resp, here, err
}

// checkDirect fills in what blocks and accounts say about a direct message.
func (s *server) checkDirect(ctx context.Context, op *userlog.Send) error {
	ofSender, ofReceiver, err := s.Access.Direct(ctx, op.Sender.UserId, op.SendRequest.Chat.Id)
	switch {
	case errors.Is(err, access.ErrNotFound), err == nil && !ofReceiver.Active:
		return errUnknownChat
	case err != nil:
		return err
	case !ofSender.Active:
		op.Refusal = chatv1.SendResult_SEND_RESULT_NOT_ALLOWED
	case ofSender.Blocked:
		op.Refusal = chatv1.SendResult_SEND_RESULT_YOU_BLOCKED_USER
	default:
		op.Hidden = ofReceiver.Blocked
	}
	return nil
}

// checkGroup fills in the sender's role.
func (s *server) checkGroup(ctx context.Context, op *userlog.Send) error {
	group, err := s.Access.Members(ctx, op.Chat.Id, op.Sender.UserId)
	switch {
	case errors.Is(err, access.ErrNotFound):
		op.Refusal = chatv1.SendResult_SEND_RESULT_UNKNOWN_CHAT
	case err != nil:
		return err
	case group.Roles[op.Sender.UserId] == "":
		op.Refusal = chatv1.SendResult_SEND_RESULT_NOT_MEMBER
	default:
		op.Admin, op.AdminsOnly = group.Roles[op.Sender.UserId] == access.Admin, group.AdminsOnly
		op.GroupVersion = group.Version
	}
	return nil
}

func (s *server) AckLog(ctx context.Context, r *chatv1.AckLogRequest) (*chatv1.AckLogResponse, error) {
	u, d, err := parse(r.GetUserId(), r.GetDeviceId())
	if err != nil {
		return nil, err
	}
	if r.Seq < 0 {
		return nil, invalid("seq")
	}
	resp, _, err := do(ctx, s, u, cluster.Just(actor.Ack{Device: d, Seq: r.Seq, Conn: r.ConnId}), r, chatv1.ChatServiceClient.AckLog)
	return resp, err
}

func (s *server) MarkRead(ctx context.Context, r *chatv1.MarkReadRequest) (*chatv1.MarkReadResponse, error) {
	u, d, err := parse(r.GetUserId(), r.GetDeviceId())
	if err != nil {
		return nil, err
	}
	if !isChat(r.Chat) {
		return nil, invalid("chat")
	}
	if len(r.Read) == 0 || len(r.Read) > maxReads {
		return nil, invalid("read")
	}
	for _, up := range r.Read {
		if !isID(up.GetSenderId()) || !isID(up.GetUpTo().GetMessageId()) || up.UpTo.SavedAtMs < 1 {
			return nil, invalid("read")
		}
	}
	resp, _, err := do(ctx, s, u, func(ctx context.Context) (actor.Op, error) {
		upTo, err := s.readable(ctx, r)
		return actor.MarkRead{Read: userlog.Read{Device: d.String(), Chat: r.Chat, UpTo: upTo, Trace: s.Trace(ctx)}}, err
	}, r, chatv1.ChatServiceClient.MarkRead)
	return resp, err
}

// readable returns the positions whose senders belong to the chat. A member can
// have left the group in the meantime: their messages need no tick.
func (s *server) readable(ctx context.Context, r *chatv1.MarkReadRequest) ([]*chatv1.ReadUpTo, error) {
	if r.Chat.Kind == commonv1.ChatKind_CHAT_KIND_DIRECT {
		for _, up := range r.Read {
			if up.SenderId != r.Chat.Id {
				return nil, invalid("read")
			}
		}
		return r.Read, nil
	}
	users := []string{r.UserId}
	for _, up := range r.Read {
		users = append(users, up.SenderId)
	}
	group, err := s.Access.Members(ctx, r.Chat.Id, users...)
	switch {
	case errors.Is(err, access.ErrNotFound), err == nil && group.Roles[r.UserId] == "":
		return nil, status.Error(codes.PermissionDenied, "not a member of the group")
	case err != nil:
		s.Log.WarnContext(ctx, "cannot check the members", "err", err)
		return nil, status.Error(codes.Unavailable, "cannot check the members, try again")
	}
	var known []*chatv1.ReadUpTo
	for _, up := range r.Read {
		if group.Roles[up.SenderId] != "" {
			known = append(known, up)
		}
	}
	return known, nil
}

func (s *server) DeleteChat(ctx context.Context, r *chatv1.DeleteChatRequest) (*chatv1.DeleteChatResponse, error) {
	u, d, err := parse(r.GetUserId(), r.GetDeviceId())
	switch {
	case err != nil:
		return nil, err
	case !isID(r.OpId):
		return nil, invalid("op_id")
	case !isChat(r.Chat):
		return nil, invalid("chat")
	case r.UpToMs < 1:
		return nil, invalid("up_to_ms")
	}
	op := actor.DeleteChat{Op: r.OpId, Device: d.String(), Chat: r.Chat, UpToMs: r.UpToMs}
	resp, _, err := do(ctx, s, u, cluster.Just(op), r, chatv1.ChatServiceClient.DeleteChat)
	return resp, err
}

func (s *server) Attach(ctx context.Context, r *chatv1.AttachRequest) (*chatv1.AttachResponse, error) {
	u, d, err := parse(r.GetUserId(), r.GetDeviceId())
	switch {
	case err != nil:
		return nil, err
	case r.GetRoute().GetServer() == "" || !isID(r.Route.ConnId):
		return nil, invalid("route")
	case r.SavedSeq < 0:
		return nil, invalid("saved_seq")
	}
	op := actor.Attach{Device: d, Route: actor.Route{Server: r.Route.Server, Conn: r.Route.ConnId}, Saved: r.SavedSeq}
	resp, _, err := do(ctx, s, u, cluster.Just(op), r, chatv1.ChatServiceClient.Attach)
	return resp, err
}

func (s *server) Detach(ctx context.Context, r *chatv1.DetachRequest) (*chatv1.DetachResponse, error) {
	u, d, err := parse(r.GetUserId(), r.GetDeviceId())
	if err != nil {
		return nil, err
	}
	if !isID(r.ConnId) {
		return nil, invalid("conn_id")
	}
	resp, _, err := do(ctx, s, u, cluster.Just(actor.Detach{Device: d, Conn: r.ConnId}), r, chatv1.ChatServiceClient.Detach)
	return resp, err
}

func (s *server) RegisterDevice(ctx context.Context, r *chatv1.RegisterDeviceRequest) (*chatv1.RegisterDeviceResponse, error) {
	u, d, err := parse(r.GetUserId(), r.GetDeviceId())
	switch {
	case err != nil:
		return nil, err
	case r.Kind != commonv1.DeviceKind_DEVICE_KIND_PHONE && r.Kind != commonv1.DeviceKind_DEVICE_KIND_WEB:
		return nil, invalid("kind")
	case r.InheritFromDeviceId != "" && !isID(r.InheritFromDeviceId):
		return nil, invalid("inherit_from_device_id")
	}
	op := actor.RegisterDevice{Device: d, Kind: r.Kind, InheritFrom: r.InheritFromDeviceId}
	resp, _, err := do(ctx, s, u, cluster.Just(op), r, chatv1.ChatServiceClient.RegisterDevice)
	if status.Code(err) == codes.PermissionDenied {
		return nil, status.Error(codes.FailedPrecondition, "the device or its account was removed")
	}
	return resp, err
}

func (s *server) Append(ctx context.Context, r *chatv1.AppendRequest) (*chatv1.AppendResponse, error) {
	if len(r.GetItems()) > maxAppendItems || proto.Size(r) > maxAppendBytes+maxMessage {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d items or %d bytes", maxAppendItems, maxAppendBytes)
	}
	for _, item := range r.Items {
		if err := checkItem(item); err != nil {
			return nil, err
		}
	}
	if !s.Journal {
		return &chatv1.AppendResponse{Results: s.Router.Append(ctx, r.Items)}, nil
	}
	results, err := s.Router.AppendFor(ctx, r.Items)
	if err != nil {
		return nil, err
	}
	return &chatv1.AppendResponse{Results: results}, nil
}

func checkItem(item *chatv1.AppendItem) error {
	e := item.GetEntry()
	if !isID(item.GetUserId()) {
		return invalid("user_id")
	}
	if e.GetBody() == nil || !isID(e.GetEntryId()) && e.GetReceipts() == nil {
		return invalid("entry")
	}
	if m := e.GetMessage(); m != nil &&
		(m.MessageId != e.EntryId || !isID(m.SenderId) || !isID(m.SenderDeviceId) || !isChat(m.Chat) || m.SavedAtMs < 1) {
		return invalid("message")
	}
	return nil
}

// Follow sends every saved batch of a shard to a slave.
func (s *server) Follow(r *chatv1.FollowRequest, stream grpc.ServerStreamingServer[chatv1.CacheUpdate]) error {
	sh := s.Shards[shardroute.ShardID(r.GetShardId())]
	if sh == nil {
		return status.Error(codes.FailedPrecondition, "not a server of this shard")
	}
	follower, leave, ok := sh.Join()
	if !ok {
		return status.Error(codes.FailedPrecondition, "not the master")
	}
	defer leave()
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	for {
		select {
		case update := <-follower.Updates:
			if err := stream.Send(update); err != nil {
				return err
			}
		case <-follower.Gone:
			return status.Error(codes.Unavailable, "too slow, or no longer the master")
		case <-s.Stopping:
			return status.Error(codes.Unavailable, "shutting down")
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		}
	}
}

// Protect gives every call a time limit, and keeps a bug in one call from ending
// the server.
func Protect(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (_ any, err error) {
		ctx, cancel := context.WithTimeout(ctx, requestLimit)
		defer cancel()
		defer func() {
			if v := recover(); v != nil {
				// Not the value: it could hold message text.
				log.ErrorContext(ctx, "panic in a call", "method", info.FullMethod, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		if from, ok := req.(interface{ GetUserId() string }); ok {
			ctx = logging.With(ctx, slog.String(logging.KeyUserID, from.GetUserId()))
		}
		return next(ctx, req)
	}
}
