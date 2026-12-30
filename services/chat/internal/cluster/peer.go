package cluster

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
)

// A consumer of Kafka runs on any Chat server, but only the master may change a
// user's devices, or knows a user's tasks. proto/chat/v1 has no call for that, so
// Chat servers use this small service among themselves.
const (
	peerServiceName = "chat.internal.PeerService"
	userEventMethod = "ApplyUserEvent" // carries the event as it is
	settleMethod    = "Settle"

	groupAppendMethod = "AppendToGroup"
)

// Peer applies what another Chat server passes on.
type Peer interface {
	UserEvent(ctx context.Context, e *userv1.UserEvent) error
	SettleHere(done []*chatv1.Settled)
	AppendToGroup(ctx context.Context, item *chatv1.GroupAppendRequest) (*chatv1.LogPlace, chatv1.AppendResult)
}

var peerService = grpc.ServiceDesc{
	ServiceName: peerServiceName,
	HandlerType: (*Peer)(nil),
	Methods: []grpc.MethodDesc{
		peerMethod(userEventMethod, func(ctx context.Context, p Peer, e *userv1.UserEvent) error { return p.UserEvent(ctx, e) }),
		peerMethod(settleMethod, func(_ context.Context, p Peer, r *chatv1.SettleRequest) error {
			p.SettleHere(r.Settled)
			return nil
		}),
		answeringMethod(groupAppendMethod, func(ctx context.Context, p Peer, r *chatv1.GroupAppendRequest) (proto.Message, error) {
			place, result := p.AppendToGroup(ctx, r)
			return &chatv1.GroupAppendResponse{Result: result, Place: place}, nil
		}),
	},
}

// peerMethod describes a call with an empty answer.
func peerMethod[Request any](name string, run func(context.Context, Peer, *Request) error) grpc.MethodDesc {
	return answeringMethod(name, func(ctx context.Context, p Peer, r *Request) (proto.Message, error) {
		return &emptypb.Empty{}, run(ctx, p, r)
	})
}

func answeringMethod[Request any](name string, run func(context.Context, Peer, *Request) (proto.Message, error)) grpc.MethodDesc {
	return grpc.MethodDesc{
		MethodName: name,
		Handler: func(srv any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
			request := new(Request)
			if err := decode(request); err != nil {
				return nil, err
			}
			apply := func(ctx context.Context, request any) (any, error) {
				return run(ctx, srv.(Peer), request.(*Request))
			}
			if intercept == nil {
				return apply(ctx, request)
			}
			return intercept(ctx, request, &grpc.UnaryServerInfo{Server: srv, FullMethod: fullMethod(name)}, apply)
		},
	}
}

func fullMethod(name string) string { return "/" + peerServiceName + "/" + name }

// RegisterPeer adds the service to a gRPC server.
func RegisterPeer(s grpc.ServiceRegistrar, p Peer) { s.RegisterService(&peerService, p) }

func forwardUserEvent(ctx context.Context, conn grpc.ClientConnInterface, e *userv1.UserEvent) error {
	return conn.Invoke(ctx, fullMethod(userEventMethod), e, &emptypb.Empty{})
}

func forwardSettled(ctx context.Context, conn grpc.ClientConnInterface, done []*chatv1.Settled) error {
	return conn.Invoke(ctx, fullMethod(settleMethod), &chatv1.SettleRequest{Settled: done}, &emptypb.Empty{})
}
