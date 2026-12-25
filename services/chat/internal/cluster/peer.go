package cluster

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
)

// A consumer of user.events runs on any Chat server, but only the master may
// change the user's devices. proto/chat/v1 has no call for that, so Chat servers
// use this small service among themselves. It carries the event as it is.
const userEventMethod = "/chat.internal.PeerService/ApplyUserEvent"

// Peer applies events that another Chat server passes on.
type Peer interface {
	UserEvent(ctx context.Context, e *userv1.UserEvent) error
}

var peerService = grpc.ServiceDesc{
	ServiceName: "chat.internal.PeerService",
	HandlerType: (*Peer)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "ApplyUserEvent",
		Handler: func(srv any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
			event := &userv1.UserEvent{}
			if err := decode(event); err != nil {
				return nil, err
			}
			apply := func(ctx context.Context, req any) (any, error) {
				return &emptypb.Empty{}, srv.(Peer).UserEvent(ctx, req.(*userv1.UserEvent))
			}
			if intercept == nil {
				return apply(ctx, event)
			}
			return intercept(ctx, event, &grpc.UnaryServerInfo{Server: srv, FullMethod: userEventMethod}, apply)
		},
	}},
}

// RegisterPeer adds the service to a gRPC server.
func RegisterPeer(s grpc.ServiceRegistrar, p Peer) { s.RegisterService(&peerService, p) }

func forwardUserEvent(ctx context.Context, conn *grpc.ClientConn, e *userv1.UserEvent) error {
	return conn.Invoke(ctx, userEventMethod, e, &emptypb.Empty{})
}
