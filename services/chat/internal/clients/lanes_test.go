package clients

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/lane"
)

type connections struct {
	connectionv1.UnimplementedConnectionServiceServer
	alone, pushes atomic.Int64 // calls of their own, and all pushes
}

func (c *connections) Push(context.Context, *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
	c.pushes.Add(1)
	return &connectionv1.PushResponse{Result: connectionv1.PushResult_PUSH_RESULT_QUEUED}, nil
}

// A dead server must not hold up the calls to others, in lanes as without them.
func TestPoolWithLanes(t *testing.T) {
	for name, lanes := range map[string]bool{"own streams": false, "lanes": true} {
		t.Run(name, func(t *testing.T) {
			api := &connections{}
			rpc := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
				api.alone.Add(1)
				return next(ctx, req)
			}))
			far := lane.NewServer(rpc)
			connectionv1.RegisterConnectionServiceServer(far, api)
			alive, dead := listen(t), listen(t) // nobody accepts at the second one
			served := make(chan struct{})
			go func() { defer close(served); _ = rpc.Serve(alive) }()
			pool := NewPool(func(bool) {})
			if lanes {
				pool.UseLanes(func(c *grpc.ClientConn) *lane.Client { return lane.NewClient(c, nil, nil) })
			}
			push := func(ctx context.Context, conn grpc.ClientConnInterface) error {
				_, err := connectionv1.NewConnectionServiceClient(conn).Push(ctx, &connectionv1.PushRequest{})
				return err
			}
			stuck := make(chan error, 1)
			go func() { stuck <- pool.Try(t.Context(), dead.Addr().String(), time.Second, push) }()
			for range 50 {
				if err := pool.Try(t.Context(), alive.Addr().String(), 5*time.Second, push); err != nil {
					t.Fatal(err)
				}
			}
			if err := <-stuck; err == nil || !Temporary(err) {
				t.Errorf("the dead server: %v", err)
			}
			want := int64(50)
			if lanes {
				want = 0
			}
			if api.alone.Load() != want || api.pushes.Load() != 50 {
				t.Errorf("%d pushes, %d of them alone", api.pushes.Load(), api.alone.Load())
			}
			pool.Close()
			far.Stop()
			rpc.Stop()
			far.Wait()
			<-served
		})
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}
