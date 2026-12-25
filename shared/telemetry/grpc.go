package telemetry

import (
	"context"
	"path"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// ServerOptions add traces and rpc_server_duration_seconds to a gRPC server.
func (t *Telemetry) ServerOptions() []grpc.ServerOption {
	observe := func(ctx context.Context, method string, start time.Time, err error, stream bool) {
		code, took := status.Code(err), time.Since(start)
		t.metrics.rpcServer.WithLabelValues(method, code.String()).Observe(took.Seconds())
		t.problems.call(ctx, method, code, took, stream)
	}
	return []grpc.ServerOption{
		grpc.StatsHandler(otelgrpc.NewServerHandler(
			otelgrpc.WithTracerProvider(t.traces), otelgrpc.WithPropagators(t.propagator))),
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			start := time.Now()
			resp, err := next(ctx, req)
			observe(ctx, info.FullMethod, start, err, false)
			return resp, err
		}),
		grpc.ChainStreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			start := time.Now()
			err := next(srv, stream)
			observe(stream.Context(), info.FullMethod, start, err, true)
			return err
		}),
	}
}

// DialOptions add traces and dependency_duration_seconds to the client of
// another service. Each try of a call is measured.
//
// They also keep the client ready. By default gRPC disconnects after 30 quiet
// minutes, and before the next call it asks DNS for a service config, which we
// do not use. That question leaves our network, and a slow answer would stop
// the call.
func (t *Telemetry) DialOptions(dependency string) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithDisableServiceConfig(),
		grpc.WithIdleTimeout(0),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(
			otelgrpc.WithTracerProvider(t.traces), otelgrpc.WithPropagators(t.propagator))),
		grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			done := t.Dependency(ctx, dependency, path.Base(method))
			err := invoke(ctx, method, req, reply, cc, opts...)
			done(err)
			return err
		}),
	}
}
