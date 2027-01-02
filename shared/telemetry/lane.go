package telemetry

import (
	"context"
	"path"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// LaneServer does for the calls in a lane what ServerOptions do for other calls.
func (t *Telemetry) LaneServer() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		headers, _ := metadata.FromIncomingContext(ctx)
		ctx = t.propagator.Extract(ctx, metadataCarrier(headers))
		ctx, span := t.tracer.Start(ctx, strings.TrimPrefix(info.FullMethod, "/"), trace.WithSpanKind(trace.SpanKindServer))
		start := time.Now()
		resp, err := next(ctx, req)
		t.served(ctx, info.FullMethod, start, err, false)
		endSpan(span, err)
		return resp, err
	}
}

// LaneClient does for the calls in a lane what DialOptions do for other calls.
func (t *Telemetry) LaneClient(dependency string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, span := t.tracer.Start(ctx, strings.TrimPrefix(method, "/"), trace.WithSpanKind(trace.SpanKindClient))
		headers, _ := metadata.FromOutgoingContext(ctx) // a copy
		if headers == nil {
			headers = metadata.MD{}
		}
		t.propagator.Inject(ctx, metadataCarrier(headers))
		done := t.Dependency(ctx, dependency, path.Base(method))
		err := invoke(metadata.NewOutgoingContext(ctx, headers), method, req, reply, cc, opts...)
		done(err)
		endSpan(span, err)
		return err
	}
}

func (t *Telemetry) served(ctx context.Context, method string, start time.Time, err error, stream bool) {
	code, took := status.Code(err), time.Since(start)
	t.metrics.rpcServer.WithLabelValues(method, code.String()).Observe(took.Seconds())
	t.problems.call(ctx, method, code, took, stream)
}

// metadataCarrier holds a trace in the headers of a call.
type metadataCarrier metadata.MD

func (m metadataCarrier) Get(key string) string {
	if v := metadata.MD(m).Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

func (m metadataCarrier) Set(key, value string) { metadata.MD(m).Set(key, value) }

func (m metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}
