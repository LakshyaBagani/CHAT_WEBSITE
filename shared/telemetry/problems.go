package telemetry

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// maxLines is how many lines a second there can be about the same problem. In
// an overload thousands of requests can fail each second, and a line for each
// would make it worse. The metrics count all of them.
const maxLines = 5

// LogProblems writes a line to log for each request, and each call to another
// system, that fails or takes at least slow. With 0 it writes only the failed
// ones. Call it in main, before the first request: without it there are no
// lines.
//
// A line has the names that are labels of the metrics, the time it took, and the
// fields of the context, such as trace_id. It never has a path, a header or a
// body.
func (t *Telemetry) LogProblems(log *slog.Logger, slow time.Duration) {
	t.problems = newProblems(log, slow)
}

// problems writes the lines, and leaves out what is too much.
type problems struct {
	log  *slog.Logger
	slow time.Duration // 0: nothing is slow

	mu     sync.Mutex
	quotas map[problem]*quota
}

const (
	kindHTTP       = "http"       // a request to this service
	kindRPC        = "rpc"        // a call to this service
	kindDependency = "dependency" // a call to another system
)

// problem says what went wrong. It has the values of the metric labels, so there
// is only a limited number of different ones.
type problem struct {
	kind      string
	name      string // the route, the method or the dependency
	status    int    // of a request
	result    string // the code of a call, or the result of a dependency
	operation string // of a dependency
}

// quota counts the lines about one problem.
type quota struct {
	since   time.Time // when the current second began
	written int       // in this second
	skipped int       // since the last line
}

func newProblems(log *slog.Logger, slow time.Duration) *problems {
	return &problems{log: log, slow: slow, quotas: map[problem]*quota{}}
}

// request looks at an answered HTTP request. waits is true if it takes long on
// purpose.
func (p *problems) request(ctx context.Context, route string, code int, took time.Duration, waits bool) {
	// Without a caller nobody got the answer, and it can be the result of that.
	failed := code >= http.StatusInternalServerError && ctx.Err() == nil
	if failed || !waits && p.isSlow(took) {
		p.write(ctx, problem{kind: kindHTTP, name: route, status: code}, failed, took, nil)
	}
}

// call looks at an answered gRPC call. waits is true for a stream, which can
// last for hours.
func (p *problems) call(ctx context.Context, method string, code codes.Code, took time.Duration, waits bool) {
	failed := isFailure(code)
	if failed || !waits && p.isSlow(took) {
		p.write(ctx, problem{kind: kindRPC, name: method, result: code.String()}, failed, took, nil)
	}
}

// dependency looks at a finished call to another system.
func (p *problems) dependency(ctx context.Context, name, operation, result string, err error, took time.Duration) {
	failed := result != resultCanceled && isFailure(status.Code(err))
	if failed || p.isSlow(took) {
		p.write(ctx, problem{kind: kindDependency, name: name, operation: operation, result: result}, failed, took, err)
	}
}

func (p *problems) isSlow(took time.Duration) bool { return p.slow > 0 && took >= p.slow }

// isFailure is true for the codes that mean a defect or an overload. The others
// are answers, or the caller has left.
func isFailure(code codes.Code) bool {
	switch code {
	case codes.Unknown, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Unimplemented,
		codes.Internal, codes.Unavailable, codes.DataLoss:
		return true
	}
	return false
}

// write writes the line, unless there were enough about this problem. err is the
// reason, if it is known.
func (p *problems) write(ctx context.Context, what problem, failed bool, took time.Duration, err error) {
	if !p.log.Enabled(ctx, slog.LevelWarn) {
		return
	}
	skipped, ok := p.allow(what)
	if !ok {
		return
	}
	message := "slow"
	if failed {
		message = "failed"
	}
	attrs := append(what.attrs(), slog.Int64("duration_ms", took.Milliseconds()))
	if s, ok := status.FromError(err); err != nil && ok {
		// Only the code: the text could repeat what a user sent.
		attrs = append(attrs, slog.String("code", s.Code().String()))
	} else if err != nil {
		attrs = append(attrs, slog.String("err", err.Error()))
	}
	if skipped > 0 {
		attrs = append(attrs, slog.Int("skipped", skipped))
	}
	p.log.LogAttrs(ctx, slog.LevelWarn, message, attrs...)
}

func (w problem) attrs() []slog.Attr {
	kind := slog.String("kind", w.kind)
	switch w.kind {
	case kindHTTP:
		return []slog.Attr{kind, slog.String("route", w.name), slog.Int("status", w.status)}
	case kindRPC:
		return []slog.Attr{kind, slog.String("method", w.name), slog.String("code", w.result)}
	default:
		return []slog.Attr{kind, slog.String("dependency", w.name), slog.String("operation", w.operation), slog.String("result", w.result)}
	}
}

// allow decides whether a line may be written, and says how many were left out
// since the last one.
func (p *problems) allow(what problem) (skipped int, ok bool) {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	q := p.quotas[what]
	if q == nil {
		q = &quota{}
		p.quotas[what] = q
	}
	if now.Sub(q.since) >= time.Second {
		q.since, q.written = now, 0
	}
	if q.written == maxLines {
		q.skipped++
		return 0, false
	}
	q.written++
	skipped, q.skipped = q.skipped, 0
	return skipped, true
}
