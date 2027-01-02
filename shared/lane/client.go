// Package lane carries many small gRPC calls between two servers in few network
// messages. A call keeps its contract: its handler, deadline, status and headers are
// those of a call of its own. Only the way changes: one stream for each pair of
// servers, on which the calls that wait at the same moment travel together.
//
// Like calls of their own, those of a lane have no order among each other. What is
// different: when a caller gives up before its deadline, the other server is not told.
package lane

import (
	"context"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	lanev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/lane/v1"
)

// alone is the size from which a request goes as a call of its own, so that it does
// not hold up the small ones.
const alone = 64 << 10

// Manners say how a method travels. The zero value is an urgent call: it goes at
// once, and takes along what waits.
type Manners struct {
	Wait   time.Duration // the call may wait this long for others
	Answer time.Duration // and so may its answer
	// OneWay: the call returns when it is on its way, and nobody hears whether it
	// worked. Only for a call that something else repeats.
	OneWay bool
}

// Client is a grpc.ClientConnInterface that sends unary calls through a lane. It
// opens the lane with the first call, and again after it was lost.
type Client struct {
	conn      *grpc.ClientConn
	manners   map[string]Manners // by full method
	intercept grpc.UnaryClientInterceptor

	running sync.WaitGroup

	mu      sync.Mutex
	current *session // nil: there is no lane now
	closed  bool
}

var _ grpc.ClientConnInterface = (*Client)(nil)

// NewClient makes a client that uses conn, which stays the caller's. intercept sees
// each call in the lane, and can be nil. Close must be called before that of conn.
func NewClient(conn *grpc.ClientConn, manners map[string]Manners, intercept grpc.UnaryClientInterceptor) *Client {
	return &Client{conn: conn, manners: manners, intercept: intercept}
}

// Close ends the lane. Open calls fail.
func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	if c.current != nil {
		c.current.cancel()
	}
	c.mu.Unlock()
	c.running.Wait()
}

// NewStream opens a stream of its own, beside the lane.
func (c *Client) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return c.conn.NewStream(ctx, desc, method, opts...)
}

// Invoke makes a call. One that is large, or has options, goes as a call of its own.
func (c *Client) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	request, isProto := args.(proto.Message)
	response, isToo := reply.(proto.Message)
	if !isProto || !isToo || special(opts) || proto.Size(request) >= alone {
		return c.conn.Invoke(ctx, method, args, reply, opts...)
	}
	if c.intercept == nil {
		return c.call(ctx, method, request, response)
	}
	return c.intercept(ctx, method, args, reply, c.conn, func(ctx context.Context, method string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		return c.call(ctx, method, request, response)
	})
}

// special reports whether there are options that a lane does not know. The generated
// clients always say that the name of the method is fixed, which changes nothing here.
func special(opts []grpc.CallOption) bool {
	return slices.ContainsFunc(opts, func(o grpc.CallOption) bool {
		_, harmless := o.(grpc.StaticMethodCallOption)
		return !harmless
	})
}

func (c *Client) call(ctx context.Context, method string, request, response proto.Message) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	body, err := proto.Marshal(request)
	if err != nil {
		return status.Errorf(codes.Internal, "encode the request: %v", err)
	}
	how := c.manners[method]
	call := &lanev1.Call{Method: method, Request: body, AnswerWaitUs: how.Answer.Microseconds()}
	if end, ok := ctx.Deadline(); ok {
		call.LimitUs = max(1, time.Until(end).Microseconds())
	}
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		for key, values := range md {
			for _, v := range values {
				call.Headers = append(call.Headers, &lanev1.Header{Key: key, Value: []byte(v)})
			}
		}
	}
	s, err := c.session()
	if err != nil {
		return err
	}
	if how.OneWay {
		if !s.out.add(ctx, s.done, call, len(body), how.Wait) {
			return s.failure(ctx)
		}
		return nil
	}
	answered := s.expect(call)
	defer s.forget(call)
	if !s.out.add(ctx, s.done, call, len(body), how.Wait) {
		return s.failure(ctx)
	}
	select {
	case a := <-answered:
		return read(a, response)
	case <-ctx.Done():
		s.out.remove(func(waiting *lanev1.Call) bool { return waiting == call })
		return s.failure(ctx)
	case <-s.done:
		select {
		case a := <-answered: // it came just before the end
			return read(a, response)
		default:
			return s.failure(ctx)
		}
	}
}

func read(a *lanev1.Answer, response proto.Message) error {
	if a.Code != 0 {
		return status.Error(codes.Code(a.Code), a.Message)
	}
	if err := proto.Unmarshal(a.Response, response); err != nil {
		return status.Errorf(codes.Internal, "decode the answer: %v", err)
	}
	return nil
}

// session returns the lane that is open, or opens one.
func (c *Client) session() (*session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, status.Error(codes.Canceled, "the lane is closed")
	}
	if c.current != nil {
		return c.current, nil
	}
	// It lives longer than the call that opens it.
	ctx, cancel := context.WithCancel(context.Background())
	s := &session{cancel: cancel, out: newOutbox[*lanev1.Call](), done: make(chan struct{}), open: map[uint64]chan<- *lanev1.Answer{}}
	c.current = s
	c.running.Go(func() {
		err := s.run(ctx, c.conn)
		c.mu.Lock()
		c.current = nil // the next call opens a new one
		if c.closed {
			err = status.Error(codes.Canceled, "the lane is closed")
		}
		c.mu.Unlock()
		s.err = err
		close(s.done)
	})
	return s, nil
}

// session is one stream, from its opening to its end.
type session struct {
	cancel context.CancelFunc
	out    *outbox[*lanev1.Call]
	err    error         // set before done is closed
	done   chan struct{} // the lane has ended

	mu   sync.Mutex
	last uint64
	open map[uint64]chan<- *lanev1.Answer // calls that wait for an answer
}

// run carries calls until the stream ends, and returns why, as a gRPC status.
func (s *session) run(ctx context.Context, conn *grpc.ClientConn) error {
	defer s.cancel()
	stream, err := lanev1.NewLaneServiceClient(conn).Carry(ctx)
	if err != nil {
		return lost(err)
	}
	ended := make(chan error, 1)
	go func() {
		defer s.cancel() // ends the loop below
		ended <- s.receive(stream)
	}()
	for {
		calls, ok := s.out.next(ctx, nil)
		if !ok || stream.Send(&lanev1.Calls{Calls: calls}) != nil {
			break // receive knows the reason
		}
	}
	s.cancel()
	return lost(<-ended)
}

func (s *session) receive(stream grpc.BidiStreamingClient[lanev1.Calls, lanev1.Answers]) error {
	for {
		answers, err := stream.Recv()
		if err != nil {
			return err
		}
		for _, a := range answers.Answers {
			s.mu.Lock()
			waiting := s.open[a.Id]
			delete(s.open, a.Id)
			s.mu.Unlock()
			if waiting != nil {
				waiting <- a // has room for the only answer
			}
		}
	}
}

// expect gives the call a number, and returns where its answer will come.
func (s *session) expect(call *lanev1.Call) <-chan *lanev1.Answer {
	answer := make(chan *lanev1.Answer, 1)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.last++
	call.Id = s.last
	s.open[call.Id] = answer
	return answer
}

func (s *session) forget(call *lanev1.Call) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.open, call.Id)
}

// failure is the error of a call that got no answer.
func (s *session) failure(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	<-s.done
	return s.err
}

// lost turns the end of a stream into the error of its calls. Whatever ended it, for
// them the other server was away.
func lost(err error) error {
	if code := status.Code(err); code == codes.Unimplemented {
		return status.Error(code, "the other server has no lanes")
	}
	return status.Errorf(codes.Unavailable, "the lane ended: %v", status.Convert(err).Message())
}
