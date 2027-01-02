package lane

import (
	"context"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	lanev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/lane/v1"
)

// maxRunning limits the calls of one lane that run at the same time. Then it is not
// read any more, and the callers on the other side wait.
const maxRunning = 1024

// maxAnswer is below what a gRPC client takes. A larger answer fails alone; on its way it
// would end the lane for all calls.
const maxAnswer = 3 << 20

// Server answers the calls that come through lanes. It is a grpc.ServiceRegistrar:
// the services that are registered here can be called in both ways.
type Server struct {
	lanev1.UnimplementedLaneServiceServer
	rpc       grpc.ServiceRegistrar
	intercept []grpc.UnaryServerInterceptor
	methods   map[string]method

	stopping chan struct{}
	stop     sync.Once
	readers  sync.WaitGroup
}

type method struct {
	service any
	handle  grpc.MethodHandler
}

// NewServer adds lanes to a gRPC server. The first interceptor is the outermost one;
// those of the gRPC server do not see calls in lanes. Register all services before the
// gRPC server starts.
func NewServer(rpc grpc.ServiceRegistrar, intercept ...grpc.UnaryServerInterceptor) *Server {
	s := &Server{rpc: rpc, intercept: intercept, methods: map[string]method{}, stopping: make(chan struct{})}
	lanev1.RegisterLaneServiceServer(rpc, s)
	return s
}

// RegisterService implements grpc.ServiceRegistrar.
func (s *Server) RegisterService(desc *grpc.ServiceDesc, service any) {
	s.rpc.RegisterService(desc, service)
	for _, m := range desc.Methods {
		s.methods["/"+desc.ServiceName+"/"+m.MethodName] = method{service, m.Handler}
	}
}

// Stop ends all lanes, after the answers to the calls that run. Call it before
// GracefulStop, which waits for them.
func (s *Server) Stop() { s.stop.Do(func() { close(s.stopping) }) }

// Wait returns when nothing of the lanes runs any more. Call it after the gRPC server
// has stopped.
func (s *Server) Wait() { s.readers.Wait() }

// Carry implements lanev1.LaneServiceServer.
func (s *Server) Carry(stream grpc.BidiStreamingServer[lanev1.Calls, lanev1.Answers]) error {
	ctx, cancel := context.WithCancel(stream.Context())
	l := &serving{server: s, out: newOutbox[*lanev1.Answer](), places: make(chan struct{}, maxRunning)}
	var ended error // why reading stopped; set before read is closed
	read, finished := make(chan struct{}), make(chan struct{})
	s.readers.Go(func() { // Recv returns only after this handler, so the handler does not wait for it
		defer close(read)
		for {
			calls, err := stream.Recv()
			if err != nil {
				ended = err
				return
			}
			for _, call := range calls.Calls {
				if !l.start(ctx, call) {
					return
				}
			}
		}
	})
	go func() {
		defer close(finished)
		select {
		case <-read:
			cancel() // nobody is there for the answers
		case <-ctx.Done():
		case <-s.stopping:
		}
		l.finish()
	}()
	defer func() { cancel(); <-finished }()
	for {
		answers, ok := l.out.next(ctx, finished)
		if !ok {
			break
		}
		if err := stream.Send(&lanev1.Answers{Answers: answers}); err != nil {
			return err
		}
	}
	select {
	case <-read:
		return ended
	default:
		return status.Error(codes.Unavailable, "shutting down")
	}
}

// serving is the work for one lane.
type serving struct {
	server *Server
	out    *outbox[*lanev1.Answer]
	places chan struct{} // one for each call that runs

	mu      sync.Mutex
	ending  bool
	running sync.WaitGroup
}

// start runs a call, when there is a place for it. It returns false when the lane ends.
func (l *serving) start(ctx context.Context, call *lanev1.Call) bool {
	came := time.Now() // the wait for a place counts
	select {
	case l.places <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ending {
		return false
	}
	l.running.Go(func() {
		defer func() { <-l.places }()
		answer := l.server.answer(ctx, call, came)
		if call.Id != 0 {
			l.out.add(ctx, nil, answer, len(answer.Response), time.Duration(call.AnswerWaitUs)*time.Microsecond)
		}
	})
	return true
}

// finish lets no more calls start, and waits for the others and for their answers to
// be in the box.
func (l *serving) finish() {
	l.mu.Lock()
	l.ending = true
	l.mu.Unlock()
	l.running.Wait()
}

func (s *Server) answer(ctx context.Context, call *lanev1.Call, came time.Time) *lanev1.Answer {
	response, err := s.run(ctx, call, came)
	if err != nil {
		st := status.Convert(err)
		if st.Code() == codes.Unknown { // as gRPC does with the errors of a context
			st = status.FromContextError(err)
		}
		return &lanev1.Answer{Id: call.Id, Code: uint32(st.Code()), Message: strings.ToValidUTF8(st.Message(), "?")}
	}
	return &lanev1.Answer{Id: call.Id, Response: response}
}

func (s *Server) run(ctx context.Context, call *lanev1.Call, came time.Time) ([]byte, error) {
	m, known := s.methods[call.Method]
	if !known {
		return nil, status.Errorf(codes.Unimplemented, "unknown method %s", call.Method)
	}
	if call.LimitUs > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, came.Add(time.Duration(call.LimitUs)*time.Microsecond))
		defer cancel()
	}
	headers := metadata.MD{}
	for _, h := range call.Headers {
		headers.Append(h.Key, string(h.Value))
	}
	ctx = metadata.NewIncomingContext(ctx, headers)
	decode := func(request any) error {
		to, ok := request.(proto.Message)
		if !ok {
			return status.Error(codes.Internal, "the request is not a message of protobuf")
		}
		if err := proto.Unmarshal(call.Request, to); err != nil {
			return status.Errorf(codes.Internal, "decode the request: %v", err)
		}
		return nil
	}
	response, err := m.handle(m.service, ctx, decode, s.around)
	if err != nil {
		return nil, err
	}
	message, ok := response.(proto.Message)
	if !ok {
		return nil, status.Error(codes.Internal, "the answer is not a message of protobuf")
	}
	body, err := proto.Marshal(message)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode the answer: %v", err)
	}
	if len(body) > maxAnswer {
		return nil, status.Errorf(codes.ResourceExhausted, "the answer has %d bytes, more than %d", len(body), maxAnswer)
	}
	return body, nil
}

// around runs a handler inside all interceptors.
func (s *Server) around(ctx context.Context, request any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
	for i := len(s.intercept) - 1; i >= 0; i-- {
		outer, inner := s.intercept[i], handle
		handle = func(ctx context.Context, request any) (any, error) { return outer(ctx, request, info, inner) }
	}
	return handle(ctx, request)
}
