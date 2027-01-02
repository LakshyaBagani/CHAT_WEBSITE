package lane

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
)

const pushMethod = "/connection.v1.ConnectionService/Push"

// far is the other server. push is what its Push does.
type far struct {
	connectionv1.UnimplementedConnectionServiceServer
	push func(context.Context, *connectionv1.PushRequest) (*connectionv1.PushResponse, error)
}

func (f *far) Push(ctx context.Context, r *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
	return f.push(ctx, r)
}

// Send answers with as many targets as it got, times 1,000.
func (f *far) Send(_ context.Context, r *connectionv1.SendRequest) (*connectionv1.SendResponse, error) {
	resp := &connectionv1.SendResponse{}
	for range 1000 * len(r.Targets) {
		resp.Reached = append(resp.Reached, &connectionv1.Target{DeviceId: strings.Repeat("x", 100)})
	}
	return resp, nil
}

var queued = &connectionv1.PushResponse{Result: connectionv1.PushResult_PUSH_RESULT_QUEUED}

// counted counts what goes through the connections of a server.
type counted struct {
	net.Listener
	mu    sync.Mutex
	conns []net.Conn
}

func (c *counted) Accept() (net.Conn, error) {
	conn, err := c.Listener.Accept()
	if err == nil {
		c.mu.Lock()
		c.conns = append(c.conns, conn)
		c.mu.Unlock()
	}
	return conn, err
}

func (c *counted) cut() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, conn := range c.conns {
		_ = conn.Close()
	}
	c.conns = nil
}

type world struct {
	far    *far
	alone  atomic.Int64 // calls that did not use the lane
	lanes  *Server
	rpc    *grpc.Server
	net    *counted
	client *Client
	api    connectionv1.ConnectionServiceClient
}

func open(t *testing.T, how Manners, push func(context.Context, *connectionv1.PushRequest) (*connectionv1.PushResponse, error), intercept ...grpc.UnaryServerInterceptor) *world {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	w := &world{far: &far{push: push}, net: &counted{Listener: l}}
	w.rpc = grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		w.alone.Add(1)
		return next(ctx, req)
	}))
	w.lanes = NewServer(w.rpc, intercept...)
	connectionv1.RegisterConnectionServiceServer(w.lanes, w.far)
	served := make(chan struct{})
	go func() { defer close(served); _ = w.rpc.Serve(w.net) }()
	conn, err := grpc.NewClient("passthrough:///"+l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry())
	if err != nil {
		t.Fatal(err)
	}
	w.client = NewClient(conn, map[string]Manners{pushMethod: how}, nil)
	w.api = connectionv1.NewConnectionServiceClient(w.client)
	t.Cleanup(func() {
		w.client.Close()
		_ = conn.Close()
		w.lanes.Stop()
		w.rpc.Stop()
		w.lanes.Wait()
		<-served
	})
	return w
}

func within(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestEachCallGetsItsOwnAnswer(t *testing.T) {
	for _, how := range []Manners{{}, {Wait: 2 * time.Millisecond, Answer: 2 * time.Millisecond}} {
		t.Run(fmt.Sprint(how), func(t *testing.T) {
			w := open(t, how, func(_ context.Context, r *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
				if strings.HasSuffix(r.ConnId, "7") {
					return nil, status.Error(codes.NotFound, r.ConnId)
				}
				return &connectionv1.PushResponse{Result: connectionv1.PushResult(len(r.ConnId))}, nil
			})
			var wg sync.WaitGroup
			for i := range 3000 { // more than fit into the box
				wg.Go(func() {
					id := fmt.Sprint(i)
					resp, err := w.api.Push(within(t, 20*time.Second), &connectionv1.PushRequest{ConnId: id})
					if strings.HasSuffix(id, "7") {
						if st := status.Convert(err); st.Code() != codes.NotFound || st.Message() != id {
							t.Errorf("call %s: %v", id, err)
						}
					} else if err != nil || int(resp.Result) != len(id) {
						t.Errorf("call %s: %v, %v", id, resp, err)
					}
				})
			}
			wg.Wait()
			if n := w.alone.Load(); n != 0 {
				t.Errorf("%d calls did not use the lane", n)
			}
			w.client.mu.Lock()
			s := w.client.current
			w.client.mu.Unlock()
			if s == nil {
				t.Fatal("the lane has ended")
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if len(s.open) != 0 {
				t.Errorf("%d calls still wait", len(s.open))
			}
		})
	}
}

// What a handler sees must be the same as in a call of its own.
func TestACallKeepsItsLimitAndHeaders(t *testing.T) {
	type seen struct {
		left  time.Duration
		hops  []string
		order []string
	}
	got := make(chan seen, 1)
	type key struct{}
	mark := func(name string) grpc.UnaryServerInterceptor {
		return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			before, _ := ctx.Value(key{}).([]string)
			return next(context.WithValue(ctx, key{}, append(slices.Clone(before), name+info.FullMethod)), req)
		}
	}
	w := open(t, Manners{}, func(ctx context.Context, _ *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
		end, _ := ctx.Deadline()
		md, _ := metadata.FromIncomingContext(ctx)
		order, _ := ctx.Value(key{}).([]string)
		got <- seen{time.Until(end), md.Get("X-Chat-Hops"), order}
		return queued, nil
	}, mark("1"), mark("2"))
	ctx := metadata.AppendToOutgoingContext(within(t, 3*time.Second), "x-chat-hops", "1")
	if _, err := w.api.Push(ctx, &connectionv1.PushRequest{}); err != nil {
		t.Fatal(err)
	}
	s := <-got
	if s.left <= 0 || s.left > 3*time.Second || !slices.Equal(s.hops, []string{"1"}) || !slices.Equal(s.order, []string{"1" + pushMethod, "2" + pushMethod}) {
		t.Errorf("the handler saw %+v", s)
	}
}

func TestATimeoutIsTheSameOnBothSides(t *testing.T) {
	handler := make(chan error, 1)
	w := open(t, Manners{}, func(ctx context.Context, _ *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
		<-ctx.Done()
		handler <- ctx.Err()
		return nil, ctx.Err()
	})
	_, err := w.api.Push(within(t, 50*time.Millisecond), &connectionv1.PushRequest{})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("the caller got %v", err)
	}
	if err := <-handler; !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the handler got %v", err)
	}
}

// Calls that hang must not hold up others, and a large one goes its own way.
func TestSlowAndLargeCallsHoldUpNobody(t *testing.T) {
	free := make(chan struct{})
	w := open(t, Manners{}, func(ctx context.Context, r *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
		if r.ConnId == "slow" {
			select {
			case <-free:
			case <-ctx.Done():
			}
		}
		return queued, nil
	})
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() {
			if _, err := w.api.Push(within(t, 20*time.Second), &connectionv1.PushRequest{ConnId: "slow"}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Go(func() {
		if _, err := w.api.Push(within(t, 20*time.Second), &connectionv1.PushRequest{DeviceId: strings.Repeat("x", 3<<20)}); err != nil {
			t.Error(err)
		}
	})
	for range 100 {
		if _, err := w.api.Push(within(t, 10*time.Second), &connectionv1.PushRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	close(free)
	wg.Wait()
	if n := w.alone.Load(); n != 1 {
		t.Errorf("%d calls did not use the lane, want only the large one", n)
	}
}

// What cannot travel fails alone, and the lane goes on.
func TestABadAnswerEndsOnlyItsCall(t *testing.T) {
	w := open(t, Manners{}, func(_ context.Context, r *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
		if r.ConnId == "bad" {
			return nil, status.Error(codes.NotFound, "no text: \xff")
		}
		return queued, nil
	})
	if _, err := w.api.Push(within(t, 5*time.Second), &connectionv1.PushRequest{}); err != nil {
		t.Fatal(err)
	}
	before := w.client.current
	if _, err := w.api.Push(within(t, 5*time.Second), &connectionv1.PushRequest{ConnId: "bad"}); status.Code(err) != codes.NotFound {
		t.Errorf("got %v", err)
	}
	ctx := metadata.AppendToOutgoingContext(within(t, 5*time.Second), "x-any-bin", "\xfe")
	if _, err := w.api.Push(ctx, &connectionv1.PushRequest{}); err != nil {
		t.Error(err)
	}
	for targets, want := range map[int]codes.Code{1: codes.OK, 10: codes.OK, 50: codes.ResourceExhausted} { // of 0.1 MB each
		r := &connectionv1.SendRequest{Targets: make([]*connectionv1.Target, targets)}
		for i := range r.Targets {
			r.Targets[i] = &connectionv1.Target{}
		}
		if resp, err := w.api.Send(within(t, 10*time.Second), r); status.Code(err) != want || err == nil && len(resp.Reached) != 1000*targets {
			t.Errorf("%d targets: %d, %v", targets, len(resp.GetReached()), err)
		}
	}
	w.client.mu.Lock()
	defer w.client.mu.Unlock()
	if w.client.current != before {
		t.Error("the lane has ended")
	}
}

// stuck takes connections and never reads.
func stuck(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l.Addr().String()
}

// A server that does not answer: callers wait for their limit, not longer, also when
// the box is full, and nothing of theirs stays behind.
func TestADeadServerCostsOnlyTheLimit(t *testing.T) {
	conn, err := grpc.NewClient("passthrough:///"+stuck(t), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(conn, nil, nil)
	api := connectionv1.NewConnectionServiceClient(c)
	var wg sync.WaitGroup
	start := time.Now()
	for range maxWaiting + 500 {
		wg.Go(func() {
			if _, err := api.Push(within(t, 300*time.Millisecond), &connectionv1.PushRequest{}); status.Code(err) != codes.DeadlineExceeded {
				t.Errorf("got %v", err)
			}
		})
	}
	wg.Wait()
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("the callers waited for %v", took)
	}
	c.mu.Lock()
	s := c.current
	c.mu.Unlock()
	if s != nil && (len(s.out.items) != 0 || len(s.out.places) != 0 || s.out.bytes != 0 || len(s.open) != 0) {
		t.Errorf("left behind: %d items, %d places, %d bytes, %d calls", len(s.out.items), len(s.out.places), s.out.bytes, len(s.open))
	}
	c.Close()
	_ = conn.Close()
	if _, err := api.Push(within(t, time.Second), &connectionv1.PushRequest{}); status.Code(err) != codes.Canceled {
		t.Errorf("after Close: %v", err)
	}
}

// When a lane is lost, each open call fails once with UNAVAILABLE, none is made a
// second time, and the next call opens a new lane.
func TestALostLaneFailsEachCallOnce(t *testing.T) {
	var mu sync.Mutex
	made := map[string]int{}
	w := open(t, Manners{Wait: time.Millisecond}, func(ctx context.Context, r *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
		mu.Lock()
		made[r.ConnId]++
		mu.Unlock()
		if strings.HasPrefix(r.ConnId, "hang") {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return queued, nil
	})
	var wg sync.WaitGroup
	for i := range 800 {
		wg.Go(func() {
			_, err := w.api.Push(within(t, 20*time.Second), &connectionv1.PushRequest{ConnId: fmt.Sprint("hang", i)})
			if status.Code(err) != codes.Unavailable {
				t.Errorf("call %d: %v", i, err)
			}
		})
	}
	for {
		mu.Lock()
		n := len(made)
		mu.Unlock()
		if n == 800 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	w.net.cut()
	wg.Wait()
	for try := 0; ; try++ { // gRPC may need a moment for the new connection
		_, err := w.api.Push(within(t, 5*time.Second), &connectionv1.PushRequest{ConnId: "after"})
		if err == nil {
			break
		}
		if status.Code(err) != codes.Unavailable || try > 500 {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for id, n := range made {
		if n != 1 {
			t.Errorf("%s was called %d times", id, n)
		}
	}
}

// Stop lets the calls that run end, and tells the client at once about the others.
func TestStopAnswersWhatRuns(t *testing.T) {
	runs, free := make(chan struct{}), make(chan struct{})
	w := open(t, Manners{}, func(context.Context, *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
		runs <- struct{}{}
		<-free
		return queued, nil
	})
	result := make(chan error, 1)
	go func() {
		_, err := w.api.Push(context.Background(), &connectionv1.PushRequest{})
		result <- err
	}()
	<-runs
	w.lanes.Stop()
	stopped := make(chan struct{})
	go func() { defer close(stopped); w.rpc.GracefulStop() }()
	close(free)
	if err := <-result; err != nil {
		t.Errorf("the call that ran got %v", err)
	}
	<-stopped
}

func TestACallWithoutAnswer(t *testing.T) {
	var got atomic.Int64
	w := open(t, Manners{Wait: 5 * time.Millisecond, OneWay: true}, func(context.Context, *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
		got.Add(1)
		return nil, status.Error(codes.Internal, "nobody hears this")
	})
	for range 2000 {
		if _, err := w.api.Push(within(t, 10*time.Second), &connectionv1.PushRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	for end := time.Now().Add(10 * time.Second); got.Load() < 2000; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%d of 2000 calls came", got.Load())
		}
	}
}

func TestOutbox(t *testing.T) {
	const ms = time.Millisecond
	type put struct {
		at   time.Duration
		what string
		size int
		wait time.Duration
	}
	for _, c := range []struct {
		name string
		puts []put
		want []string // when it goes, and what
	}{
		{"urgent", []put{{0, "a", 1, 0}}, []string{"0s a"}},
		{"alone, it waits for its time", []put{{0, "a", 1, 5 * ms}}, []string{"5ms a"}},
		{"those that come later do not wait longer", []put{{0, "a", 1, 5 * ms}, {3 * ms, "b", 1, 5 * ms}}, []string{"5ms ab"}},
		{"an urgent one takes the others along", []put{{0, "a", 1, 20 * ms}, {2 * ms, "b", 1, 0}}, []string{"2ms ab"}},
		{"a less patient one shortens the wait", []put{{0, "a", 1, 20 * ms}, {2 * ms, "b", 1, 3 * ms}}, []string{"5ms ab"}},
		{"enough bytes do not wait", []put{{0, "a", 1, 20 * ms}, {1 * ms, "b", fullBatch, 20 * ms}}, []string{"1ms ab"}},
		{"too much for one batch", []put{{0, "a", 1, 5 * ms}, {1 * ms, "b", maxBatch, 9 * ms}}, []string{"1ms a", "1ms b"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := newOutbox[string]()
				start := time.Now()
				ctx, cancel := context.WithCancel(t.Context())
				var got []string
				done := make(chan struct{})
				go func() {
					defer close(done)
					for {
						batch, ok := o.next(ctx, nil)
						if !ok {
							return
						}
						got = append(got, fmt.Sprint(time.Since(start), " ", strings.Join(batch, "")))
					}
				}()
				for _, p := range c.puts {
					time.Sleep(time.Until(start.Add(p.at)))
					if !o.add(ctx, nil, p.what, p.size, p.wait) {
						t.Fatal("not taken")
					}
				}
				time.Sleep(time.Second)
				cancel()
				<-done
				if !slices.Equal(got, c.want) {
					t.Errorf("got %q, want %q", got, c.want)
				}
			})
		})
	}
}

func TestAFullOutbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOutbox[int]()
		for i := range maxWaiting {
			o.add(t.Context(), nil, i, 1, time.Hour)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		if o.add(ctx, nil, -1, 1, 0) || time.Since(start) != time.Second {
			t.Error("a full box must let the caller wait for its limit")
		}
		o.remove(func(i int) bool { return i%2 == 0 })
		if !o.add(t.Context(), nil, maxWaiting, 1, 0) {
			t.Error("there was room")
		}
		last := make(chan struct{})
		close(last)
		batch, ok := o.next(t.Context(), last)
		if !ok || len(batch) != maxWaiting/2+1 || batch[0] != 1 || !slices.IsSorted(batch) {
			t.Errorf("got %d items", len(batch))
		}
		if _, ok := o.next(t.Context(), last); ok || len(o.places) != 0 || o.bytes != 0 {
			t.Error("the box must be empty")
		}
	})
}
