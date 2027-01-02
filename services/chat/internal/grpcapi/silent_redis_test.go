package grpcapi

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/actor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cluster"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/redis"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
)

// What a sender in this test may do. It is the first byte of his id, so that the
// stand-in for Redis knows it without a list.
const (
	mayWrite byte = iota
	hasBlocked
	isMember
	isStranger
	kinds
)

func answerFor(kind byte) chatv1.SendResult {
	switch kind {
	case hasBlocked:
		return chatv1.SendResult_SEND_RESULT_YOU_BLOCKED_USER
	case isStranger:
		return chatv1.SendResult_SEND_RESULT_NOT_MEMBER
	}
	return chatv1.SendResult_SEND_RESULT_SAVED
}

func idOf(kind byte) string {
	id := uuid.New()
	id[0] = kind
	return id.String()
}

func kindOf(id string) byte {
	u, _ := uuid.Parse(id) // not an id: kind 0
	return u[0]
}

// quietRedis has the lists of everybody. While it is silent it still takes commands,
// but answers none of them.
type quietRedis struct {
	l     net.Listener
	asked atomic.Int64 // commands that wanted a list
	done  sync.WaitGroup

	mu    sync.Mutex
	gate  chan struct{} // closed: it answers
	conns []net.Conn
}

func newQuietRedis(t *testing.T) *quietRedis {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	q := &quietRedis{l: l, gate: make(chan struct{})}
	close(q.gate)
	q.done.Go(func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			q.mu.Lock()
			q.conns = append(q.conns, conn)
			q.mu.Unlock()
			q.done.Go(func() { q.serve(conn) })
		}
	})
	return q
}

// silence stops all answers until the returned function is called.
func (q *quietRedis) silence() (end func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	gate := make(chan struct{})
	q.gate = gate
	return sync.OnceFunc(func() { close(gate) })
}

func (q *quietRedis) close() {
	_ = q.l.Close()
	q.mu.Lock()
	for _, c := range q.conns {
		_ = c.Close()
	}
	q.mu.Unlock()
	q.done.Wait()
}

func (q *quietRedis) serve(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		words, err := command(r)
		if err != nil {
			return
		}
		answer := "+OK\r\n"
		switch strings.ToUpper(words[0]) {
		case "HELLO":
			answer = "-ERR unknown command\r\n" // the client goes on without it
		case "HMGET":
			q.asked.Add(1)
			answer = list(words[1], words[2:])
		}
		q.mu.Lock()
		gate := q.gate
		q.mu.Unlock()
		<-gate
		if _, err := io.WriteString(conn, answer); err != nil {
			return
		}
	}
}

// command reads an array of strings.
func command(r *bufio.Reader) ([]string, error) {
	number := func(kind byte) (int, error) {
		line, err := r.ReadString('\n')
		if err != nil {
			return 0, err
		}
		if line[0] != kind {
			return 0, fmt.Errorf("%q does not begin with %c", line, kind)
		}
		return strconv.Atoi(strings.TrimSpace(line[1:]))
	}
	n, err := number('*')
	if err != nil {
		return nil, err
	}
	words := make([]string, n)
	for i := range words {
		size, err := number('$')
		if err != nil {
			return nil, err
		}
		word := make([]byte, size+2)
		if _, err := io.ReadFull(r, word); err != nil {
			return nil, err
		}
		words[i] = string(word[:size])
	}
	return words, nil
}

func list(key string, fields []string) string {
	user, isUser := strings.CutPrefix(key, "acl:user:")
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(fields))
	for _, field := range fields {
		value := ""
		switch {
		case field == "_v":
			value = "1"
		case field == "_s":
			value = "active"
		case field == "_send":
			value = "all"
		case isUser && kindOf(user) == hasBlocked:
			value = "1" // he has blocked everybody
		case !isUser && kindOf(field) == isMember:
			value = "m"
		}
		if value == "" {
			b.WriteString("$-1\r\n")
		} else {
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(value), value)
		}
	}
	return b.String()
}

// nobody stands in for User and Group, which are not asked while Redis has the lists.
type nobody struct{ calls atomic.Int64 }

func (n *nobody) Invoke(context.Context, string, any, any, ...grpc.CallOption) error {
	n.calls.Add(1)
	return status.Error(codes.Unavailable, "nobody is here")
}

func (n *nobody) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	n.calls.Add(1)
	return nil, status.Error(codes.Unavailable, "nobody is here")
}

// around is everything that an actor needs beside its database. Each user has one
// device, with his own id, and no device is connected.
type around struct{}

func (around) Push(context.Context, actor.Route, userlog.DeviceID, []*chatv1.LogEntry) (actor.PushOutcome, error) {
	return actor.PushNoRoute, nil
}
func (around) Close(context.Context, actor.Route, userlog.DeviceID, bool) error { return nil }
func (around) Devices(_ context.Context, u userlog.UserID) ([]userlog.Listed, error) {
	return []userlog.Listed{{ID: u.String(), Kind: commonv1.DeviceKind_DEVICE_KIND_PHONE, Active: true}}, nil
}
func (around) Routes(context.Context, userlog.UserID) (map[userlog.DeviceID]actor.Route, error) {
	return nil, nil
}
func (around) Send(_ context.Context, _ userlog.UserID, tasks []userlog.Task) (map[string]actor.Place, error) {
	taken := map[string]actor.Place{}
	for _, t := range tasks {
		taken[t.Key] = actor.Place{}
	}
	return taken, nil
}
func (around) Give(context.Context, userlog.UserID, userlog.Task) ([]string, error) { return nil, nil }
func (around) Passed(actor.Place) (passed, known bool)                              { return true, true }
func (around) Publish(*userlog.State, *userlog.Batch, uint64) uint64                { return 0 }

type onlyShard struct{ actors *actor.Registry }

func (onlyShard) ID() shardroute.ShardID                          { return "s0" }
func (s onlyShard) Actors(userlog.UserID) (*actor.Registry, bool) { return s.actors, true }

type noTable struct{}

func (noTable) Table() *shardroute.Table { return &shardroute.Table{} }

type sent struct {
	from, to time.Time
	kind     byte
	owner    userlog.UserID // whose log gets the message
	id       string
	result   chatv1.SendResult
	err      error
}

// Redis says who has blocked whom and who is a member. While it does not answer, no
// message may be saved without that, and nobody is told "saved". When it answers
// again, messages must go on at once: also a server that stood still itself for a
// moment sees a Redis that did not answer.
func TestSilentRedis(t *testing.T) {
	t.Parallel()
	const (
		writers = 16
		usual   = 200 * time.Millisecond // before the silence
		soon    = time.Second            // after it, all is as before
	)
	for name, silent := range map[string]time.Duration{"for a moment": 300 * time.Millisecond, "for long": 2 * time.Second} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			lists, others := newQuietRedis(t), &nobody{}
			defer lists.close()
			var failures atomic.Int64 // each of them is a line in the log
			measure := func(context.Context, string, string) func(error) {
				return func(err error) {
					if err != nil {
						failures.Add(1)
					}
				}
			}
			copies := redis.Open(lists.l.Addr().String(), logging.Secret{}, nil, measure, func(string, bool) {})
			defer copies.Close()
			m, log := metrics.New(prometheus.NewRegistry()), slog.New(slog.DiscardHandler)
			saved := storetest.NewMemory(time.Now)
			actors := actor.NewRegistry(actor.Config{Inbox: 16, Idle: time.Minute, FlushDelay: 200 * time.Millisecond, Limits: userlog.Limits{MaxTasks: 100}},
				actor.Deps{Log: saved, Plain: saved, Hints: saved, Devices: around{}, Routes: around{}, Users: around{}, Tasks: around{}, Slaves: around{}, Metrics: m, Logger: log},
				actor.Mastership{
					Current: func() (int64, bool) { return 1, true }, Warm: func(userlog.UserID) *userlog.State { return nil },
					Confirm: func(context.Context, int64) error { return nil }, Owns: func(userlog.UserID, int64) bool { return true },
				}, actor.NewBudget(1<<20, m))
			defer actors.Close()
			trace := func(context.Context) map[string]string { return nil }
			router := cluster.NewRouter("here", []cluster.Shard{onlyShard{actors}}, noTable{}, nil, trace)
			defer router.Close()
			s := &server{Deps: Deps{Router: router, Access: access.NewChecker(copies, others, others, func(string, bool) {}), Trace: trace, Metrics: m, Log: log}}

			write := func(kind byte) sent {
				sender, chat := idOf(kind), userlog.Group(uuid.NewString())
				owner := sender
				if kind == mayWrite || kind == hasBlocked {
					owner = uuid.NewString()
					chat = userlog.Direct(owner)
				}
				id, err := uuid.NewV7()
				if err != nil {
					t.Error(err)
				}
				u, _ := userlog.ParseID[userlog.UserID](owner) // it was made here
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				one := sent{from: time.Now(), kind: kind, owner: u, id: id.String()}
				resp, err := s.Send(ctx, &chatv1.SendRequest{
					Sender: &chatv1.Sender{UserId: sender, DeviceId: sender}, Chat: chat, MessageId: one.id,
					Content: &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: "hi"}}},
				})
				one.to, one.result, one.err = time.Now(), resp.GetResult(), err
				return one
			}
			stop := make(chan struct{})
			all := make([][]sent, writers)
			var writing sync.WaitGroup
			for w := range all {
				writing.Go(func() {
					for n := 0; ; n++ {
						select {
						case <-stop:
							return
						case <-time.After(5 * time.Millisecond):
						}
						all[w] = append(all[w], write(byte((w+n)%int(kinds))))
					}
				})
			}
			time.Sleep(usual)
			answer := lists.silence()
			begun, asked, failed := time.Now(), lists.asked.Load(), failures.Load()
			time.Sleep(silent)
			ended := time.Now()
			asked, failed = lists.asked.Load()-asked, failures.Load()-failed
			answer()
			time.Sleep(soon + usual)
			close(stop)
			writing.Wait()

			var before, refused, after int
			var back time.Duration // until the first message after the silence
			for _, one := range slices.Concat(all...) {
				ok := one.err == nil && one.result == answerFor(one.kind)
				known := saved.Knows(one.owner, one.id)
				switch {
				case one.err == nil && !ok:
					t.Fatalf("a sender of kind %d got %v", one.kind, one.result)
				case known && answerFor(one.kind) != chatv1.SendResult_SEND_RESULT_SAVED:
					t.Fatalf("a message of a sender of kind %d was saved", one.kind)
				case one.to.Before(begun):
					if before++; !ok {
						t.Fatalf("before the silence: %v", one.err)
					}
				case one.from.After(begun) && one.to.Before(ended):
					if refused++; status.Code(one.err) != codes.Unavailable || known {
						t.Fatalf("while Redis was silent: result %v, error %v, saved: %t", one.result, one.err, known)
					}
				case one.from.After(ended.Add(soon)):
					if after++; !ok {
						t.Fatalf("%v after the silence: %v", one.from.Sub(ended), one.err)
					}
				}
				if ok && one.from.After(ended) && (back == 0 || one.to.Sub(ended) < back) {
					back = one.to.Sub(ended)
				}
			}
			t.Logf("%d before, %d refused, %d after; the first one %v after the silence; Redis was asked %d times in it, %d failures", before, refused, after, back.Round(time.Millisecond), asked, failed)
			if before == 0 || refused == 0 || after == 0 {
				t.Error("the test has not seen all three times")
			}
			if n := others.calls.Load(); n > 0 {
				t.Errorf("User or Group was asked %d times", n)
			}
			// Everybody who had asked when the breaker opened, twice; then one for each time
			// that it lets one through.
			if most := 2*writers + 2*int64(silent/(500*time.Millisecond)); failed > most {
				t.Errorf("%d failed calls in %v, want at most %d", failed, silent, most)
			}
		})
	}
}
