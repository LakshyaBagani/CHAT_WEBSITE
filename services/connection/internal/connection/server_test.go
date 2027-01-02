package connection_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	callv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/call/v1"
	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	presencev1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/presence/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connection"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/connection/internal/connectiontest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/shardroute"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

// run runs a test in a bubble where time jumps ahead when everyone waits. At
// its end no goroutine may be left, so every test also looks for leaks.
func run(t *testing.T, f func(t *testing.T, w *world)) {
	t.Helper()
	t.Parallel()
	synctest.Test(t, func(t *testing.T) { f(t, newWorld(t)) })
}

func TestFakeRoutes(t *testing.T) {
	t.Parallel()
	clock := testkit.NewClock(time.Now())
	connectiontest.CheckRoutes(t, connectiontest.NewRoutes(clock.Now), clock.Advance)
}

func TestConnectAndLeave(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s, who := w.server(serverA), newIdentity()
		a := w.open(s, who)
		a.send(`{"type":"hello","id":"h","data":{"saved_seq":42,"app_open":true,"app_version":"1"}}`)
		conn := a.want("welcome", "h").Data["conn_id"]
		synctest.Wait()

		route := w.route(who)
		if route.Server != serverA || route.Conn.String() != conn || route.Kind != connection.Phone {
			t.Errorf("route %+v, welcome for %v", route, conn)
		}
		attached := requests[*chatv1.AttachRequest](&w.chat.recorder)
		if len(attached) != 1 || attached[0].GetSavedSeq() != 42 || attached[0].GetDeviceId() != who.Device.String() ||
			attached[0].GetRoute().GetServer() != serverA || attached[0].GetRoute().GetConnId() != conn {
			t.Errorf("attached %v", attached)
		}

		a.hangUp()
		if left := w.userRoutes(who.User); len(left) != 0 {
			t.Errorf("routes left: %v", left)
		}
		if d := requests[*chatv1.DetachRequest](&w.chat.recorder); len(d) != 1 || d[0].GetConnId() != conn {
			t.Errorf("detached %v", d)
		}
		states := requests[*presencev1.SetAppStateRequest](&w.presence.recorder)
		if len(states) != 2 || !states[0].GetOpen() || states[1].GetOpen() || states[1].GetConnId() != conn {
			t.Errorf("app states %v", states)
		}
	})
}

func TestAppThatWasNeverOpenIsNotReportedClosed(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.connect(w.server(serverA), newIdentity()).hangUp()
		if states := requests[*presencev1.SetAppStateRequest](&w.presence.recorder); len(states) != 0 {
			t.Errorf("app states %v: last seen would change", states)
		}
	})
}

func TestHello(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		run(t, func(t *testing.T, w *world) {
			start := time.Now()
			a := w.open(w.server(serverA), newIdentity())
			a.wantClosed(1008, "hello expected")
			if waited := time.Since(start); waited != 5*time.Second {
				t.Errorf("closed after %v, want 5s", waited)
			}
			if d := requests[*chatv1.DetachRequest](&w.chat.recorder); len(d) != 0 {
				t.Error("detached a device that was never attached")
			}
		})
	})
	for name, tt := range map[string]struct{ frame, reason string }{
		"another frame": {`{"type":"ping"}`, "hello expected"},
		"no JSON":       {`hello`, "bad frame"},
		"no data":       {`{"type":"hello"}`, "bad frame"},
	} {
		t.Run(name, func(t *testing.T) {
			run(t, func(t *testing.T, w *world) {
				a := w.open(w.server(serverA), newIdentity())
				a.send(tt.frame)
				a.wantClosed(1008, tt.reason)
			})
		})
	}
	t.Run("app leaves before", func(t *testing.T) {
		run(t, func(t *testing.T, w *world) { w.open(w.server(serverA), newIdentity()).hangUp() })
	})
	t.Run("twice", func(t *testing.T) {
		run(t, func(t *testing.T, w *world) {
			a := w.connect(w.server(serverA), newIdentity())
			a.send(hello)
			a.wantError("h", "bad_request")
		})
	})
}

func TestSmallFrames(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.presence.watch = &presencev1.WatchResponse{Allowed: true, Current: &connectionv1.PresenceUpdate{Online: true}}
		who := newIdentity()
		a := w.connect(w.server(serverA), who)
		chatRef := `{"kind":"group","id":"` + uuid.NewString() + `"}`
		callID := uuid.NewString()
		call := func(typ, more string) string {
			return `{"type":"` + typ + `","id":"x","data":{"call_id":"` + callID + `"` + more + `}}`
		}

		for _, tt := range []struct{ frame, answer string }{
			{`{"type":"ping","id":"x"}`, "pong"},
			{`{"type":"app.state","id":"x","data":{"open":true}}`, "ok"},
			{`{"type":"presence.watch","id":"x","data":{"chat":` + chatRef + `}}`, "presence.watching"},
			{`{"type":"presence.unwatch","id":"x"}`, "ok"},
			{`{"type":"chat.read","id":"x","data":{"chat":` + chatRef + `,"read":[{"sender_id":"` + callID + `","up_to":{"saved_at_ms":1,"message_id":"` + callID + `"}}]}}`, "ok"},
			{`{"type":"chat.delete","id":"` + callID + `","data":{"chat":` + chatRef + `,"up_to_ms":1}}`, "ok"},
			{call("call.start", `,"chat":`+chatRef), "call.started"},
			{call("call.accept", ""), "call.joined"},
			{call("call.join", ""), "call.joined"},
			{call("call.decline", ""), "ok"},
			{call("call.hangup", ""), "ok"},
			{call("call.signal", `,"payload":{"candidate":"c"}`), "ok"},
			{`{"type":"app.state","id":"x","data":{}}`, "error"},
			{`{"type":"chat.read","id":"x","data":[]}`, "error"},
		} {
			a.send(tt.frame)
			if f := a.next(); f.Type != tt.answer {
				t.Errorf("%s: answer %+v, want %s", tt.frame, f, tt.answer)
			}
		}

		// No answer: the next one belongs to the ping.
		a.send(call("call.ringing", ""), `{"type":"typing","data":{"chat":`+chatRef+`,"kind":"text"}}`,
			`{"type":"typing","data":{}}`, `{"type":"new.feature","id":"n"}`, `{"type":"log.ack","data":{"seq":7}}`)
		synctest.Wait()
		a.send(`{"type":"ping","id":"last"}`)
		a.want("pong", "last")

		// The sender comes from the login.
		if r := requests[*callv1.ReportRingingRequest](&w.calls.recorder); len(r) != 1 || r[0].GetDevice().GetUserId() != who.User.String() {
			t.Errorf("ringing %v", r)
		}
		if r := requests[*presencev1.TypingRequest](&w.presence.recorder); len(r) != 1 || r[0].GetDeviceId() != who.Device.String() {
			t.Errorf("typing %v", r)
		}
	})
}

func TestFailedCallsBecomeErrors(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		a := w.connect(w.server(serverA), newIdentity())
		signal := `{"type":"call.signal","id":"x","data":{"call_id":"` + uuid.NewString() + `","payload":1}}`
		w.calls.result = callv1.CallResult_CALL_RESULT_NOT_ALLOWED
		a.send(signal)
		a.wantError("x", "forbidden")
		w.calls.result = callv1.CallResult_CALL_RESULT_ENDED
		a.send(signal)
		a.wantError("x", "not_found")

		for code, want := range map[codes.Code]string{
			codes.Unavailable: "unavailable", codes.DeadlineExceeded: "unavailable", codes.Internal: "unavailable",
			codes.ResourceExhausted: "busy", codes.InvalidArgument: "bad_request", codes.PermissionDenied: "forbidden", codes.NotFound: "not_found",
		} {
			w.presence.err = status.Error(code, "x")
			a.send(`{"type":"app.state","id":"s","data":{"open":true}}`)
			a.wantError("s", want)
		}
	})
}

func TestMessagesStayInOrder(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.chat.send = func(context.Context, *chatv1.SendRequest) (*chatv1.SendResponse, error) {
			time.Sleep(10 * time.Millisecond)
			return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_SAVED}, nil
		}
		a := w.connect(w.server(serverA), newIdentity())
		var ids []string
		for range 16 {
			id := newMessageID()
			ids = append(ids, id.String())
			a.send(messageFrame(id, "hi"))
		}
		for _, id := range ids {
			a.want("msg.ack", id)
		}
		for i, r := range requests[*chatv1.SendRequest](&w.chat.recorder) {
			if r.GetMessageId() != ids[i] {
				t.Fatalf("message %d is %s, want %s", i, r.GetMessageId(), ids[i])
			}
		}
	})
}

func TestInvalidMessageIsRejectedForGood(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		a := w.connect(w.server(serverA), newIdentity())
		id := newMessageID()
		a.send(messageFrame(id, strings.Repeat("x", 4097)))
		if f := a.want("msg.reject", id.String()); f.Data["reason"] != "invalid" {
			t.Errorf("answer %+v", f)
		}
		if len(requests[*chatv1.SendRequest](&w.chat.recorder)) != 0 {
			t.Error("Chat got it")
		}
	})
}

// A Chat that hangs must not delay calls, and the reader must go on.
func TestSlowChatDelaysNothingElse(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		release := make(chan struct{})
		w.chat.send = func(ctx context.Context, _ *chatv1.SendRequest) (*chatv1.SendResponse, error) {
			<-release
			return &chatv1.SendResponse{Result: chatv1.SendResult_SEND_RESULT_SAVED}, nil
		}
		a := w.connect(w.server(serverA), newIdentity())
		var ids []string
		for range 1 + 64 { // one in progress, 64 in the lane
			id := newMessageID()
			ids = append(ids, id.String())
			a.send(messageFrame(id, "hi"))
			synctest.Wait()
		}
		refused := newMessageID()
		a.send(messageFrame(refused, "one too many"))
		if f := a.wantError(refused.String(), "busy"); f.Data["retry"] != true {
			t.Errorf("busy without retry: %v", f)
		}
		a.send(`{"type":"log.ack","data":{"seq":9}}`) // dropped, and it has no answer
		a.send(`{"type":"call.accept","id":"c","data":{"call_id":"` + uuid.NewString() + `"}}`)
		a.want("call.joined", "c")

		close(release)
		for _, id := range ids {
			a.want("msg.ack", id)
		}
	})
}

func TestFullLightLaneDropsTypingAndRefusesCalls(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.calls.block = make(chan struct{})
		a := w.connect(w.server(serverA), newIdentity())
		accept := func(id string) string {
			return `{"type":"call.accept","id":"` + id + `","data":{"call_id":"` + uuid.NewString() + `"}}`
		}
		a.send(accept("first"))
		synctest.Wait()
		typing := `{"type":"typing","id":"t","data":{"chat":{"kind":"direct","id":"` + uuid.NewString() + `"},"kind":"text"}}`
		for range 40 {
			a.send(typing)
		}
		a.send(accept("second"))
		a.wantError("second", "busy")
		close(w.calls.block)
		a.want("call.joined", "first")
		synctest.Wait()
		if n := len(requests[*presencev1.TypingRequest](&w.presence.recorder)); n != 32 {
			t.Errorf("%d typing calls, want the 32 that fit", n)
		}
	})
}

func TestSlowClientIsClosedAndOthersGoOn(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.config.SendQueue = 4
		w.config.WriteTimeout = time.Hour // only the queue counts here
		s := w.server(serverA)
		slow, fine := w.connect(s, newIdentity()), w.connect(s, newIdentity())
		push := func(a *app, e *connectionv1.ServerEvent) connectionv1.PushResult {
			r := w.route(a.who)
			result, err := s.Push(r.Device, r.Conn, e)
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			return result
		}
		for i := range 5 { // one is being written, 4 wait
			if got := push(slow, logEvent(int64(i+1))); got != connectionv1.PushResult_PUSH_RESULT_QUEUED {
				t.Fatalf("push %d: %v", i, got)
			}
		}
		if got := push(slow, typingEvent()); got != connectionv1.PushResult_PUSH_RESULT_SLOW {
			t.Errorf("typing: %v", got)
		}
		select {
		case <-slow.closed:
			t.Fatal("closed because of typing")
		default:
		}
		route := w.route(slow.who)
		if got := push(slow, logEvent(6)); got != connectionv1.PushResult_PUSH_RESULT_SLOW {
			t.Errorf("message: %v", got)
		}
		slow.wantClosed(4429, "reading too slowly")
		if got, _ := s.Push(route.Device, route.Conn, logEvent(7)); got != connectionv1.PushResult_PUSH_RESULT_NOT_CONNECTED {
			t.Errorf("after the close: %v", got)
		}
		if got := push(fine, logEvent(1)); got != connectionv1.PushResult_PUSH_RESULT_QUEUED {
			t.Errorf("the other app: %v", got)
		}
		fine.want("log.batch", "")
	})
}

func TestStuckWriteEndsTheConnection(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := w.server(serverA)
		a := w.connect(s, newIdentity())
		r := w.route(a.who)
		start := time.Now()
		if _, err := s.Push(r.Device, r.Conn, logEvent(1)); err != nil {
			t.Fatal(err)
		}
		a.wantClosed(4429, "reading too slowly")
		if waited := time.Since(start); waited != 5*time.Second {
			t.Errorf("after %v, want the write timeout of 5s", waited)
		}
	})
}

func TestNoPong(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		start := time.Now()
		a := w.connect(w.server(serverA), newIdentity())
		a.mute.Store(true)
		a.wantClosed(4408, "no signal")
		if waited := time.Since(start); waited != 35*time.Second {
			t.Errorf("after %v, want 25s and 10s", waited)
		}
	})
}

func TestTokenEnds(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := w.server(serverA)
		w.refresher(s)
		start := time.Now()
		a := w.connect(s, newIdentity())
		a.wantClosed(4401, "token expired")
		if lived := time.Since(start); lived < 10*time.Minute || lived > 10*time.Minute+30*time.Second {
			t.Errorf("closed after %v", lived)
		}
	})
}

func TestTokenRefresh(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := w.server(serverA)
		w.refresher(s)
		who := newIdentity()
		a := w.connect(s, who)

		longer, otherUser, otherDevice := who, newIdentity(), who
		longer.Expires = time.Now().Add(20 * time.Minute)
		otherUser.Device = who.Device
		otherDevice.Device = newIdentity().Device
		w.tokens["longer"], w.tokens["user"], w.tokens["device"] = longer, otherUser, otherDevice
		for _, bad := range []string{"user", "device", "forged"} {
			a.send(`{"type":"auth.refresh","id":"r","data":{"access_token":"` + bad + `"}}`)
			if f := a.wantError("r", "forbidden"); f.Data["retry"] != false {
				t.Errorf("%s: %v", bad, f)
			}
		}
		a.send(`{"type":"auth.refresh","id":"r","data":{"access_token":"longer"}}`)
		a.want("ok", "r")
		time.Sleep(15 * time.Minute)
		a.send(`{"type":"ping","id":"p"}`)
		a.want("pong", "p")
		a.wantClosed(4401, "token expired")
	})
}

func TestReconnect(t *testing.T) {
	for name, second := range map[string]string{"same server": serverA, "other server": serverB} {
		t.Run(name, func(t *testing.T) {
			run(t, func(t *testing.T, w *world) {
				servers := map[string]*connection.Server{serverA: w.server(serverA), serverB: w.server(serverB)}
				who := newIdentity()
				old := w.connect(servers[serverA], who)
				fresh := w.connect(servers[second], who)
				old.wantClosed(4409, "connected again")

				// The old connection cleaned up after the new one was registered.
				r := w.route(who)
				if r.Server != second {
					t.Errorf("route %+v", r)
				}
				reached, err := servers[serverB].Send(t.Context(), []connection.Target{{User: who.User}}, logEvent(1))
				if err != nil || len(reached) != 1 {
					t.Fatalf("Send reached %v, %v", reached, err)
				}
				fresh.want("log.batch", "")
			})
		})
	}
}

// Many connections of one device at the same moment: one stays, and the route
// names that one.
func TestReconnectStorm(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		servers := []*connection.Server{w.server(serverA), w.server(serverB)}
		who := newIdentity()
		var apps []*app
		for i := range 40 {
			apps = append(apps, w.open(servers[i%2], who))
		}
		var wg sync.WaitGroup
		for _, a := range apps {
			wg.Go(func() {
				select {
				case a.in <- []byte(hello):
				case <-a.closed:
				}
				select {
				case <-a.out:
				case <-a.closed:
				}
			})
		}
		wg.Wait()
		synctest.Wait()
		open := 0
		for _, a := range apps {
			select {
			case <-a.closed:
				if a.code != 4409 {
					t.Errorf("closed with %d", a.code)
				}
			default:
				open++
			}
		}
		if open != 1 {
			t.Fatalf("%d connections are open, want 1", open)
		}
		if reached, err := servers[0].Send(t.Context(), []connection.Target{{User: who.User}}, typingEvent()); err != nil || len(reached) != 1 {
			t.Errorf("the route leads to %v, %v", reached, err)
		}
	})
}

// The old server could not be told. Its refresh must not take the route back,
// and must not say "connected again", which keeps an app away for good.
func TestForgottenConnectionGivesWay(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		a, b := w.server(serverA), w.server(serverB)
		w.refresher(a)
		who := newIdentity()
		old := w.connect(a, who)
		w.network.mu.Lock()
		w.network.down[serverA] = true
		w.network.mu.Unlock()
		w.connect(b, who)
		old.wantClosed(1001, "reconnect")
		if r := w.route(who); r.Server != serverB {
			t.Errorf("route %+v", r)
		}
	})
}

func TestRedisEmptied(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := w.server(serverA)
		w.refresher(s)
		var apps []*app
		for range 3 {
			apps = append(apps, w.connect(s, newIdentity()))
		}
		time.Sleep(time.Minute)
		if n := len(requests[*chatv1.AttachRequest](&w.chat.recorder)); n != 3 {
			t.Fatalf("%d attaches while nothing was lost", n)
		}
		w.routes.Clear()
		time.Sleep(30*time.Second + 2*time.Second)
		synctest.Wait()
		seen := map[string]int{}
		for _, r := range requests[*chatv1.AttachRequest](&w.chat.recorder) {
			seen[r.GetDeviceId()]++
		}
		for _, a := range apps {
			w.route(a.who)
			if seen[a.who.Device.String()] != 2 {
				t.Errorf("attached %d times, want 2", seen[a.who.Device.String()])
			}
		}
	})
}

func TestRedisDownWhileConnecting(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := w.server(serverA)
		w.refresher(s)
		w.routes.SetDown(true)
		a := w.connect(s, newIdentity())
		if len(requests[*chatv1.AttachRequest](&w.chat.recorder)) != 1 {
			t.Error("not attached")
		}
		if _, err := s.Send(t.Context(), []connection.Target{{User: a.who.User}}, typingEvent()); err == nil {
			t.Error("Send worked without Redis")
		}
		w.routes.SetDown(false)
		time.Sleep(31 * time.Second)
		w.route(a.who)
	})
}

func TestRefreshTellsPresence(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.presence.watch = &presencev1.WatchResponse{Allowed: true}
		s := w.server(serverA)
		w.refresher(s)
		a := w.connect(s, newIdentity())
		chatID := uuid.NewString()
		a.send(`{"type":"app.state","id":"s","data":{"open":true}}`)
		a.want("ok", "s")
		a.send(`{"type":"presence.watch","id":"w","data":{"chat":{"kind":"direct","id":"` + chatID + `"}}}`)
		a.want("presence.watching", "w")
		time.Sleep(31 * time.Second)
		got := requests[*presencev1.RefreshRequest](&w.presence.recorder)
		if len(got) == 0 {
			t.Fatal("no refresh")
		}
		if d := got[0].GetDevices(); len(d) != 1 || !d[0].GetOpen() || d[0].GetWatching().GetId() != chatID {
			t.Errorf("refresh %v", d)
		}
	})
}

func TestNewMaster(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := w.server(serverA)
		moved, stays := w.connect(s, newIdentity()), w.connect(s, newIdentity())
		moved.send(`{"type":"log.ack","data":{"seq":77}}`)
		synctest.Wait()
		w.masters.set(moved.who.User, shardroute.Master{Shard: "s0", Addr: "chat-2:9090", Epoch: 2})
		time.Sleep(2 * time.Second)
		synctest.Wait()
		count := map[string][]int64{}
		for _, r := range requests[*chatv1.AttachRequest](&w.chat.recorder) {
			count[r.GetDeviceId()] = append(count[r.GetDeviceId()], r.GetSavedSeq())
		}
		if got := count[moved.who.Device.String()]; len(got) != 2 || got[1] != 77 {
			t.Errorf("moved device attached with %v, want 5 and then its newest ack 77", got)
		}
		if got := count[stays.who.Device.String()]; len(got) != 1 {
			t.Errorf("the other device attached %d times", len(got))
		}
	})
}

func TestAttachFailures(t *testing.T) {
	t.Run("removed device", func(t *testing.T) {
		run(t, func(t *testing.T, w *world) {
			w.chat.attach = func() error { return status.Error(codes.PermissionDenied, "removed") }
			a := w.open(w.server(serverA), newIdentity())
			a.send(hello)
			a.next()
			a.wantClosed(4403, "logged_out")
		})
	})
	t.Run("unknown device", func(t *testing.T) {
		run(t, func(t *testing.T, w *world) {
			w.chat.attach = func() error { return status.Error(codes.NotFound, "unknown") }
			start := time.Now()
			a := w.connect(w.server(serverA), newIdentity())
			a.wantClosed(4403, "logged_out")
			if waited := time.Since(start); waited < 30*time.Second || waited > 36*time.Second {
				t.Errorf("closed after %v, want about 30s", waited)
			}
		})
	})
	t.Run("Chat is away", func(t *testing.T) {
		run(t, func(t *testing.T, w *world) {
			var away = true
			var mu sync.Mutex
			w.chat.attach = func() error {
				mu.Lock()
				defer mu.Unlock()
				if away {
					return status.Error(codes.Unavailable, "away")
				}
				return nil
			}
			a := w.connect(w.server(serverA), newIdentity())
			time.Sleep(5 * time.Minute)
			tries := len(requests[*chatv1.AttachRequest](&w.chat.recorder))
			if tries < 60 || tries > 130 {
				t.Errorf("%d tries in 5 minutes, want one each 2.5 to 5 seconds", tries)
			}
			mu.Lock()
			away = false
			mu.Unlock()
			time.Sleep(time.Minute)
			if more := len(requests[*chatv1.AttachRequest](&w.chat.recorder)) - tries; more != 1 && more != 2 {
				t.Errorf("%d tries after Chat came back", more)
			}
			a.send(`{"type":"ping","id":"p"}`)
			a.want("pong", "p")
		})
	})
}

func TestAcksAreCollected(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		a := w.connect(w.server(serverA), newIdentity())
		for seq := 10; seq < 60; seq++ {
			a.send(fmt.Sprintf(`{"type":"log.ack","data":{"seq":%d}}`, seq))
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(time.Second)
		acks := requests[*chatv1.AckLogRequest](&w.chat.recorder)
		if len(acks) < 3 || len(acks) > 4 || acks[0].GetSeq() != 10 || acks[len(acks)-1].GetSeq() != 59 {
			t.Errorf("acks %v, want about one each 200 ms and the last number", acks)
		}
		// Chat did not keep it and sends the entries again: the app repeats it.
		a.send(`{"type":"log.ack","data":{"seq":59}}`)
		synctest.Wait()
		if again := requests[*chatv1.AckLogRequest](&w.chat.recorder); len(again) != len(acks)+1 {
			t.Error("a repeated ack was not passed on")
		}
	})
}

func TestTheLastAckIsPassedOn(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		a := w.connect(w.server(serverA), newIdentity())
		a.send(`{"type":"log.ack","data":{"seq":10}}`, `{"type":"log.ack","data":{"seq":11}}`)
		synctest.Wait() // 10 has gone, 11 waits
		a.hangUp()
		synctest.Wait()
		acks := requests[*chatv1.AckLogRequest](&w.chat.recorder)
		if len(acks) != 2 || acks[1].GetSeq() != 11 {
			t.Errorf("acks %v, want 10 and, when the app went away, 11", acks)
		}
	})
}

func TestAGoodbyeDoesNotTakeAnAckBack(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		var stopped error
		detached := -1
		w.chat.ack = func(ctx context.Context) error { // Chat needs a moment
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				stopped = ctx.Err()
			}
			detached = len(requests[*chatv1.DetachRequest](&w.chat.recorder))
			return stopped
		}
		a := w.connect(w.server(serverA), newIdentity())
		a.send(`{"type":"log.ack","data":{"seq":10}}`)
		synctest.Wait() // the ack is on its way
		a.hangUp()
		if acks := requests[*chatv1.AckLogRequest](&w.chat.recorder); len(acks) != 1 || stopped != nil {
			t.Errorf("acks %v, stopped by %v, want one that got its answer", acks, stopped)
		}
		if detached != 0 {
			t.Errorf("%d detaches before the ack was done, want 0: Chat must still know what it sent there", detached)
		}
	})
}

func TestMessageLimit(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		a := w.connect(w.server(serverA), newIdentity())
		id := newMessageID()
		w.limiter.wait = 1500 * time.Millisecond
		a.send(messageFrame(id, "hi"))
		if f := a.wantError(id.String(), "rate_limited"); f.Data["retry_after_ms"] != 1500.0 {
			t.Errorf("answer %v", f)
		}

		// Without Redis the limit is per connection.
		w.limiter.wait, w.limiter.err = 0, errors.New("redis is down")
		for i := range connection.MessageBurst {
			a.send(messageFrame(newMessageID(), "hi"))
			if f := a.next(); f.Type != "msg.ack" {
				t.Fatalf("message %d: %+v", i, f)
			}
		}
		a.send(messageFrame(id, "hi"))
		if f := a.wantError(id.String(), "rate_limited"); f.Data["retry_after_ms"] != 1000.0 {
			t.Errorf("answer %v", f)
		}
		time.Sleep(time.Second)
		a.send(messageFrame(id, "hi"))
		a.want("msg.ack", id.String())
	})
}

func TestSend(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		here, there := w.server(serverA), w.server(serverB)
		phone, web, other := newIdentity(), newIdentity(), newIdentity()
		web.User, web.Kind = phone.User, connection.Web
		onPhone, onWeb, onOther := w.connect(here, phone), w.connect(there, web), w.connect(there, other)
		stale := connectiontest.NewRoute(serverB) // a connection that is gone
		dead := connectiontest.NewRoute("dead:9090")
		for _, r := range []connection.Route{stale, dead} {
			if _, err := w.routes.Put(t.Context(), r); err != nil {
				t.Fatal(err)
			}
		}
		send := func(targets ...connection.Target) map[connection.DeviceID]bool {
			t.Helper()
			reached, err := here.Send(t.Context(), targets, typingEvent())
			if err != nil {
				t.Fatal(err)
			}
			devices := map[connection.DeviceID]bool{}
			for _, r := range reached {
				if devices[r.Device] {
					t.Error("a device was reached twice")
				}
				devices[r.Device] = true
			}
			return devices
		}

		got := send(connection.Target{User: phone.User}, connection.Target{User: phone.User, Device: &web.Device}, connection.Target{User: other.User},
			connection.Target{User: stale.User}, connection.Target{User: dead.User}, connection.Target{User: newIdentity().User})
		if len(got) != 3 || !got[phone.Device] || !got[web.Device] || !got[other.Device] {
			t.Errorf("reached %v", got)
		}
		onPhone.want("typing.update", "")
		onWeb.want("typing.update", "")
		onOther.want("typing.update", "")

		if got := send(connection.Target{User: phone.User, Except: &phone.Device}); len(got) != 1 || !got[web.Device] {
			t.Errorf("without the phone: %v", got)
		}
		onWeb.want("typing.update", "")
		if _, err := here.Send(t.Context(), nil, &connectionv1.ServerEvent{}); err == nil {
			t.Error("an empty event was accepted")
		}
	})
}

func TestCloseEverywhere(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		here, there := w.server(serverA), w.server(serverB)
		phone, web := newIdentity(), newIdentity()
		web.User = phone.User
		onPhone, onWeb, onOther := w.connect(here, phone), w.connect(there, web), w.connect(there, newIdentity())
		if err := here.CloseEverywhere(t.Context(), phone.User, &web.Device, connection.Removed); err != nil {
			t.Fatal(err)
		}
		onWeb.wantClosed(4403, "removed")
		if err := there.CloseEverywhere(t.Context(), phone.User, nil, connection.AccountDeleted); err != nil {
			t.Fatal(err)
		}
		onPhone.wantClosed(4403, "account_deleted")
		if err := there.CloseEverywhere(t.Context(), phone.User, nil, connection.AccountDeleted); err != nil {
			t.Errorf("closing twice: %v", err)
		}
		onOther.send(`{"type":"ping","id":"p"}`)
		onOther.want("pong", "p")

		dead := connectiontest.NewRoute("dead:9090")
		if _, err := w.routes.Put(t.Context(), dead); err != nil {
			t.Fatal(err)
		}
		if err := here.CloseEverywhere(t.Context(), dead.User, nil, connection.LoggedOut); err == nil {
			t.Error("no error for a server that does not answer")
		}
	})
}

func TestDrain(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		s := w.server(serverA)
		var apps []*app
		for range 10 {
			apps = append(apps, w.connect(s, newIdentity()))
		}
		silent := w.open(s, newIdentity()) // has not said hello
		synctest.Wait()
		start := time.Now()
		if err := s.Drain(t.Context(), 10*time.Second); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took < 9*time.Second || took > 10*time.Second {
			t.Errorf("took %v, want the closes spread over 10s", took)
		}
		for _, a := range append(apps, silent) {
			if a == silent {
				<-a.ended // by Drain or for the missing hello
				continue
			}
			a.wantClosed(1001, "server is stopping")
			if left := w.userRoutes(a.who.User); len(left) != 0 {
				t.Errorf("routes left: %v", left)
			}
		}
		if _, ok := s.Admit(); ok {
			t.Error("a new connection was admitted")
		}
	})
}

func TestDrainWithoutConnectionsOrTime(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		if err := w.server(serverA).Drain(t.Context(), 10*time.Second); err != nil {
			t.Error(err)
		}
		s := w.server(serverB)
		w.connect(s, newIdentity())
		a := w.connect(s, newIdentity())
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := s.Drain(ctx, time.Hour); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("error %v", err)
		}
		a.wantClosed(1001, "server is stopping")
	})
}

func TestTooManyConnections(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.limit = 1
		s := w.server(serverA)
		a := w.connect(s, newIdentity())
		if _, ok := s.Admit(); ok {
			t.Fatal("more connections than the limit")
		}
		a.hangUp()
		leave, ok := s.Admit()
		if !ok {
			t.Fatal("the place was not given back")
		}
		leave()
	})
}

func TestPanicEndsOneConnection(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		w.chat.send = func(context.Context, *chatv1.SendRequest) (*chatv1.SendResponse, error) { panic("private words") }
		s := w.server(serverA)
		a, other := w.connect(s, newIdentity()), w.connect(s, newIdentity())
		a.send(messageFrame(newMessageID(), "hi"))
		a.wantClosed(1011, "internal error")
		other.send(`{"type":"ping","id":"p"}`)
		other.want("pong", "p")
		if strings.Contains(w.logs.String(), "private words") || !strings.Contains(w.logs.String(), "panic in a connection") {
			t.Errorf("log: %s", w.logs)
		}
	})
}

func TestLogsHaveNoPrivateData(t *testing.T) {
	run(t, func(t *testing.T, w *world) {
		const secret, token, phone = "my-secret-text", "eyJhbGciOi.my-token.sig", "+4915112345678"
		// A neighbour that puts what it got into its error.
		w.chat.send = func(_ context.Context, r *chatv1.SendRequest) (*chatv1.SendResponse, error) {
			return nil, status.Error(codes.Internal, r.String())
		}
		w.presence.err = status.Error(codes.Internal, secret)
		s := w.server(serverA)
		a := w.connect(s, newIdentity())
		a.send(messageFrame(newMessageID(), secret+phone))
		a.next()
		a.send(messageFrame(newMessageID(), strings.Repeat(secret, 1000)))
		a.next()
		a.send(`{"type":"auth.refresh","id":"r","data":{"access_token":"` + token + `"}}`)
		a.next()
		a.send(`{"type":"app.state","id":"s","data":{"open":true}}`)
		a.next()
		a.send(`{"type":"msg.send","id":"` + secret + `","data":"` + secret + `"}`)
		a.next()
		a.send(`{"type":"`+secret+`"}`, `{"type": `+secret+phone+token)
		a.wantClosed(1008, "bad frame")

		log := w.logs.String()
		for _, private := range []string{secret, "my-token", phone, phone[3:]} {
			if strings.Contains(log, private) {
				t.Errorf("the log contains %q:\n%s", private, log)
			}
		}
		if !strings.Contains(log, `"type":"msg.send"`) || !strings.Contains(log, "connection closed") {
			t.Errorf("the log is missing lines, so this test proves nothing:\n%s", log)
		}
	})
}
