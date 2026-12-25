package notification_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/notification"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/provider"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/notification/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

type claim struct {
	by    notification.ClaimID
	until time.Time
}

// seen is Redis in memory.
type seen struct {
	mu     sync.Mutex
	down   bool
	claims map[notification.EventID]claim
	sent   map[notification.EventID]bool
}

func (s *seen) do(f func()) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return errors.New("redis is down")
	}
	f()
	return nil
}

func (s *seen) Claim(_ context.Context, e notification.EventID, by notification.ClaimID, life time.Duration) (state notification.SeenState, err error) {
	err = s.do(func() {
		switch {
		case s.sent[e]:
			state = notification.Sent
		case s.claims[e].by != by && time.Now().Before(s.claims[e].until):
			state = notification.Taken
		default:
			state, s.claims[e] = notification.Claimed, claim{by, time.Now().Add(life)}
		}
	})
	return state, err
}

func (s *seen) MarkSent(_ context.Context, e notification.EventID) error {
	return s.do(func() { s.sent[e] = true })
}

func (s *seen) Release(_ context.Context, e notification.EventID, by notification.ClaimID) error {
	return s.do(func() {
		if s.claims[e].by == by {
			delete(s.claims, e)
		}
	})
}

// sender plays a provider. answer can be nil: it takes everything.
type sender struct {
	mu     sync.Mutex
	pushes []notification.Push
	answer func(try int, p notification.Push) error
}

func (s *sender) Send(_ context.Context, p notification.Push) error {
	s.mu.Lock()
	s.pushes = append(s.pushes, p)
	try := len(s.pushes)
	answer := s.answer
	s.mu.Unlock()
	if answer == nil {
		return nil
	}
	return answer(try, p)
}

func (s *sender) types() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []string
	for _, p := range s.pushes {
		list = append(list, p.Data["type"])
	}
	return strings.Join(list, " ")
}

// directory knows the same names for everyone.
type directory struct{ known notification.Names }

func (d directory) Names(context.Context, notification.UserID, notification.Chat) notification.Names {
	return d.known
}

type world struct {
	store   *storetest.Fake
	seen    *seen
	android *sender
	ios     *sender
	names   directory
	metrics *metrics.Metrics
	logs    *bytes.Buffer // read only when nothing runs
	user    notification.UserID
	chat    notification.Chat
	pusher  *notification.Pusher
}

const preview = "preview-5b1e0c7d"

func newWorld(t *testing.T) *world {
	w := &world{
		store: &storetest.Fake{}, android: &sender{}, ios: &sender{}, logs: &bytes.Buffer{},
		seen: &seen{claims: map[notification.EventID]claim{}, sent: map[notification.EventID]bool{}},
		user: storetest.NewID[notification.UserID](), metrics: metrics.New(prometheus.NewRegistry()),
		chat: notification.Chat{Kind: notification.Direct, ID: storetest.NewID[notification.ChatID]()},
	}
	w.use(w.android, w.ios)
	return w
}

func (w *world) use(android, ios notification.Sender) {
	w.pusher = notification.NewPusher(notification.Deps{
		Phones: w.store, Seen: w.seen, Names: w.names, Metrics: w.metrics, Now: time.Now,
		Senders: map[notification.Platform]notification.Sender{notification.Android: android, notification.IOS: ios},
		Log:     logging.New(w.logs, logging.Options{Level: slog.LevelDebug}),
	})
}

func (w *world) phone(t *testing.T, platform notification.Platform) notification.Phone {
	t.Helper()
	p := storetest.NewPhone(platform)
	if err := w.store.SetPhone(t.Context(), w.user, p, time.Now()); err != nil {
		t.Fatal(err)
	}
	return p
}

func (w *world) command(kind notification.CommandKind) notification.Command {
	return notification.Command{
		Event: storetest.NewID[notification.EventID](), User: w.user, Kind: kind, At: time.Now(), Chat: w.chat,
		Message: storetest.NewID[notification.MessageID](), Sender: storetest.NewID[notification.UserID](),
		Call: storetest.NewID[notification.CallID](), Preview: logging.NewSecret(preview),
	}
}

func wantTypes(t *testing.T, s *sender, want string) {
	t.Helper()
	if got := s.types(); got != want {
		t.Errorf("pushes %q, want %q", got, want)
	}
}

func mustHandle(t *testing.T, w *world, c notification.Command) {
	t.Helper()
	if err := w.pusher.Handle(t.Context(), c); err != nil {
		t.Fatal(err)
	}
}

func later(int, notification.Push) error { return &notification.TryLater{Reason: "status 500"} }

func TestTheSameCommandGivesOnePush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		w.android.answer = func(int, notification.Push) error { time.Sleep(2 * time.Second); return nil }
		c := w.command(notification.Message)
		var wg sync.WaitGroup
		for range 5 { // servers that got it at once
			wg.Go(func() {
				if err := w.pusher.Handle(t.Context(), c); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		mustHandle(t, w, c)
		wantTypes(t, w.android, "message")
	})
}

func newClaim() notification.ClaimID { return notification.ClaimID{UUID: uuid.New()} }

// die gives an event to a server that stops for ever in the middle of a send.
func (w *world) die(t *testing.T, c notification.Command) {
	t.Helper()
	started := make(chan struct{})
	w.android.answer = func(int, notification.Push) error { close(started); return nil }
	ghost := w.pusher.Deps
	ghost.Seen = noResults{w.seen}
	if err := notification.NewPusher(ghost).Handle(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	<-started
	w.android.pushes, w.android.answer = nil, nil // nobody got it
}

// noResults loses what comes after the claim, as a crash does.
type noResults struct{ notification.Seen }

func (noResults) MarkSent(context.Context, notification.EventID) error { return nil }

func TestAServerThatDiedWithTheClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		wait := func(c notification.Command) time.Duration {
			w.die(t, c)
			start := time.Now()
			mustHandle(t, w, c)
			wantTypes(t, w.android, string(c.Kind))
			return time.Since(start)
		}
		if d := wait(w.command(notification.Message)); d < time.Minute || d > time.Minute+time.Second {
			t.Errorf("a message waited %v", d)
		}
		ring := w.command(notification.RingCall)
		ring.Expires = time.Now().Add(45 * time.Second)
		// Longer than a try can take (7 s), and short enough to still ring.
		if d := wait(ring); d <= 7*time.Second || d > 13*time.Second {
			t.Errorf("a ring waited %v", d)
		}
	})
}

// A ring that needs several slow tries keeps its short claim all the time.
func TestASlowServerKeepsItsClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		w.android.answer = func(try int, _ notification.Push) error {
			time.Sleep(5 * time.Second)
			if try < 3 {
				return &notification.TryLater{Reason: "timeout", After: 5 * time.Second}
			}
			return nil
		}
		c := w.command(notification.RingCall)
		c.Expires = time.Now().Add(45 * time.Second)
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() {
				if err := w.pusher.Handle(t.Context(), c); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		wantTypes(t, w.android, "ring ring ring") // the three tries of one server
	})
}

// A server that stood still for longer than its claim does not send what
// another one has sent.
func TestALostClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		w.android.answer = func(try int, _ notification.Push) error {
			if try == 1 {
				return &notification.TryLater{Reason: "status 429", After: 20 * time.Second}
			}
			return nil
		}
		c := w.command(notification.RingCall)
		c.Expires = time.Now().Add(45 * time.Second)
		var wg sync.WaitGroup
		wg.Go(func() { mustHandle(t, w, c) })
		time.Sleep(time.Second)
		mustHandle(t, w, c) // gets it when the claim ends after 12 s
		wg.Wait()
		wantTypes(t, w.android, "ring ring")
	})
}

func TestWithoutRedis(t *testing.T) {
	w := newWorld(t)
	w.phone(t, notification.Android)
	w.seen.down = true
	c := w.command(notification.Message)
	mustHandle(t, w, c)
	mustHandle(t, w, c)
	wantTypes(t, w.android, "message message")
	if a, b := w.android.pushes[0], w.android.pushes[1]; a.Tag != b.Tag || a.Tag != c.Message.String() || a.ID != b.ID {
		t.Errorf("the second push does not replace the first: %v, %v", a, b)
	}
}

func TestMutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		mute := func(until time.Time) {
			if err := w.store.SetMute(t.Context(), w.user, w.chat, until); err != nil {
				t.Fatal(err)
			}
		}
		kinds := []notification.CommandKind{notification.Message, notification.MissedCall, notification.RingCall, notification.Retract}
		all := func() {
			for _, kind := range kinds {
				mustHandle(t, w, w.command(kind))
			}
		}
		mute(time.Now().Add(time.Hour))
		all()
		wantTypes(t, w.android, "missed_call ring retract")
		time.Sleep(time.Hour) // the mute has just ended
		w.android.pushes = nil
		all()
		wantTypes(t, w.android, "message missed_call ring retract")
		mute(notification.Forever)
		time.Sleep(1000 * time.Hour)
		w.android.pushes = nil
		all()
		wantTypes(t, w.android, "missed_call ring retract")
	})
}

func TestExpiredCommandsAreDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		c := w.command(notification.RingCall)
		c.Expires = time.Now()
		mustHandle(t, w, c)
		wantTypes(t, w.android, "")

		// While it waits for the provider, which asks for more time than is left.
		w.android.answer = func(int, notification.Push) error {
			return &notification.TryLater{Reason: "status 429", After: 10 * time.Minute}
		}
		c = w.command(notification.RingCall)
		c.Expires = time.Now().Add(30 * time.Second)
		start := time.Now()
		mustHandle(t, w, c)
		wantTypes(t, w.android, "ring")
		if d := time.Since(start); d != 30*time.Second {
			t.Errorf("gave up after %v", d) // stop_ring waits behind it
		}
	})
}

func TestTries(t *testing.T) {
	refused := errors.New("fcm: status 400")
	for name, tt := range map[string]struct {
		answers []error
		tries   int
		givenUp bool
	}{
		"works the third time": {[]error{later(0, notification.Push{}), later(0, notification.Push{}), nil}, 3, false},
		"fails three times":    {[]error{later(0, notification.Push{}), later(0, notification.Push{}), later(0, notification.Push{})}, 3, true},
		"is refused":           {[]error{refused}, 1, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newWorld(t)
				w.phone(t, notification.Android)
				w.android.answer = func(try int, _ notification.Push) error { return tt.answers[try-1] }
				c := w.command(notification.Message)
				err := w.pusher.Handle(t.Context(), c)
				if errors.Is(err, notification.ErrGivenUp) != tt.givenUp || (err != nil) != tt.givenUp {
					t.Fatalf("got %v", err)
				}
				if n := len(w.android.pushes); n != tt.tries {
					t.Errorf("%d tries", n)
				}
				// Someone can send the failed record again.
				if state, _ := w.seen.Claim(t.Context(), c.Event, newClaim(), time.Minute); (state == notification.Claimed) != tt.givenUp {
					t.Errorf("state %v", state)
				}
			})
		})
	}
}

func TestRetryAfterIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		var at []time.Time
		w.android.answer = func(try int, _ notification.Push) error {
			at = append(at, time.Now())
			if try == 1 {
				return &notification.TryLater{Reason: "status 429", After: 7 * time.Second}
			}
			return nil
		}
		mustHandle(t, w, w.command(notification.Message))
		if d := at[1].Sub(at[0]); d != 7*time.Second {
			t.Errorf("tried again after %v", d)
		}
	})
}

func TestBadTokens(t *testing.T) {
	w := newWorld(t)
	phone := w.phone(t, notification.IOS)
	bad := func(int, notification.Push) error { return fmt.Errorf("apns: %w", notification.ErrBadToken) }
	w.ios.answer = bad
	mustHandle(t, w, w.command(notification.RingCall)) // only the token for calls is dead
	mustHandle(t, w, w.command(notification.RingCall))
	wantTypes(t, w.ios, "ring")
	mustHandle(t, w, w.command(notification.Message))
	mustHandle(t, w, w.command(notification.Message))
	wantTypes(t, w.ios, "ring message")

	// The app has saved a new token while the old one was refused.
	w.ios.answer = func(int, notification.Push) error {
		phone.Token = logging.NewSecret("aabbcc")
		if err := w.store.SetPhone(t.Context(), w.user, phone, time.Now()); err != nil {
			t.Error(err)
		}
		return bad(0, notification.Push{})
	}
	phone.Token = logging.NewSecret("ddeeff")
	if err := w.store.SetPhone(t.Context(), w.user, phone, time.Now()); err != nil {
		t.Fatal(err)
	}
	mustHandle(t, w, w.command(notification.Message))
	if list, _ := w.store.Recipients(t.Context(), w.user, w.chat, time.Now()); len(list) != 1 {
		t.Error("the new token was deleted")
	}
}

// What changes while a push waits counts: the user logs out, or mutes the chat.
func TestChangesWhileAPushWaits(t *testing.T) {
	for name, change := range map[string]func(*world, notification.Phone) error{
		"logged out": func(w *world, p notification.Phone) error {
			return w.store.RemoveDevice(context.Background(), w.user, p.Device, time.Now())
		},
		"account deleted": func(w *world, _ notification.Phone) error {
			return w.store.DeleteUser(context.Background(), w.user, time.Now())
		},
		"muted": func(w *world, _ notification.Phone) error {
			return w.store.SetMute(context.Background(), w.user, w.chat, notification.Forever)
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newWorld(t)
				phone := w.phone(t, notification.Android)
				w.android.answer = func(int, notification.Push) error {
					if err := change(w, phone); err != nil {
						t.Error(err)
					}
					return later(0, notification.Push{})
				}
				mustHandle(t, w, w.command(notification.Message))
				wantTypes(t, w.android, "message")
			})
		})
	}
}

func newTelemetry(t *testing.T) *telemetry.Telemetry {
	tel, err := telemetry.New(t.Context(), telemetry.Options{Service: "notification"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return tel
}

func TestAProviderThatIsDownHoldsUpOnlyItsOwnPhones(t *testing.T) {
	tel := newTelemetry(t)
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		w.phone(t, notification.IOS) // the same user has both for a while
		var down atomic.Bool
		w.android.answer = func(int, notification.Push) error {
			if down.Load() {
				time.Sleep(5 * time.Second)
				return later(0, notification.Push{})
			}
			return nil
		}
		w.use(provider.Guard("fcm", w.android, tel), provider.Guard("apns", w.ios, tel))
		down.Store(true)
		var wg sync.WaitGroup
		failed := make(chan error, 200)
		for range 200 { // more than can be sent at once
			c := w.command(notification.Message)
			wg.Go(func() { failed <- w.pusher.Handle(t.Context(), c) })
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if n := len(w.ios.pushes); n != 200 {
			t.Errorf("%d of 200 pushes reached Apple while Google hangs", n)
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		w.android.mu.Lock()
		tried := len(w.android.pushes)
		w.android.mu.Unlock()
		if tried > 64*3+120 {
			t.Errorf("the breaker let %d calls through", tried)
		}
		down.Store(false)
		wg.Wait()
		close(failed)
		gone := 0
		for err := range failed {
			if err != nil {
				gone++
			}
		}
		if gone > 64 {
			t.Errorf("%d commands were given up instead of waiting", gone)
		}
	})
}

func TestDatabaseDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		c := w.command(notification.Message)
		w.store.Fail(errors.New("postgres is down"))
		if err := w.pusher.Handle(t.Context(), c); err == nil || errors.Is(err, notification.ErrGivenUp) {
			t.Fatalf("got %v, want an error that is tried again", err)
		}
		w.store.Fail(nil)
		start := time.Now()
		mustHandle(t, w, c)
		if time.Since(start) != 0 {
			t.Error("it waited for its own claim")
		}
		wantTypes(t, w.android, "message")
	})
}

func TestShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.phone(t, notification.Android)
		ctx, stop := context.WithCancel(t.Context())

		// A push that has started is finished and noted.
		w.android.answer = func(int, notification.Push) error { stop(); time.Sleep(time.Second); return nil }
		c := w.command(notification.Message)
		if err := w.pusher.Handle(ctx, c); err != nil {
			t.Fatal(err)
		}
		if state, _ := w.seen.Claim(t.Context(), c.Event, newClaim(), time.Minute); state != notification.Sent {
			t.Errorf("state %v", state)
		}

		// One that waits is left to the next server, at once.
		ctx, stop = context.WithCancel(t.Context())
		w.android.answer = func(int, notification.Push) error { stop(); return later(0, notification.Push{}) }
		c = w.command(notification.Message)
		if err := w.pusher.Handle(ctx, c); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		if state, _ := w.seen.Claim(t.Context(), c.Event, newClaim(), time.Minute); state != notification.Claimed {
			t.Errorf("state %v", state)
		}
	})
}

func TestLogsHaveNoSecrets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		phone := w.phone(t, notification.Android)
		w.names = directory{notification.Names{Sender: logging.NewSecret("sender-77aa01")}}
		w.use(w.android, w.ios)
		w.seen.down = true
		w.android.answer = later
		err := w.pusher.Handle(t.Context(), w.command(notification.Message))
		out := fmt.Sprintf("%s %v %+v %#v", w.logs, err, w.android.pushes, w.android.pushes)
		if w.logs.Len() == 0 {
			t.Error("nothing was logged")
		}
		for _, secret := range []string{preview, phone.Token.Reveal(), "sender-77aa01"} {
			if strings.Contains(out, secret) {
				t.Errorf("a secret was printed: %s", out)
			}
		}
	})
}
