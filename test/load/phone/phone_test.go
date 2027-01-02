package phone

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/e2e/app"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

const run = 77

type street struct {
	*testing.T

	backend *fake.Backend
	world   *World
	phones  []*Phone
	dir     string
	log     *evidence.Writer
	counted int // how often count was asked
}

// newStreet makes phones that know each other: one worker's worth of a fleet.
func newStreet(t *testing.T, shape fleet.Shape) *street {
	t.Helper()
	b := fake.New()
	t.Cleanup(b.Close)
	s := &street{T: t, backend: b, dir: t.TempDir()}
	log, err := evidence.NewWriter(s.dir, run, 0)
	if err != nil {
		t.Fatal(err)
	}
	s.log = log
	s.world = &World{Backend: NewBackend([]string{b.URL}, []string{b.URL}, 10), Shape: shape, Run: run, Stats: stats.NewRecorder(time.Now()), Log: log}
	var ids []uuid.UUID
	for i := range shape.Accounts() {
		session, err := s.world.Backend.SignUp(t.Context(), i, Number(0, i))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, session.UserID)
		s.phones = append(s.phones, New(s.world, session))
	}
	var groups []uuid.UUID
	for g := range shape.Groups() {
		groups = append(groups, s.group(shape.Members(fleet.Group(g)), ids))
	}
	s.world.Know(ids, groups)
	return s
}

func (s *street) group(members []fleet.User, ids []uuid.UUID) uuid.UUID {
	s.Helper()
	var others []string
	for _, m := range members[1:] {
		others = append(others, ids[m].String())
	}
	admin := s.phones[members[0]]
	id, err := admin.w.Backend.NewGroup(s.Context(), admin.session, uuid.New(), "Test", others)
	if err != nil {
		s.Fatal(err)
	}
	return id
}

func (s *street) until(what string, ok func() bool) {
	s.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			s.Fatalf("still not: %s (%v)", what, s.world.Problems())
		}
	}
}

func (s *street) open(phones ...*Phone) {
	s.Helper()
	for _, p := range phones {
		p.Open(context.Background())
	}
	s.until("everybody is online", func() bool {
		for _, p := range phones {
			if !p.Online() {
				return false
			}
		}
		return true
	})
}

// count adds up a counter over all windows. Each time it closes later ones, so it
// can be asked again.
func (s *street) count(name string) (n int64) {
	s.counted++
	s.world.Stats.Tick(time.Now().Add(time.Duration(s.counted)*time.Minute), func() map[string]int64 { return nil })
	for _, w := range s.world.Stats.Since(0) {
		n += w.Counts[name]
	}
	return n
}

func (s *street) times(name string) (d stats.Dist) {
	s.world.Stats.Tick(time.Now().Add(time.Minute), func() map[string]int64 { return nil })
	for _, w := range s.world.Stats.Since(0) {
		d.Merge(w.Times[name])
	}
	return d
}

func (s *street) audit() *audit.Report {
	s.Helper()
	s.until("all messages have an answer", func() bool {
		for _, p := range s.phones {
			if p.Unsent() > 0 {
				return false
			}
		}
		return true
	})
	time.Sleep(200 * time.Millisecond) // for the last copies
	for _, p := range s.phones {
		p.Close()
		p.Finish()
	}
	summary, err := s.log.Close()
	if err != nil {
		s.Fatal(err)
	}
	r, err := audit.Run(audit.Input{Dir: s.dir, Scratch: s.TempDir(), Run: run, Shape: s.world.Shape, Summaries: []evidence.Summary{summary}, CaughtUp: true})
	if err != nil {
		s.Fatal(err)
	}
	return r
}

func TestNothingIsLostWhenTheNetworkBreaks(t *testing.T) {
	shape := fleet.Shape{Seed: 3, Users: 60, Pool: 60, Chats: 1, Toggle: 2}
	s := newStreet(t, shape)
	s.backend.Break(fake.Faults{Mute: 40}) // some answers never come: the message is saved, and sent again
	online, offline := s.phones[:shape.Users], s.phones[shape.Users:]
	s.open(online...)
	const messages = 1500
	for n := range uint64(messages) {
		m, ok := shape.Next(n, shape.Users, shape.Users, 0, fleet.NoSkew)
		if !ok {
			t.Fatal("nobody writes")
		}
		s.phones[m.From].Write(m, app.Say(Words(m.Bytes)), time.Now())
		if n%50 == 0 {
			s.phones[rand.IntN(shape.Users)].Cut()
		}
		time.Sleep(time.Millisecond)
	}
	s.backend.Break(fake.Faults{})
	s.open(online...)
	s.open(offline...) // those who were away get what has waited for them
	r := s.audit()
	if r.Verdict != audit.Pass || r.Planned != messages || r.Confirmed != messages || r.ArrivedLate == 0 {
		t.Fatalf("%+v, problems %v", r, s.world.Problems())
	}
	if r.Ticks < int64(shape.Users) {
		t.Errorf("only %d chats have ticks", r.Ticks)
	}
	if got := s.count(Due); got != messages {
		t.Errorf("%d messages were planned", got)
	}
	if first, sent := s.count(FirstTry), s.count(Sent); sent != messages || first >= sent || first < messages*8/10 {
		t.Errorf("%d of %d first tries were confirmed; some must fail here, but not many", first, sent)
	}
	if s.count(Lost) == 0 || s.count(Retried) == 0 || s.times(Back).N() == 0 {
		t.Error("the broken connections are not in the numbers")
	}
	if p := s.world.Problems(); len(p) > 0 {
		t.Errorf("problems: %v", p)
	}
}

func TestFaultsOfTheBackendAreFound(t *testing.T) {
	shape := fleet.Shape{Seed: 5, Users: 60, Pool: 60, Chats: 1, Toggle: 2}
	for name, c := range map[string]struct {
		faults fake.Faults
		found  func(r *audit.Report) int64
	}{
		"lost copies":         {fake.Faults{Lose: 50}, func(r *audit.Report) int64 { return r.Missing }},
		"double copies":       {fake.Faults{Double: 50}, func(r *audit.Report) int64 { return r.Duplicates }},
		"copies for others":   {fake.Faults{Misroute: 50}, func(r *audit.Report) int64 { return r.Wrong }},
		"messages of nobody":  {fake.Faults{Invent: 50}, func(r *audit.Report) int64 { return r.Unknown }},
		"refusals are normal": {fake.Faults{Refuse: 50}, func(r *audit.Report) int64 { return r.Refused }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newStreet(t, shape)
			s.backend.Break(c.faults)
			s.open(s.phones...)
			for n := range uint64(400) {
				m, _ := shape.Next(n, shape.Users, shape.Users, 0, fleet.NoSkew)
				s.phones[m.From].Write(m, app.Say(Words(m.Bytes)), time.Now())
			}
			r := s.audit()
			want := audit.Fail
			if c.faults.Refuse > 0 {
				want = audit.Pass
			}
			if r.Verdict != want || c.found(r) == 0 {
				t.Errorf("%+v", r)
			}
		})
	}
}

func TestTokensAreRenewed(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	s.backend.Life(3 * time.Second)
	for _, p := range s.phones {
		p.session.expires = time.Now() // as if the last one had ended
	}
	s.open(s.phones...)
	s.until("the token was renewed while the phone was online", func() bool { return s.backend.Requests()["POST /v1/auth/refresh"] >= 5 })
	if err := s.phones[0].Do(t.Context(), "GET", "/v1/users?ids="+s.world.UserID(1), nil, nil); err != nil {
		t.Error(err)
	}
	if n := s.count(Lost); n != 0 {
		t.Errorf("%d connections were lost", n)
	}
}

// The backend may have made new tokens already when the app is closed.
func TestClosingDuringARefreshKeepsTheLogin(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	p := s.phones[0]
	s.backend.Break(fake.Faults{Renew: 300 * time.Millisecond})
	run, closed := context.WithCancel(t.Context())
	ended := make(chan error)
	go func() { ended <- p.renew(run, true) }()
	s.until("the refresh has begun", func() bool { return s.backend.Requests()["POST /v1/auth/refresh"] == 1 })
	time.Sleep(50 * time.Millisecond)
	closed()
	<-ended
	if err := p.renew(t.Context(), true); err != nil {
		t.Errorf("the next refresh: %v", err)
	}
}

// A server or a connection can end between a refresh and its answer.
func TestTheAnswerToARefreshIsLost(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	p := s.phones[0]
	s.backend.Break(fake.Faults{Unheard: 2, Twice: true})
	for range 2 {
		if err := p.renew(t.Context(), true); err != nil {
			t.Errorf("the backend takes the old token once more: %v", err)
		}
	}
	if n := s.backend.Requests()["POST /v1/auth/refresh"]; n != 3 {
		t.Errorf("%d requests", n)
	}
	s.backend.Break(fake.Faults{Unheard: 1})
	p.session.expires = time.Now()
	p.Open(context.Background())
	s.until("the login is over", func() bool { return s.count("logins_lost") == 1 })
	if n := s.count(LoggedOut); n != 0 || len(s.world.Problems()) != 0 {
		t.Errorf("this is not the fault of the backend: %d, %v", n, s.world.Problems())
	}
}

// Under much load, a hello can come too late for the server. The phone comes again.
func TestALateHelloIsNoProblem(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	s.backend.Break(fake.Faults{Late: 2})
	s.open(s.phones...)
	if n := s.count(Failed); n != 1 || len(s.world.Problems()) != 0 {
		t.Errorf("%d failed connections, %v", n, s.world.Problems())
	}
}

// The sender must see the second tick for what somebody got right before leaving. A phone
// that loses the network says nothing, so there is no tick until it comes again.
func TestWhoLeavesAcknowledgesFirst(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		end  func(p *Phone)
		tick bool
	}{
		"closes the app":    {(*Phone).Close, true},
		"loses the network": {(*Phone).Cut, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
			s.open(s.phones...)
			from, to := s.phones[0], s.phones[1]
			from.Write(fleet.Message{From: 0, To: 1, Group: -1}, app.Say("Hello"), time.Now())
			s.until("the message is there", func() bool { return s.count(Copies) == 1 })
			c.end(to)
			if !c.tick {
				time.Sleep(ackAfter + 100*time.Millisecond) // the next visit is later than that
				if n := s.count(Receipts); n != 0 {
					t.Errorf("%d ticks of a phone without a network", n)
				}
			}
			s.until("the sender sees the second tick", func() bool { return s.count(Receipts) == 1 })
		})
	}
}

// The server cannot read an acknowledgement of nothing, and its answer would spoil the run.
func TestWhoHasSavedNothingAcknowledgesNothing(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	var acks atomic.Int64
	s.backend.OnFrame = func(f fake.Frame) {
		if f.Type == "log.ack" {
			acks.Add(1)
		}
	}
	s.open(s.phones...)
	s.phones[0].Close() // it waits until the server has read everything
	if n := acks.Load(); n != 0 {
		t.Errorf("%d acknowledgements of a phone that has no message", n)
	}
}

// What a phone has not saved any more it must not acknowledge, or a lost copy would look
// like one that has arrived.
func TestAClosingPhoneSavesNothing(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	p := s.phones[1]
	l := &link{ready: true, left: true}
	p.mu.Lock()
	p.batch(l, json.RawMessage(`{"entries":[{"seq":7}]}`), time.Now())
	saved, due := p.savedSeq, p.ackDue
	p.mu.Unlock()
	if saved != 0 || due {
		t.Errorf("saved up to %d, and an acknowledgement is due: %v", saved, due)
	}
}

func TestCopiesThatAreNotPushedAreNoticed(t *testing.T) {
	t.Parallel()
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	s.open(s.phones...)
	from, to := s.phones[0], s.phones[1]
	s.backend.Break(fake.Faults{Silent: true})
	from.Write(fleet.Message{From: 0, To: 1, Group: -1}, app.Say("Hello"), time.Now())
	s.until("the message is saved", func() bool { return from.Unsent() == 0 })
	time.Sleep(inFlight + 100*time.Millisecond)
	if _, err := to.Request(t.Context(), "presence.watch", nil); err != nil { // so the connection still works
		t.Fatal(err)
	}
	s.backend.Break(fake.Faults{})
	to.Cut()
	s.until("the message is there", func() bool { return s.count(Copies) == 1 })
	if n, shown := s.count(Overdue), s.times(Direct); n != 1 || shown.N() != 1 || shown.Millis(0.5) < 2000 {
		t.Errorf("%d copies came too late, shown after %.0f ms", n, shown.Millis(0.5))
	}
	if r := s.audit(); r.Verdict != audit.Pass || r.Overdue != 1 || r.ArrivedLate != 0 {
		t.Errorf("%+v", r)
	}
}

// Whose sender or receiver was away: the time says nothing about the backend.
func TestTimeWithoutAConnectionIsNotMeasured(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	say := func(from int) {
		s.phones[from].Write(fleet.Message{From: fleet.User(from), To: fleet.User(1 - from), Group: -1}, app.Say("Hello"), time.Now())
	}
	s.open(s.phones[1])
	say(0)
	s.open(s.phones[0])
	s.until("the message is there", func() bool { return s.count(Copies) == 1 })
	s.phones[1].Close()
	say(0)
	s.until("the message is saved", func() bool { return s.phones[0].Unsent() == 0 })
	s.open(s.phones[1])
	s.until("both messages are there", func() bool { return s.count(Copies) == 2 })
	if n := s.times(Direct).N(); n != 0 {
		t.Errorf("%d times were measured", n)
	}
	say(0)
	s.until("all messages are there", func() bool { return s.count(Copies) == 3 })
	if n, overdue := s.times(Direct).N(), s.count(Overdue); n != 1 || overdue != 0 {
		t.Errorf("%d times were measured, %d copies are overdue", n, overdue)
	}
}

func TestNobodyReadsTooFast(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	s.open(s.phones...)
	for range 16 {
		s.phones[0].Write(fleet.Message{From: 0, To: 1, Group: -1}, app.Say("Hello"), time.Now())
	}
	s.until("all messages are there", func() bool { return s.count(Copies) == 16 })
	time.Sleep(50 * time.Millisecond)
	if n := s.backend.Requests()["chat.read"]; n != 1 {
		t.Errorf("%d times read in a moment", n)
	}
}

func TestAnswersThatDoNotFitTogetherAreAProblem(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	p := s.phones[0]
	p.mu.Lock()
	id := p.out.Add(uuid.NewString(), app.Direct(s.world.UserID(1)), app.Say("Hello")).ID
	for _, savedAt := range []int64{1000, 1000, 1001} {
		p.saved(id, savedAt, time.Now())
	}
	p.mu.Unlock()
	if n := s.count(Problems); n != 1 {
		t.Errorf("%d problems: %v", n, s.world.Problems())
	}
}

// Whoever looks for the reason must find the request in the logs of the
// services.
func TestFailedRequestsAreReported(t *testing.T) {
	var header string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header = r.Header.Get("traceparent")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	b := NewBackend([]string{server.URL}, nil, 1)
	var got []string
	b.Failed = func(request, trace string, err error) { got = append(got, request, trace, err.Error()) }
	if err := b.call(t.Context(), 0, http.MethodGet, "/v1/me?secret=1", "", nil, nil); err == nil {
		t.Fatal("no error")
	}
	if len(got) != 3 || got[0] != "GET /v1/me" || len(got[1]) != 32 || !strings.HasPrefix(header, "00-"+got[1]+"-") || len(header) != 55 {
		t.Errorf("reported %q, sent %q", got, header)
	}
	p := New(&World{Backend: b, Stats: stats.NewRecorder(time.Now())}, &Session{expires: time.Now().Add(time.Hour)})
	if _, err := p.connectOnce(t.Context()); err == nil || len(got) != 6 || got[3] != "connect" || !strings.HasPrefix(header, "00-"+got[4]+"-") {
		t.Errorf("%v, reported %q, sent %q", err, got, header)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := p.connectOnce(ctx)
	if err = errors.Join(err, b.call(ctx, 0, http.MethodGet, "/v1/me", "", nil, nil)); err == nil || len(got) != 6 {
		t.Error("a request that we have ended ourselves is reported")
	}
}

func TestPairIsMeasured(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	s.backend.Break(fake.Faults{Slow: 30 * time.Millisecond})
	s.open(s.phones...)
	for i := range 10 {
		s.phones[i%2].Write(fleet.Message{From: fleet.User(i % 2), To: fleet.User(1 - i%2), Group: -1}, app.Say("Hello"), time.Now())
		time.Sleep(50 * time.Millisecond)
	}
	// Phones collect what they confirm, so not every message has its own tick.
	s.until("second ticks have come", func() bool { return s.times(TwoTicks).N() >= 3 })
	tick, shown := s.times(PairTick), s.times(PairShown)
	if tick.N() != 10 || shown.N() != 10 || tick.Millis(0.5) < 30 || tick.Millis(0.5) > 200 || shown.Millis(0.5) > 100 {
		t.Errorf("single tick after %v ms (%d), shown after %v ms (%d)", tick.Millis(0.5), tick.N(), shown.Millis(0.5), shown.N())
	}
	if r := s.audit(); r.Verdict != audit.Pass || r.Confirmed != 10 {
		t.Errorf("%+v", r)
	}
}

func TestEachChangeOfPresenceIsMeasuredOnce(t *testing.T) {
	start := time.Now()
	w := &World{Start: start, Stats: stats.NewRecorder(start)}
	users := []uuid.UUID{uuid.New(), uuid.New()}
	w.Know(users, nil)
	seen := func(after time.Duration, online bool) {
		w.pairPresence(fmt.Appendf(nil, `{"user_id":%q,"online":%t}`, users[1], online), start.Add(after))
	}
	seen(pairWatch, true)                                   // before the first change
	seen(pairToggle+10*time.Millisecond, true)              // still the old state
	seen(pairToggle+50*time.Millisecond, false)             // the first change
	seen(pairToggle+pairEvery-time.Second, false)           // the same again
	seen(pairToggle+pairEvery+70*time.Millisecond, true)    // the second change
	seen(pairToggle+pairEvery+20*time.Second, true)         // the same again
	seen(pairToggle+2*pairEvery+30*time.Millisecond, false) // the third
	w.Stats.End(func() map[string]int64 { return nil })
	var off, on stats.Dist
	for _, x := range w.Stats.Since(0) {
		off.Merge(x.Times[PresenceOff])
		on.Merge(x.Times[PresenceOn])
	}
	if off.N() != 2 || off.Max != 50_000 || on.N() != 1 || on.Max != 70_000 {
		t.Errorf("offline: %d times, at most %d µs; online: %d times, at most %d µs", off.N(), off.Max, on.N(), on.Max)
	}
}

func TestLostAnswerOfARequestDoesNotHang(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 2, Chats: 1})
	if _, err := s.phones[0].Request(t.Context(), "presence.watch", nil); err == nil {
		t.Error("a closed phone has got an answer")
	}
	s.open(s.phones...)
	if f, err := s.phones[0].Request(t.Context(), "presence.watch", map[string]any{"chat": app.Direct(s.world.UserID(1))}); err != nil || f.Type != "presence.watching" {
		t.Error(f, err)
	}
	done := make(chan error)
	go func() {
		_, err := s.phones[0].Request(t.Context(), "typing", nil) // has no answer
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	s.phones[0].Cut()
	if err := <-done; err == nil {
		t.Error("an answer without a connection")
	}
}

// Only who was cut off by the tool is away on purpose, and only until it may connect
// again.
func TestWhoWasCutOffRests(t *testing.T) {
	s := newStreet(t, fleet.Shape{Users: 3, Chats: 1})
	s.phones[2].Cut() // is not even open
	s.open(s.phones...)
	if n := s.world.Resting(); n != 0 {
		t.Fatalf("%d phones rest, and all are online", n)
	}
	s.phones[0].Cut()
	s.phones[1].Cut()
	s.until("two phones rest", func() bool { return s.world.Resting() == 2 })
	if s.phones[0].Online() || !s.phones[2].Online() {
		t.Error("the wrong phone is away")
	}
	s.phones[1].Close() // somebody else can end the wait
	if n := s.world.Resting(); n != 1 {
		t.Errorf("%d phones rest after one was closed", n)
	}
	s.until("the phone is back", s.phones[0].Online)
	if n := s.world.Resting(); n != 0 {
		t.Errorf("%d phones rest, and nobody is cut off", n)
	}
	s.backend.CutAll()
	s.until("the backend has ended the connections", func() bool { return !s.phones[0].Online() && !s.phones[2].Online() })
	time.Sleep(50 * time.Millisecond)
	if n := s.world.Resting(); n != 0 {
		t.Errorf("%d phones rest, and the backend has ended the connections", n)
	}
}

// What is written while the tool keeps a phone off the network comes late, and that says
// nothing about the backend. It is counted apart. What is late for another reason is not.
func TestWhatWaitsForACutOffPhoneIsCountedApart(t *testing.T) {
	const phones = 12 // three of four rest for more than the two seconds
	s := newStreet(t, fleet.Shape{Users: phones, Chats: 1})
	s.open(s.phones...)
	say := func(from int) {
		s.phones[from].Write(fleet.Message{From: fleet.User(from), To: fleet.User((from + 1) % phones), Group: -1}, app.Say("Hello"), time.Now())
	}
	for _, p := range s.phones {
		p.Cut()
	}
	s.until("all phones rest", func() bool { return s.world.Resting() == phones })
	for i := range s.phones {
		say(i)
	}
	s.until("all messages are saved", func() bool { return s.count(Confirmed) == phones })
	late, apart, inTime := s.count(TooLate), s.count(CutOff), s.times(SincePlan).N()
	if late == 0 || apart != late || inTime+late != phones {
		t.Errorf("%d were in time, %d late, and %d of them for the rest", inTime, late, apart)
	}

	// Now it is the backend that answers late.
	s.backend.Break(fake.Faults{Slow: FirstTryLimit + 500*time.Millisecond})
	say(0)
	s.until("the slow one is saved", func() bool { return s.count(Confirmed) == phones+1 })
	if n, m := s.count(TooLate), s.count(CutOff); n != late+1 || m != apart {
		t.Errorf("%d are late, and %d of them for the rest", n, m)
	}
}

func TestARestExcusesOnlyWhatWaitedForIt(t *testing.T) {
	at := func(s float64) time.Time { return time.Unix(1000, 0).Add(time.Duration(s * float64(time.Second))) }
	r := rest{from: at(10), to: at(14)}
	for name, c := range map[string]struct {
		due, first time.Time
		held       bool
	}{
		"written in the rest":           {at(11), at(14.1), true},
		"at its beginning":              {at(10), at(14), true},
		"before it":                     {at(9.9), at(14.1), false},
		"after it":                      {at(14), at(14.1), false},
		"sent before the end":           {at(11), at(13), false},
		"nobody knows when it was sent": {at(11), time.Time{}, false},
	} {
		if got := r.held(&written{due: c.due, first: c.first}); got != c.held {
			t.Errorf("%s: %v", name, got)
		}
	}
	if (rest{}).held(&written{due: at(1), first: at(5)}) {
		t.Error("a phone that was never cut off has an excuse")
	}
}

func TestNumbersAreDifferentAndNotReal(t *testing.T) {
	seen := map[app.Number]bool{}
	for i := range 20_000 {
		n := string(Number(500_000, i))
		if len(n) != 12 || n[5:8] != "555" || seen[app.Number(n)] {
			t.Fatal("not a good test number at", i)
		}
		seen[app.Number(n)] = true
	}
	if s := fmt.Sprint(Number(0, 1)); s == string(Number(0, 1)) {
		t.Error("a phone number can be printed by accident")
	}
}
