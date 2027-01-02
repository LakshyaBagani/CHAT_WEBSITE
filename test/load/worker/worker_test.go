package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/evidence"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
)

const token access.Token = "a-secret-for-the-tests"

type crew struct {
	*testing.T

	backend *fake.Backend
	workers []*Worker
	clients []*Client
	shape   fleet.Shape
	start   time.Time
	base    float64
	last    Command
	log     journal
}

// journal keeps the lines of the log.
type journal struct {
	mu    sync.Mutex
	lines []string
}

func (j *journal) Write(b []byte) (int, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.lines = append(j.lines, string(b))
	return len(b), nil
}

func (j *journal) with(part string) (found []string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, l := range j.lines {
		if strings.Contains(l, part) {
			found = append(found, l)
		}
	}
	return found
}

// newCrew prepares workers the way the controller does it.
func newCrew(t *testing.T, shape fleet.Shape) *crew {
	t.Helper()
	return crewWith(t, shape, nil, fake.New())
}

func crewWith(t *testing.T, shape fleet.Shape, day *talk.Profile, b *fake.Backend) *crew {
	t.Helper()
	t.Cleanup(b.Close)
	c := &crew{T: t, backend: b, shape: shape}
	for i := range shape.Workers() {
		w := New(t.TempDir(), slog.New(slog.NewJSONHandler(&c.log, nil)))
		t.Cleanup(w.Close)
		server := httptest.NewServer(token.Guard(w.Handler()))
		t.Cleanup(server.Close)
		c.workers = append(c.workers, w)
		c.clients = append(c.clients, NewClient(server.URL, token))
		c.must(c.clients[i].Prepare(t.Context(), Setup{Run: 9, Worker: i, Shape: shape, Gateways: []string{b.URL}, Codes: []string{b.URL}, PerSecond: 5000, Talk: day}))
	}
	c.reach(Accounts)
	var lists [][]uuid.UUID
	for _, w := range c.clients {
		ids, err := w.Own(t.Context())
		c.must(err)
		lists = append(lists, ids)
	}
	users, err := Merge(shape, lists)
	c.must(err)
	c.all(func(w *Client) error { return w.Meet(t.Context(), users) })
	c.reach(Groups)
	groups := make([]uuid.UUID, shape.Groups())
	for _, w := range c.clients {
		made, err := w.Made(t.Context())
		c.must(err)
		for g, id := range made {
			groups[g] = id
		}
	}
	c.all(func(w *Client) error { return w.Join(t.Context(), groups) })
	c.reach(Ready)
	return c
}

func (c *crew) must(err error) {
	c.Helper()
	if err != nil {
		c.Fatal(err)
	}
}

func (c *crew) all(do func(w *Client) error) {
	c.Helper()
	for _, w := range c.clients {
		c.must(do(w))
	}
}

func (c *crew) reach(want State) {
	c.Helper()
	end := time.Now().Add(60 * time.Second)
	for _, w := range c.clients {
		for {
			s, err := w.Status(c.Context())
			c.must(err)
			if s.State == want && s.Busy == "" {
				break
			}
			if s.Error != "" || time.Now().After(end) {
				c.Fatalf("not %s: %+v", want, s)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func (c *crew) follow(stages ...plan.Stage) (end time.Time) {
	c.Helper()
	var commands []Command
	for _, s := range stages {
		next := Command{Stage: s, Before: s.Level, Start: time.Now().Add(300 * time.Millisecond)}
		if c.last.Stage.Name != "" {
			next.Index, next.Before = c.last.Index+1, c.last.Stage.Level
			next.Start = c.last.Start.Add(c.last.Stage.Length())
		} else {
			c.start = next.Start
		}
		next.Base = c.base
		c.base += s.Sent(next.Before, s.Length())
		c.last = next
		commands = append(commands, next)
	}
	c.all(func(w *Client) error { return w.Follow(c.Context(), commands) })
	return c.last.Start.Add(c.last.Stage.Length())
}

// sleep asks the workers how they are all the time, like the controller.
func (c *crew) sleep(until time.Time) {
	c.Helper()
	for time.Now().Before(until) {
		for i, w := range c.clients {
			if s, err := w.Status(c.Context()); err != nil || s.Error != "" || s.Halted != "" {
				c.Fatalf("worker %d: %+v, %v", i, s, err)
			}
		}
		time.Sleep(min(500*time.Millisecond, time.Until(until)))
	}
}

func (c *crew) finish() (*audit.Report, []stats.Window) {
	c.Helper()
	c.all(func(w *Client) error { return w.Drain(c.Context(), 20*time.Second) })
	c.reach(Drained)
	c.all(func(w *Client) error { return w.CatchUp(c.Context(), 500, time.Minute) })
	c.reach(CaughtUp)
	c.all(func(w *Client) error { return w.Finish(c.Context()) })
	c.reach(Finished)
	return c.audit()
}

func (c *crew) audit() (*audit.Report, []stats.Window) {
	c.Helper()
	dir := c.TempDir()
	var summaries []evidence.Summary
	merged := map[int]stats.Window{}
	last := 0
	for _, w := range c.clients {
		s, err := w.Summary(c.Context())
		c.must(err)
		c.must(w.Evidence(c.Context(), s, dir))
		summaries = append(summaries, s)
		windows, err := w.Windows(c.Context(), 0)
		c.must(err)
		for _, o := range windows {
			m := merged[o.Index]
			m.Merge(o)
			merged[o.Index] = m
			last = max(last, o.Index)
		}
	}
	r, err := audit.Run(audit.Input{Dir: dir, Scratch: c.TempDir(), Run: 9, Shape: c.shape, Summaries: summaries, CaughtUp: true})
	c.must(err)
	var windows []stats.Window
	for i := range last + 1 {
		windows = append(windows, merged[i])
	}
	return r, windows
}

func sum(windows []stats.Window, name string) (n int64) {
	for _, w := range windows {
		n += w.Counts[name]
	}
	return n
}

func TestARunOfThreeWorkers(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a minute")
	}
	t.Parallel()
	shape := fleet.Shape{Seed: 1, Users: 120, Pool: 60, Chats: 3, Toggle: 2, Hot: []int{50, 70}}
	c := newCrew(t, shape)
	level := func(users, senders int, sends float64) plan.Level {
		return plan.Level{Users: users, Senders: senders, Sends: sends}
	}
	c.follow(plan.Stage{Name: "pair", Hold: 6 * time.Second, Level: level(2, 2, 0.2)})
	end := c.follow(
		plan.Stage{Name: "up", Ramp: 3 * time.Second, Hold: 9 * time.Second, Level: level(120, 60, 60)},
		plan.Stage{Name: "burst", Hold: 3 * time.Second, Level: level(120, 120, 200)},
		plan.Stage{Name: "skew", Hold: 5 * time.Second, Level: level(120, 60, 60), Drill: plan.Skew},
		plan.Stage{Name: "reconnect", Hold: 8 * time.Second, Level: level(120, 60, 60), Drill: plan.Reconnect},
		plan.Stage{Name: "down", Ramp: 2 * time.Second, Hold: 7 * time.Second, Level: level(2, 2, 0.2)},
	)
	c.sleep(end)
	r, windows := c.finish()
	want := int64(Number(c.base))
	if r.Verdict != audit.Pass || r.Planned != want || r.Confirmed != want || r.ArrivedLate == 0 {
		t.Fatalf("want %d messages: %+v", want, r)
	}
	if n := sum(windows, "due"); n != want {
		t.Errorf("%d messages in the windows, want %d", n, want)
	}
	if n := sum(windows, "cut"); n != 24 {
		t.Errorf("%d connections were cut, want a fifth of 120", n)
	}
	for _, name := range []string{"skipped", "late", "gaps", "problems", "extras_skipped", "refused"} {
		if n := sum(windows, name); n != 0 {
			t.Errorf("%s: %d", name, n)
		}
	}
	if g := windows[1].Gauges; g["workers"] != 3 || g["online"] != 120 {
		t.Errorf("after 20 seconds: %v", g)
	}
	for _, name := range []string{"tick", "direct", "group", "pair_tick", "pair_shown", "connect", "back", "profile", "refresh"} {
		var d stats.Dist
		for _, w := range windows {
			d.Merge(w.Times[name])
		}
		if name != "refresh" && d.N() == 0 {
			t.Errorf("%s was not measured", name)
		}
	}
}

func TestStageIsCutOff(t *testing.T) {
	t.Parallel()
	c := newCrew(t, fleet.Shape{Users: 10, Chats: 2})
	c.follow(plan.Stage{Name: "long", Hold: time.Hour, Level: plan.Level{Users: 10, Senders: 10, Sends: 100}})
	time.Sleep(time.Second)
	cut := c.last
	at := time.Now().Add(time.Second)
	next := Command{
		Index: 5, Start: at, Before: cut.Stage.Level, Base: cut.Base + cut.Stage.Sent(cut.Before, at.Sub(cut.Start)),
		Stage: plan.Stage{Name: "end", Hold: time.Second, Level: plan.Level{Users: 10, Senders: 10, Sends: 10}},
	}
	for range 2 { // a repeated command changes nothing
		c.all(func(w *Client) error { return w.Follow(t.Context(), []Command{next}) })
	}
	time.Sleep(time.Until(at.Add(1200 * time.Millisecond)))
	r, _ := c.finish()
	if want := int64(Number(next.Base + 10)); r.Verdict != audit.Pass || r.Planned != want {
		t.Errorf("want %d messages: %+v", want, r)
	}
}

func TestControllerIsGone(t *testing.T) {
	t.Parallel()
	c := newCrew(t, fleet.Shape{Users: 4, Chats: 1})
	w := c.workers[0]
	w.haltAfter, w.endAfter = 1500*time.Millisecond, 3*time.Second
	c.follow(plan.Stage{Name: "long", Hold: time.Hour, Level: plan.Level{Users: 4, Senders: 4, Sends: 20}})
	end := time.Now().Add(20 * time.Second)
	for halted := false; ; time.Sleep(50 * time.Millisecond) {
		s := w.Status() // without the API: nothing is heard
		halted = halted || s.Halted != ""
		if s.State == Finished {
			if !halted {
				t.Error("the run ended before the traffic stopped")
			}
			break
		}
		if time.Now().After(end) {
			t.Fatalf("still running: %+v", s)
		}
	}
	if r, windows := c.audit(); r.Verdict != audit.Pass || sum(windows, "skipped") == 0 {
		t.Errorf("%+v", r) // what was written is still whole; what was skipped is known
	}
}

// A controller that is gone before the first message leaves a prepared worker
// behind. The next run must be able to use it, but not one that is playing.
func TestAnotherRunTakesOver(t *testing.T) {
	t.Parallel()
	c := newCrew(t, fleet.Shape{Users: 6, Chats: 1})
	w := c.clients[0]
	setup := Setup{Run: 10, Shape: fleet.Shape{Users: 400, Chats: 1}, Gateways: []string{c.backend.URL}, Codes: []string{c.backend.URL}, PerSecond: 5}
	c.must(w.Prepare(t.Context(), setup)) // over one that is ready
	setup.Run = 11
	setup.Shape, setup.PerSecond = c.shape, 5000
	c.must(w.Prepare(t.Context(), setup)) // over one that makes accounts
	c.reach(Accounts)
	ids, err := w.Own(t.Context())
	c.must(err)
	if s, err := w.Status(t.Context()); err != nil || s.Run != 11 || len(ids) != 6 {
		t.Fatalf("%d accounts, %+v, %v", len(ids), s, err)
	}
	c.must(w.Meet(t.Context(), ids))
	c.reach(Groups)
	c.must(w.Join(t.Context(), nil))
	c.follow(plan.Stage{Name: "long", Hold: time.Hour, Level: plan.Level{Users: 6, Senders: 6, Sends: 5}})
	setup.Run = 12
	if err := w.Prepare(t.Context(), setup); !errors.Is(err, ErrOrder) {
		t.Errorf("a run was taken away: %v", err)
	}
	if s, err := w.Status(t.Context()); err != nil || s.Run != 11 || s.State != Playing {
		t.Errorf("%+v, %v", s, err)
	}
}

// The first answers get lost, and the users go offline before they ask again.
func TestTheLastAnswersComeAlsoToThoseWhoLeft(t *testing.T) {
	t.Parallel()
	c := newCrew(t, fleet.Shape{Users: 20, Chats: 1})
	c.backend.Break(fake.Faults{Slow: time.Minute})
	level := plan.Level{Users: 20, Senders: 20, Sends: 20}
	c.follow(plan.Stage{Name: "all", Hold: 4 * time.Second, Level: level})
	few := level
	few.Users, few.Senders, few.Sends = 2, 2, 0.2
	end := c.follow(plan.Stage{Name: "few", Hold: 9 * time.Second, Level: few})
	c.sleep(end)
	s, err := c.clients[0].Status(t.Context())
	c.must(err)
	if s.Online != 2 || s.Unsent < 20 {
		t.Fatalf("the test does not test anything: %+v", s)
	}
	c.backend.Break(fake.Faults{})
	r, _ := c.finish()
	if r.Verdict != audit.Pass || r.Unsent != 0 || r.Confirmed != r.Planned {
		t.Errorf("%+v", r)
	}
}

func TestFinishDoesNotWaitForAnswers(t *testing.T) {
	t.Parallel()
	c := newCrew(t, fleet.Shape{Users: 4, Chats: 1})
	c.backend.Break(fake.Faults{Slow: time.Hour})
	c.sleep(c.follow(plan.Stage{Name: "all", Hold: 2 * time.Second, Level: plan.Level{Users: 4, Senders: 4, Sends: 10}}))
	w := c.clients[0]
	c.must(w.Drain(t.Context(), time.Hour))
	if s, err := w.Status(t.Context()); err != nil || s.Busy != "drain" {
		t.Fatalf("%+v, %v", s, err)
	}
	c.must(w.Finish(t.Context()))
	c.reach(Finished)
	if r, _ := c.audit(); r.Unsent != 20 || r.SavedSilently != 20 {
		t.Errorf("%+v", r)
	}
}

func TestTheReasonForTroubleIsShown(t *testing.T) {
	t.Parallel()
	c := newCrew(t, fleet.Shape{Users: 30, Chats: 1})
	c.backend.Close()
	c.follow(plan.Stage{Name: "all", Hold: time.Minute, Level: plan.Level{Users: 30, Senders: 30, Sends: 1}})
	time.Sleep(4 * time.Second)
	if s := c.workers[0].Status(); !strings.Contains(s.Trouble, "refused") {
		t.Errorf("%+v", s)
	}
	if lines := c.log.with("a request has failed"); len(lines) != 1 || !strings.Contains(lines[0], `"trace_id":"`) || !strings.Contains(lines[0], `"request":"connect"`) {
		t.Errorf("lines about it: %q", lines)
	}
}

func TestCommandsAtTheWrongMoment(t *testing.T) {
	t.Parallel()
	w := New(t.TempDir(), slog.New(slog.DiscardHandler))
	defer w.Close()
	server := httptest.NewServer(token.Guard(w.Handler()))
	defer server.Close()
	ctx, good := context.Background(), NewClient(server.URL, token)
	if _, err := NewClient(server.URL, "another-secret-token").Status(ctx); err == nil {
		t.Error("the wrong token works")
	}
	for name, err := range map[string]error{
		"follow": good.Follow(ctx, []Command{{}}), "drain": good.Drain(ctx, 0), "finish": good.Finish(ctx), "meet": good.Meet(ctx, nil),
		"prepare": good.Prepare(ctx, Setup{}),
	} {
		if err == nil {
			t.Errorf("%s works on an idle worker", name)
		}
	}
	if _, err := good.Summary(ctx); err == nil {
		t.Error("there is a summary without a run")
	}
}

// Each worker works out the whole plan by itself. On another kind of processor it would find
// other messages than the rest, and some would be written twice and others by nobody.
func TestAPlanOfAnotherProcessorIsRefused(t *testing.T) {
	w := New(t.TempDir(), slog.New(slog.DiscardHandler))
	defer w.Close()
	setup := Setup{Run: 9, Shape: fleet.Shape{Users: 4, Chats: 1}, Gateways: []string{"x"}, Codes: []string{"x"}, PerSecond: 1}
	for _, arch := range []string{"pdp11", ""} {
		if setup.Arch = arch; w.Prepare(setup) == nil {
			t.Errorf("a plan made on %q was accepted", arch)
		}
	}
	err := w.Prepare(setup)
	if err == nil || !strings.Contains(err.Error(), "would not have the same messages") {
		t.Error(err)
	}
}

// Some users are only connected, and those who are away come online in turns.
func TestARunWithTurns(t *testing.T) {
	if testing.Short() {
		t.Skip("takes half a minute")
	}
	t.Parallel()
	const crowd, everybody = 150, 210
	shape := fleet.Shape{Seed: 2, Users: everybody, Pool: 62, Chats: 3, Toggle: 2, Turn: 600 * time.Millisecond}
	c := newCrew(t, shape)
	level := func(users, active int) plan.Level {
		return plan.Level{Users: users, Active: active, Senders: 50, Sends: 60}
	}
	end := c.follow(
		plan.Stage{Name: "up", Phase: plan.Rising, Ramp: 3 * time.Second, Hold: 6 * time.Second, Level: level(crowd, 0)},
		plan.Stage{Name: "connections", Phase: plan.Connections, Ramp: 4 * time.Second, Hold: 12 * time.Second, Level: level(everybody, crowd)},
	)
	most, atEnd := 0, 0
	for time.Now().Before(end) {
		at := time.Now()
		atEnd = c.backend.Connected()
		if most = max(most, atEnd); at.Before(c.last.Start) && atEnd > crowd {
			t.Fatalf("%d connections, but there are only %d users", atEnd, crowd)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if most > everybody || atEnd < everybody-2 {
		t.Errorf("up to %d connections and %d at the end, want %d", most, atEnd, everybody)
	}
	r, windows := c.finish()
	want := int64(Number(c.base))
	if r.Verdict != audit.Pass || r.Planned != want || r.Confirmed != want {
		t.Fatalf("want %d messages: %+v", want, r)
	}
	due, away, fetched := sum(windows, phone.CopiesDue), sum(windows, phone.AwayDue), sum(windows, phone.Fetched)
	if due != r.Expected {
		t.Errorf("%d copies were due, but %d are expected", due, r.Expected)
	}
	if share := float64(away) / float64(due); share < 0.08 || share > 0.13 {
		t.Errorf("%.3f of the copies were for people who were away", share)
	}
	if math.Abs(float64(fetched-away)) > 0.1*float64(away) || sum(windows, phone.FetchTime) == 0 {
		t.Errorf("%d copies were fetched, but %d had waited", fetched, away)
	}
	before := int64(0)
	for _, w := range windows[:2] {
		before += w.Counts[phone.Fetched]
	}
	if before < fetched/5 {
		t.Errorf("only %d of %d copies were fetched before the end", before, fetched)
	}
	for _, name := range []string{"skipped", "gaps", "problems", "refused"} {
		if n := sum(windows, name); n != 0 {
			t.Errorf("%s: %d", name, n)
		}
	}
	for _, w := range c.workers {
		files, err := evidence.Files(w.data)
		c.must(err)
		for _, file := range files {
			_, _, _, err := evidence.ReadFile(file, 9, func(r evidence.Record) error {
				for _, u := range []uint32{r.User, r.Other} {
					if u >= crowd && u < everybody {
						return fmt.Errorf("user %d should only be connected: %+v", u, r)
					}
				}
				return nil
			})
			c.must(err)
		}
	}
}
