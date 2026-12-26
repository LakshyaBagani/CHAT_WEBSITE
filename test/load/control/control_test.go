package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

const token access.Token = "a-secret-for-the-tests"

// stand is a fake backend with real workers.
type stand struct {
	backend *fake.Backend
	workers []atomic.Pointer[worker.Worker]
	servers []*httptest.Server
	options Options
}

// restart puts a new worker at the address of an old one.
func (s *stand) restart(t *testing.T, i int) {
	w := worker.New(t.TempDir(), slog.New(slog.DiscardHandler))
	t.Cleanup(w.Close)
	s.workers[i].Store(w)
}

func newStand(t *testing.T, timeline plan.Timeline, roles ...string) *stand {
	t.Helper()
	b := fake.New()
	t.Cleanup(b.Close)
	s := &stand{backend: b}
	place := &site.Site{
		RunID: strings.ReplaceAll(t.Name(), "/", "-"), Gateways: []string{b.URL}, OTP: []string{b.URL},
		AccountsPerSecond: 5000, CatchUpPerSecond: 500,
	}
	s.workers = make([]atomic.Pointer[worker.Worker], len(roles))
	for i, role := range roles {
		s.restart(t, i)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token.Guard(s.workers[i].Load().Handler()).ServeHTTP(w, r)
		}))
		t.Cleanup(server.Close)
		s.servers = append(s.servers, server)
		place.Workers = append(place.Workers, site.Worker{ID: string(rune('a' + i)), URL: server.URL, Role: role})
	}
	// A busy laptop must not decide these tests.
	limits := gate.Goals
	limits.Tick, limits.Direct, limits.Group, limits.CallSetup, limits.Lag = 5*time.Second, 5*time.Second, 5*time.Second, 5*time.Second, 5*time.Second
	limits.Jitter, limits.Loss = time.Second, 0.2
	log := slog.New(slog.DiscardHandler)
	if testing.Verbose() {
		log = slog.New(slog.NewTextHandler(t.Output(), nil))
	}
	s.options = Options{Site: place, Token: token, Dir: filepath.Join(t.TempDir(), "run"), Limits: limits, Seed: 3, Log: log, timeline: timeline}
	return s
}

func level(users, senders int, sends float64) plan.Level {
	return plan.Level{Users: users, Senders: senders, Sends: sends}
}

func has(list []string, part string) bool { return strings.Contains(strings.Join(list, "\n"), part) }

func lines(t *testing.T, dir, name string) int {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return strings.Count(string(raw), "\n")
}

func TestAGoodRun(t *testing.T) {
	t.Parallel()
	small, more := level(20, 10, 2), level(40, 20, 6)
	small.PairCalls, more.PairCalls = 1, 2
	s := newStand(t, plan.Timeline{
		{Name: "small", Level: small, Hold: 30 * time.Second},
		{Name: "more", Level: more, Ramp: 5 * time.Second, Hold: 35 * time.Second},
		{Name: "down", Level: level(4, 2, plan.Probe), Ramp: 2 * time.Second, Hold: 8 * time.Second, Descent: true, Check: plan.CheckNone},
	}, site.Media, site.Chat, site.Chat)
	res, err := Run(t.Context(), s.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Pass || res.Stopped != "" {
		t.Fatalf("%s: %v, stopped: %q", res.Verdict, res.Why, res.Stopped)
	}
	if len(res.Stages) != 3 || res.Stages[0].Verdict != Met || res.Stages[1].Verdict != Met || res.Stages[2].Verdict != Watched {
		t.Errorf("stages: %+v", res.Stages)
	}
	if res.Best == nil || res.Best.Name != "more" {
		t.Errorf("best: %+v", res.Best)
	}
	want := s.options.timeline.Messages()
	if math.Abs(float64(res.Audit.Planned)-want) > 1 {
		t.Errorf("%d messages were written, but the plan has %.1f", res.Audit.Planned, want)
	}
	if n := lines(t, s.options.Dir, RunFile); n < 8 {
		t.Errorf("%d lines for the charts", n)
	}
	if n := lines(t, s.options.Dir, StagesFile); n != 3 {
		t.Errorf("%d stages in the file", n)
	}
	raw, _ := os.ReadFile(filepath.Join(s.options.Dir, ManifestFile))
	if strings.Contains(string(raw), string(token)) {
		t.Error("the manifest holds the secret")
	}
	if _, err := Run(t.Context(), s.options); err == nil {
		t.Error("a second run wrote into the same folder")
	}
}

// Many misses end the climb: the plan goes on with its descent.
func TestAMissedGoalStopsTheClimb(t *testing.T) {
	t.Parallel()
	s := newStand(t, plan.Timeline{
		{Name: "first", Level: level(20, 10, 4), Hold: 40 * time.Second},
		{Name: "never", Level: level(60, 30, 10), Hold: 30 * time.Second},
		{Name: "down", Level: level(4, 2, plan.Probe), Hold: 10 * time.Second, Descent: true, Check: plan.CheckNone},
	}, site.Chat)
	s.backend.Break(fake.Faults{Slow: 3 * time.Second})
	res, err := Run(t.Context(), s.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Fail || !has(res.Why, "first try") {
		t.Errorf("%s: %v", res.Verdict, res.Why)
	}
	for _, s := range res.Stages {
		if s.Name == "never" {
			t.Error("the load went up after a missed goal")
		}
	}
	if last := res.Stages[len(res.Stages)-1]; last.Name != "down" {
		t.Errorf("the last stage is %s", last.Name)
	}
}

// Lost messages end the run at once, and the audit finds them.
func TestLostMessagesStopTheRun(t *testing.T) {
	t.Parallel()
	s := newStand(t, plan.Timeline{{Name: "only", Level: level(20, 10, 5), Hold: 5 * time.Minute}}, site.Chat)
	s.backend.Break(fake.Faults{Lose: 40})
	res, err := Run(t.Context(), s.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Fail || res.Stopped == "" || res.Seconds > 150 {
		t.Errorf("%s after %.0f s, stopped: %q, %v", res.Verdict, res.Seconds, res.Stopped, res.Why)
	}
	if res.Audit == nil || res.Audit.Missing == 0 {
		t.Errorf("audit: %+v", res.Audit)
	}
}

// Without one of its workers, a run says nothing about the backend.
func TestALostWorkerMakesTheRunInvalid(t *testing.T) {
	t.Parallel()
	s := newStand(t, plan.Timeline{{Name: "only", Level: level(20, 10, 2), Hold: 5 * time.Minute}}, site.Chat, site.Chat)
	go func() {
		time.Sleep(12 * time.Second)
		s.servers[1].CloseClientConnections()
		s.servers[1].Close()
	}()
	res, err := Run(t.Context(), s.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Invalid || !has(res.Why, "worker b") {
		t.Errorf("%s: %v", res.Verdict, res.Why)
	}
}

// A worker that is started again answers, but it plays nobody. The others still
// hand over what they have.
func TestARestartedWorkerMakesTheRunInvalid(t *testing.T) {
	t.Parallel()
	s := newStand(t, plan.Timeline{{Name: "only", Level: level(20, 10, 2), Hold: 5 * time.Minute}}, site.Chat, site.Chat)
	time.AfterFunc(12*time.Second, func() { s.restart(t, 1) })
	res, err := Run(t.Context(), s.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Invalid || !has(res.Why, "worker b: it was started again") || res.Seconds > 70 {
		t.Errorf("%s after %.0f s: %v", res.Verdict, res.Seconds, res.Why)
	}
	if files, _ := filepath.Glob(filepath.Join(s.options.Dir, EvidenceDir, "*")); len(files) == 0 {
		t.Error("the evidence of the other worker is gone")
	}
}

func TestWorkersOfOthers(t *testing.T) {
	t.Parallel()
	setup := func(s *stand, run uint16) worker.Setup {
		return worker.Setup{Run: run, Shape: fleet.Shape{Users: 4, Chats: 1}, Gateways: s.options.Site.Gateways, Codes: s.options.Site.OTP, PerSecond: 1000}
	}
	prepare := func(t *testing.T, s *stand) *crew {
		c := newCrew(s.options.Site, token)
		if err := c.prepare(t.Context(), setup(s, 7), func(string, int, int, string) {}); err != nil {
			t.Fatal(err)
		}
		return c
	}
	for name, c := range map[string]struct {
		busy func(ctx context.Context, t *testing.T, s *stand)
		want string // part of the reason, or "" if the worker is free
	}{
		"new":  {func(context.Context, *testing.T, *stand) {}, ""},
		"left": {func(_ context.Context, t *testing.T, s *stand) { prepare(t, s) }, ""},
		"prepared": {func(ctx context.Context, t *testing.T, s *stand) {
			c := prepare(t, s)
			go func() {
				for sleep(ctx, pollEvery) {
					c.ask(ctx)
				}
			}()
		}, "another controller prepares it"},
		"in a run": {func(ctx context.Context, t *testing.T, s *stand) {
			c := prepare(t, s)
			err := c.clients[0].Follow(ctx, []worker.Command{{Stage: plan.Stage{Name: "x", Hold: time.Hour, Level: level(4, 2, 1)}, Start: time.Now()}})
			if err != nil {
				t.Fatal(err)
			}
		}, "it plays another run"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newStand(t, nil, site.Chat)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c.busy(ctx, t, s)
			err := newCrew(s.options.Site, token).free(ctx)
			if (err == nil) != (c.want == "") || err != nil && !strings.Contains(err.Error(), c.want) {
				t.Errorf("got %v", err)
			}
		})
	}
}

func TestGoals(t *testing.T) {
	g := goal{state: worker.Drained, run: 5}
	for name, c := range map[string]struct {
		status worker.Status
		done   bool
		why    string
	}{
		"works":               {worker.Status{Run: 5, State: worker.Playing, Busy: "drain"}, false, ""},
		"done":                {worker.Status{Run: 5, State: worker.Drained}, true, ""},
		"failed":              {worker.Status{Run: 5, State: worker.Playing, Error: "no space left"}, false, "no space left"},
		"has an error, works": {worker.Status{Run: 5, State: worker.Playing, Busy: "drain", Error: "x"}, false, ""},
		"ended by itself":     {worker.Status{Run: 5, State: worker.Finished}, false, "it is finished already"},
		"ends by itself":      {worker.Status{Run: 5, State: worker.Playing, Busy: "finish"}, false, ""},
		"started again":       {worker.Status{State: worker.Idle}, false, "started again"},
		"taken":               {worker.Status{Run: 6, State: worker.Drained}, false, "another controller"},
	} {
		done, err := g.reached(c.status)
		if done != c.done || (err == nil) != (c.why == "") || err != nil && !strings.Contains(err.Error(), c.why) {
			t.Errorf("%s: %v, %v", name, done, err)
		}
	}
}

// One worker that never gets there must not hide what the others have done.
func TestOneWorkerFailsAlone(t *testing.T) {
	t.Parallel()
	s := newStand(t, nil, site.Chat, site.Chat, site.Chat)
	c := newCrew(s.options.Site, token)
	shape := fleet.Shape{Users: 6, Chats: 3}
	setup := worker.Setup{Run: 7, Shape: shape, Gateways: s.options.Site.Gateways, Codes: s.options.Site.OTP, PerSecond: 1000}
	if err := c.prepare(t.Context(), setup, func(string, int, int, string) {}); err != nil {
		t.Fatal(err)
	}
	s.restart(t, 1)
	command := worker.Command{Stage: plan.Stage{Name: "x", Hold: time.Hour, Level: level(6, 6, 6)}, Start: time.Now()}
	errs := c.each(t.Context(), func(ctx context.Context, _ int, w *worker.Client) error {
		return w.Follow(ctx, []worker.Command{command})
	})
	if errs[0] != nil || errs[1] == nil || errs[2] != nil {
		t.Fatal(errs)
	}
	time.Sleep(time.Second)
	errs = c.each(t.Context(), func(ctx context.Context, i int, w *worker.Client) error {
		if i == 2 {
			return nil // is never told
		}
		return w.Drain(ctx, time.Minute)
	})
	c.await(t.Context(), goal{state: worker.Drained, run: 7, limit: 3 * time.Second}, errs, false)
	if errs[0] != nil || errs[1] == nil || errs[2] == nil || !strings.Contains(errs[2].Error(), "c: not drained after 3s") {
		t.Error(errs)
	}
}

// The workers end a run whose controller is gone. What they have is not lost.
func TestRescue(t *testing.T) {
	t.Parallel()
	s := newStand(t, nil, site.Chat, site.Chat)
	c := newCrew(s.options.Site, token)
	shape := fleet.Shape{Users: 6, Chats: 2}
	setup := worker.Setup{Run: 7, Shape: shape, Gateways: s.options.Site.Gateways, Codes: s.options.Site.OTP, PerSecond: 1000}
	if err := c.prepare(t.Context(), setup, func(string, int, int, string) {}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := write(filepath.Join(dir, ManifestFile), Manifest{RunID: "crashed", Run: 7, Shape: shape}); err != nil {
		t.Fatal(err)
	}
	command := worker.Command{Stage: plan.Stage{Name: "x", Hold: time.Hour, Level: level(6, 6, 20)}, Start: time.Now()}
	var stages bytes.Buffer
	for i, from := range []float64{0, 60} { // the second one has cut the first off
		command.Index = i
		if err := json.NewEncoder(&stages).Encode(Placed{command, from}); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, StagesFile), stages.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	command.Index = 0
	if err := c.all(t.Context(), func(ctx context.Context, _ int, w *worker.Client) error {
		return w.Follow(ctx, []worker.Command{command})
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	res, err := Rescue(t.Context(), s.options.Site, token, dir)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Invalid || res.RunID != "crashed" || res.Audit == nil || res.Audit.Planned < 40 || res.Audit.Files != 2 {
		t.Errorf("%+v, audit %+v", res, res.Audit)
	}
	var saved Result
	if err := read(filepath.Join(dir, ResultFile), &saved); err != nil || saved.Verdict != audit.Invalid || len(saved.Stages) != 2 || saved.Stages[0].To != 60 || saved.Stages[1].To != 3660 {
		t.Errorf("%+v, %v", saved, err)
	}
	s.restart(t, 1) // now one has nothing left
	if res, err = Rescue(t.Context(), s.options.Site, token, dir); err != nil || !has(res.Why, "b: ") {
		t.Errorf("%+v, %v", res, err)
	}
}

// An alarm in a wave says what broke. The drill with a pause does not begin any
// more.
func TestAnAlarmInAWaveIsTheBreak(t *testing.T) {
	t.Parallel()
	wave := func(name string, users int, sends float64, hold time.Duration) plan.Stage {
		return plan.Stage{Name: name, Wave: 1, Level: level(users, users/2, sends), Hold: hold, Chained: name != "up", Check: plan.CheckNone}
	}
	s := newStand(t, plan.Timeline{
		{Name: "first", Level: level(10, 5, 1), Hold: 20 * time.Second},
		wave("up", 40, 10, 40*time.Second), wave("calm", 10, 1, 60*time.Second),
		{Name: "down", Level: level(4, 2, plan.Probe), Hold: 10 * time.Second, Descent: true, Check: plan.CheckNone},
	}, site.Chat)
	s.options.Watch = watcher{"cassandra-2 is gone", time.Now().Add(40 * time.Second)}
	res, err := Run(t.Context(), s.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Fail || res.Broke == nil || res.Broke.Name != "wave_1" || res.Broke.Why != "cassandra-2 is gone" || res.Stopped == "" {
		t.Errorf("%s: %v, broke %+v, stopped %q", res.Verdict, res.Why, res.Broke, res.Stopped)
	}
}

func TestThePauseDrill(t *testing.T) {
	for name, c := range map[string]struct {
		stop, pauses bool
		err          error
		want         audit.Verdict
	}{
		"it works":               {false, true, nil, audit.Pass},
		"the command fails":      {false, true, errors.New("no such machine"), audit.Fail},
		"the run ends before it": {true, false, nil, audit.Fail},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newStand(t, plan.Timeline{
				{Name: "first", Level: level(10, 5, 1), Hold: 20 * time.Second},
				{Name: "pause", Level: level(10, 5, 1), Hold: time.Minute, Drill: plan.Pause, Check: plan.CheckLate, Descent: true},
			}, site.Chat)
			var paused atomic.Bool
			s.options.Pause = func(context.Context) error { paused.Store(true); return c.err }
			if c.stop {
				s.options.Watch = watcher{"a disk is full", time.Now().Add(18 * time.Second)}
			}
			res, err := Run(t.Context(), s.options)
			if err != nil {
				t.Fatal(err)
			}
			if res.Verdict != c.want || paused.Load() != c.pauses || c.err != nil && !has(res.Why, "no such machine") {
				t.Errorf("%s: %v, paused: %v", res.Verdict, res.Why, paused.Load())
			}
		})
	}
}

type watcher struct {
	alarm string
	after time.Time
}

func (w watcher) Alarm(context.Context) (string, error) {
	if time.Now().After(w.after) {
		return w.alarm, nil
	}
	return "", nil
}
func (w watcher) Ready(context.Context) (string, error)    { return "", nil }
func (w watcher) Backlog(context.Context) (float64, error) { return 0, nil }

func TestStopsInOrder(t *testing.T) {
	for name, stop := range map[string]func(o *Options) context.Context{
		"by hand": func(o *Options) context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(20*time.Second, cancel)
			return ctx
		},
		"by the monitor": func(o *Options) context.Context {
			o.Watch = watcher{"a disk is full", time.Now().Add(15 * time.Second)}
			return context.Background()
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newStand(t, plan.Timeline{{Name: "only", Level: level(20, 10, 2), Ramp: time.Minute, Hold: 5 * time.Minute}}, site.Chat)
			res, err := Run(stop(&s.options), s.options)
			if err != nil {
				t.Fatal(err)
			}
			if res.Stopped == "" || res.Seconds > 90 || res.Audit == nil || res.Audit.Missing != 0 || res.Audit.Unsent != 0 || res.Verdict != audit.Fail || !has(res.Why, res.Stopped) {
				t.Errorf("%s after %.0f s, stopped %q, %v, audit %+v", res.Verdict, res.Seconds, res.Stopped, res.Why, res.Audit)
			}
		})
	}
}

func TestNoRunWithBadPlans(t *testing.T) {
	calls := plan.Timeline{{Name: "calls", Level: plan.Level{Users: 20, Senders: 5, Sends: 1, PairCalls: 2}, Hold: time.Minute}}
	s := newStand(t, calls, site.Chat)
	if _, err := Run(t.Context(), s.options); err == nil {
		t.Error("a run with calls began without a worker for media")
	}
	s.options.timeline = nil
	s.options.Site.Profile = "enormous"
	if _, err := Run(t.Context(), s.options); err == nil {
		t.Error("an unknown profile began")
	}
}

// After a stop in the middle of a ramp, the numbers go on without a hole.
func TestStepsFollowEachOther(t *testing.T) {
	start := time.Now()
	first := newStep(worker.Command{Stage: plan.Stage{Name: "a", Level: level(10, 5, 10), Hold: time.Minute}, Before: level(10, 5, 10), Start: start})
	ramp := first.after(plan.Stage{Name: "b", Level: level(20, 10, 40), Ramp: time.Minute, Hold: time.Minute})
	if ramp.Base != 600 || !ramp.Start.Equal(start.Add(time.Minute)) || ramp.Before != first.Stage.Level || ramp.Index != 1 {
		t.Fatalf("%+v", ramp)
	}
	ramp.until = ramp.Start.Add(30 * time.Second)
	last := ramp.after(plan.Stage{Name: "c", Level: level(2, 2, 1), Hold: time.Minute})
	// From 10 to 25 messages a second in half a minute.
	if want := 600 + 525.0; math.Abs(last.Base-want) > 1e-6 || last.Before.Sends != 25 || last.Before.Users != 15 {
		t.Errorf("%+v", last)
	}
	r := run{start: start, placed: []step{first, ramp, last}}
	if got := r.planned(0, 150*time.Second); math.Abs(got-(1125+60)) > 1e-6 {
		t.Errorf("planned %v", got)
	}
	if got := r.planned(80*time.Second, 100*time.Second); math.Abs(got-(1125-600-(10*20+0.25*400)+10)) > 1e-6 {
		t.Errorf("planned %v around the stop", got)
	}
}

func TestWritesFilesOnce(t *testing.T) {
	dir := t.TempDir()
	o, err := newOutput(dir)
	if err != nil {
		t.Fatal(err)
	}
	o.whole(ManifestFile, Manifest{})
	o.line(RunFile, math.NaN()) // cannot be written
	if err := o.close(); err == nil {
		t.Error("an error was lost")
	}
	var bad *os.PathError
	if _, err := newOutput(filepath.Join(dir, ManifestFile, "x")); !errors.As(err, &bad) {
		t.Errorf("got %v", err)
	}
	if _, err := newOutput(dir); err == nil {
		t.Error("a folder was used twice")
	}
}

func TestWorkersAreReadyTogether(t *testing.T) {
	timeline, err := plan.New(plan.Core, plan.Options{})
	if err != nil {
		t.Fatal(err)
	}
	shape := fleet.ShapeFor(timeline, 1, 4, 2)
	c := &crew{clients: make([]*worker.Client, 6)}
	accounts := make([]int, 6)
	for u := range shape.Accounts() {
		accounts[shape.Owner(fleet.User(u))]++
	}
	sum, want := 0.0, float64(shape.Accounts())/200
	for i, pace := range c.paces(shape, 200) {
		sum += pace
		if took := float64(accounts[i]) / pace; math.Abs(took-want) > 0.001*want {
			t.Errorf("worker %d needs %.1f s for %d accounts, want %.1f s", i, took, accounts[i], want)
		}
	}
	if math.Abs(sum-200) > 0.001 {
		t.Errorf("all together make %.3f accounts a second, want 200", sum)
	}
}
