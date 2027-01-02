package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fake"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

const token access.Token = "a-secret-for-the-tests"

// quick is the pace of the tests.
var quick = pace{start: 2 * time.Second, stop: 5 * time.Second, alarm: time.Second, silent: 10 * time.Second, mend: time.Second, spend: time.Second}

// Most tests wait for a run that plays in real time, so all of them wait together.
func TestMain(m *testing.M) {
	flag.Parse()
	if path := os.Getenv(mortalEnv); path != "" {
		os.Exit(mortal(path))
	}
	if err := flag.Set("test.parallel", "64"); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

// stand is a fake backend with real workers.
type stand struct {
	backend *fake.Backend
	workers []atomic.Pointer[worker.Worker]
	servers []*httptest.Server
	options Options
	halted  atomic.Bool // the workers say that they do not write any more
	after   func()      // is called when the first controller has died

	mu   sync.Mutex
	told []worker.Command // of all controllers and to all workers
}

// hear keeps what a worker is told, and changes what it says.
func (s *stand) hear(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/follow"):
			raw, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(raw))
			var list []worker.Command
			_ = json.Unmarshal(raw, &list)
			s.mu.Lock()
			s.told = append(s.told, list...)
			s.mu.Unlock()
		case strings.HasSuffix(r.URL.Path, "/status") && s.halted.Load():
			rec := httptest.NewRecorder()
			next.ServeHTTP(rec, r)
			var status worker.Status
			_ = json.Unmarshal(rec.Body.Bytes(), &status)
			status.Halted = "the controller was gone"
			_ = json.NewEncoder(w).Encode(status)
			return
		}
		next.ServeHTTP(w, r)
	})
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
			token.Guard(s.hear(s.workers[i].Load().Handler())).ServeHTTP(w, r)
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
	s.options = Options{Site: place, Token: token, Dir: filepath.Join(t.TempDir(), "run"), Limits: limits, Seed: 3, Log: log, timeline: timeline, pace: quick}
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
		{Name: "more", Level: more, Ramp: 5 * time.Second, Hold: 30 * time.Second},
		{Name: "down", Level: level(40, 2, plan.Probe), Ramp: 2 * time.Second, Hold: 3 * time.Second, Descent: true, Check: plan.CheckNone},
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
	if n := lines(t, s.options.Dir, RunFile); n < int(s.options.timeline.Length()/stats.Width) {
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

// A run of p0 has no phases, and yet its people behave as on a day: as in the plans for the
// goal, or its numbers would say nothing about them.
func TestAMeasuringRunImitatesADay(t *testing.T) {
	t.Parallel()
	crowd := level(60, 30, 4)
	s := newStand(t, plan.Timeline{{Name: "steady", Level: crowd, Ramp: 5 * time.Second, Hold: 80 * time.Second, Purpose: plan.P0}}, site.Chat, site.Chat)
	s.options.Site.Profile = plan.P0
	res, err := Run(t.Context(), s.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Pass || len(res.Stages) != 1 || res.Stages[0].Verdict != Met || len(res.Stages[0].Minutes) != 1 {
		t.Errorf("%s: %v: %+v", res.Verdict, res.Why, res.Stages)
	}
	var m Manifest
	if err := read(filepath.Join(s.options.Dir, ManifestFile), &m); err != nil {
		t.Fatal(err)
	}
	if !m.Shape.Daily || m.Shape.Turn == 0 || m.Limits.TwoTicks != gate.TwoTicks || m.Arch != runtime.GOARCH || res.Goal != nil {
		t.Errorf("%+v", m)
	}
	if _, err := os.Stat(filepath.Join(s.options.Dir, WorkloadFile)); err != nil {
		t.Error(err)
	}
	actions := int64(0)
	raw, err := os.ReadFile(filepath.Join(s.options.Dir, WindowsFile))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(raw)) {
		var w stats.Window
		if err := json.Unmarshal([]byte(line), &w); err != nil {
			t.Fatal(err)
		}
		actions += w.Counts[phone.ActionsConfirmed]
	}
	if actions == 0 {
		t.Error("nobody has reacted, edited or deleted anything")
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
		{Name: "first", Level: level(10, 5, 1), Hold: 10 * time.Second},
		wave("up", 40, 10, 40*time.Second), wave("calm", 10, 1, 60*time.Second),
		{Name: "down", Level: level(4, 2, plan.Probe), Hold: 10 * time.Second, Descent: true, Check: plan.CheckNone},
	}, site.Chat)
	s.options.Watch = watcher{"bookie-2 is gone", time.Now().Add(30 * time.Second)}
	res, err := Run(t.Context(), s.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Fail || res.Broke == nil || res.Broke.Name != "wave_1" || res.Broke.Why != "bookie-2 is gone" || res.Stopped == "" {
		t.Errorf("%s: %v, broke %+v, stopped %q", res.Verdict, res.Why, res.Broke, res.Stopped)
	}
}

// With GoOn, neither an alarm nor a missed goal ends the run. Its time does.
func TestGoesOnUntilTheEnd(t *testing.T) {
	t.Parallel()
	wave := func(name string, users int, sends float64, hold time.Duration) plan.Stage {
		return plan.Stage{Name: name, Wave: 1, Level: level(users, users/2, sends), Hold: hold, Chained: name != "up", Check: plan.CheckNone}
	}
	s := newStand(t, plan.Timeline{
		{Name: "first", Level: level(10, 5, 1), Hold: 10 * time.Second},
		wave("up", 40, 10, 10*time.Second), wave("calm", 10, 1, 30*time.Second),
		{Name: "after", Level: level(20, 10, 2), Hold: 5 * time.Minute},
	}, site.Chat)
	s.options.GoOn = true
	s.options.End = time.Now().Add(50 * time.Second)
	s.options.Watch = watcher{"bookie-2 is gone; a disk is full", time.Now().Add(20 * time.Second)}
	res, err := Run(t.Context(), s.options)
	if err != nil {
		t.Fatal(err)
	}
	if res.Verdict != audit.Fail || res.Broke != nil || res.Stopped != outOfTime || res.Seconds < 30 || res.Seconds > 150 {
		t.Errorf("%s after %.0f s: %v, broke %+v, stopped %q", res.Verdict, res.Seconds, res.Why, res.Broke, res.Stopped)
	}
	if len(res.Signs) != 2 || res.Signs[0].What != "bookie-2 is gone" || res.Signs[0].Tool {
		t.Errorf("signs: %+v", res.Signs)
	}
	if res.Audit == nil || res.Audit.Missing != 0 {
		t.Errorf("audit: %+v", res.Audit)
	}
}

func goingOn(t *testing.T, workers int) *run {
	t.Helper()
	out, err := newOutput(filepath.Join(t.TempDir(), "run"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = out.close() })
	return &run{
		Options: Options{GoOn: true, Log: slog.New(slog.DiscardHandler), pace: quick}, crew: &crew{names: make([]string, workers)},
		out: out, start: time.Now(), borne: map[string]bool{}, lost: map[int]bool{},
	}
}

func TestTheBackendHasFailed(t *testing.T) {
	window := func(due, confirmed int64) stats.Window {
		return stats.Window{Counts: map[string]int64{phone.Due: due, phone.Confirmed: confirmed}}
	}
	for name, c := range map[string]struct {
		good int // a minute in which it works, or -1
		due  int64
		dead bool
	}{
		"never works":            {-1, 1000, true},
		"works for one minute":   {2, 1000, false},
		"works again at the end": {deadAfter - 1, 1000, false},
		"nobody writes":          {-1, 1, false},
	} {
		r := goingOn(t, 1)
		for i := range deadAfter * minute {
			w := window(c.due, 0)
			if i/minute == c.good {
				w = window(c.due, c.due*6/10)
			}
			r.windows = append(r.windows, w)
			if n := len(r.windows); n%minute == 0 {
				r.failed(n)
			}
		}
		if (r.dead != "") != c.dead || r.hurry() != r.dead {
			t.Errorf("%s: %q, %q", name, r.dead, r.hurry())
		}
	}
}

// The plan goes on to more load while the backend is already dead. The stage in
// which it died is the one that broke it.
func TestTheStageInWhichItFailed(t *testing.T) {
	r := goingOn(t, 1)
	for i := range (2 + deadAfter) * minute {
		confirmed := int64(1000)
		if i >= 2*minute {
			confirmed = 400
		}
		r.windows = append(r.windows, stats.Window{Index: i, Counts: map[string]int64{phone.Due: 1000, phone.Confirmed: confirmed}})
		if n := len(r.windows); n%minute == 0 {
			r.failed(n)
		}
	}
	if r.dead == "" || r.died != 2*time.Minute+30*time.Second {
		t.Fatalf("%q after %v", r.dead, r.died)
	}
	stages := []StageResult{{Name: "good", To: 125}, {Name: "bad", From: 125, To: 300}, {Name: "later", From: 300, To: 420}}
	if s := stageOf(stages, r.died); s == nil || s.Name != "bad" {
		t.Errorf("%+v", s)
	}
	if s := stageOf(nil, r.died); s != nil {
		t.Errorf("%+v", s)
	}
}

// After the controller stood still, the workers do not write all that was planned
// for that time at once.
func TestALateStage(t *testing.T) {
	r := goingOn(t, 0)
	r.start = time.Now().Add(-100 * time.Second)
	hold := func(name string) plan.Stage {
		return plan.Stage{Name: name, Hold: time.Minute, Level: level(10, 5, 1)}
	}
	if _, end, err := r.place(t.Context(), []plan.Stage{hold("first")}); err != nil || !end.Equal(r.start.Add(time.Minute)) {
		t.Fatal(end, err)
	}
	before := time.Now()
	first, end, err := r.place(t.Context(), []plan.Stage{hold("second"), hold("third")})
	if err != nil || first != 1 {
		t.Fatal(first, err)
	}
	second, third := r.placed[1], r.placed[2]
	if second.Start.Before(before.Add(stopIn)) || second.Base != 60 || !third.Start.Equal(second.until) || third.Base != 120 || !end.Equal(second.Start.Add(2*time.Minute)) {
		t.Errorf("%+v, %+v, end %v", second, third, end)
	}
	if n := r.planned(0, 100*time.Second); n != 60 {
		t.Errorf("%.0f messages were planned so far", n)
	}
}

func TestGoesOnWithoutAFewWorkers(t *testing.T) {
	r := goingOn(t, 8)
	for i := range r.crew.names {
		r.crew.names[i] = string(rune('a' + i))
	}
	r.lose(3, "worker d is silent")
	r.lose(3, "worker d is silent")
	r.lose(5, "worker f is silent")
	if r.hurry() != "" || r.fault != "worker d is silent" || len(r.signs) != 2 || !r.signs[0].Tool {
		t.Errorf("%q, %q, %+v", r.hurry(), r.fault, r.signs)
	}
	if r.lose(0, "worker a is silent"); r.hurry() == "" {
		t.Error("it goes on without three of eight workers")
	}
}

func TestThePauseDrill(t *testing.T) {
	t.Parallel()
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
				{Name: "pause", Level: level(10, 5, 1), Hold: 40 * time.Second, Drill: plan.Pause, Check: plan.CheckLate, Descent: true},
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
func (w watcher) State(context.Context) (monitor.State, error) {
	return monitor.State{}, errors.New("only a run that looks for limits asks this")
}

func TestStopsInOrder(t *testing.T) {
	t.Parallel()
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
