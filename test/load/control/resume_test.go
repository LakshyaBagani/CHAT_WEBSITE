package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
)

// mortalEnv names the file that tells this program to be a controller that dies.
const mortalEnv = "TEST_MORTAL_CONTROLLER"

// fate says what such a controller does, and when the system ends it at once, as
// a crash does.
type fate struct {
	Site     *site.Site  `json:"site"`
	Dir      string      `json:"dir"`
	Backend  string      `json:"backend"` // a folder: what is broken there, and what was sent
	Entry    string      `json:"entry"`   // dies at the first entry that has this part
	Number   int         `json:"number"`  // or a later one, from 0
	Written  bool        `json:"written"` // after it is on the disk, and not before
	Sending  bool        `json:"sending"` // or while an order is sent
	Stages   []stageList `json:"stages"`
	Timeline plan.Timeline
	Options  json.RawMessage `json:"goals"`
}

type stageList []plan.Stage

// steps is a search that gives out these steps one after the other. While
// something is repaired, it asks again after a short hold.
type steps struct {
	list  []stageList
	asked int
	holds int
}

func (s *steps) Next(_ time.Duration, _ []search.Outcome, room search.Room) search.Step {
	if room.Hold != "" {
		s.holds++
		return search.Step{Stages: []plan.Stage{hold(fmt.Sprintf("held_%d", s.holds), plan.Throughput, 2, 10*time.Second)}}
	}
	s.asked++
	if s.asked > len(s.list) {
		return search.Step{}
	}
	return search.Step{Stages: s.list[s.asked-1], Notes: []search.Note{{What: fmt.Sprintf("step %d", s.asked), Why: "a test"}}}
}

func (s *steps) Axes() []search.Axis { return nil }

// ward is a backend with one program that can be broken. All that is known about
// it is in a folder, so it outlives a controller.
type ward struct {
	dir     string
	sending func() // called while an order is sent
}

func (w ward) has(name string) bool {
	_, err := os.Stat(filepath.Join(w.dir, name))
	return err == nil
}

func (w ward) put(name, text string) {
	f, err := os.OpenFile(filepath.Join(w.dir, name), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		panic(err)
	}
	_, _ = f.WriteString(text + "\n")
	_ = f.Close()
}

func (w ward) State(context.Context) (monitor.State, error) {
	up := 3
	if w.has("broken") && !w.has("started") {
		up = 2
	}
	s := monitor.State{Up: map[string]monitor.Members{"chat": {Up: up, All: 3}}}
	if w.has("busy") && !w.has("calm") {
		s.Open = append(s.Open, monitor.Incident{Rule: "app_cpu", Text: "a server is too busy", Ceiling: search.Goal})
	}
	if w.has("full") {
		s.Open = append(s.Open, monitor.Incident{Rule: "bookkeeper_disk", Text: "a disk is full", Ceiling: search.Safety})
	}
	return s, nil
}
func (w ward) Alarm(context.Context) (string, error)    { return "", nil }
func (w ward) Ready(context.Context) (string, error)    { return "", nil }
func (w ward) Backlog(context.Context) (float64, error) { return 0, nil }

func (w ward) Send(_ context.Context, o repair.Order) (repair.Result, error) {
	w.put("sent", o.Token)
	w.put("started", "")
	if w.sending != nil {
		w.sending()
	}
	return repair.Result{Token: o.Token, Status: repair.Running}, nil
}

func (w ward) Find(_ context.Context, o repair.Order) (repair.Result, error) {
	if !w.has("started") {
		return repair.Result{}, errors.New("nobody has heard of it")
	}
	return repair.Result{Token: o.Token, Status: repair.Done}, nil
}

// nurse is a simple mender: one order when a server is missing.
type nurse struct {
	order   *repair.Order // that has not ended
	unclear int
	over    bool
}

func (n *nurse) Next(in repair.Input) repair.Decision {
	const why = "a server of chat is started again"
	if r := in.Result; r != nil && r.Status == repair.Done {
		n.order = nil
	} else if r != nil && r.Status == repair.Unclear {
		n.unclear++
	}
	switch {
	case n.over || in.Stop != "":
	case n.unclear == 5:
		n.over = true
		return repair.Decision{GiveUp: "nobody knows what has become of the order"}
	case n.order != nil:
		return repair.Decision{Hold: why, Find: n.order}
	case in.Up["chat"].Up < in.Up["chat"].All:
		n.order = &repair.Order{Token: "token-1", Document: repair.Restart, Target: repair.Target{Host: "h", Service: "chat"}}
		return repair.Decision{Hold: why, Order: n.order}
	}
	return repair.Decision{}
}

func (f fate) options() (Options, error) {
	o := Options{Site: f.Site, Token: token, Dir: f.Dir, Seed: 3, Log: slog.New(slog.DiscardHandler), timeline: f.Timeline, pace: quick, searcher: &steps{list: f.Stages}}
	w := ward{dir: f.Backend}
	o.Watch, o.Operator, o.mender = w, w, &nurse{}
	o.Breakable = map[string]repair.Target{"chat": {Host: "h", Service: "chat"}}
	return o, json.Unmarshal(f.Options, &o.Limits)
}

// mortal is the controller of a test. It is a program of its own, because nothing
// in it may end in order.
func mortal(path string) int {
	var f fate
	if err := read(path, &f); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	o, err := f.options()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	die := func() {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	}
	var seen atomic.Int64
	o.watched = func(e entry, written bool) {
		if f.Entry == "" || part(e) != f.Entry || written != f.Written {
			return
		}
		if int(seen.Add(1))-1 == f.Number {
			die()
		}
	}
	if f.Sending {
		w := ward{dir: f.Backend, sending: die}
		o.Operator = w
	}
	if _, err := Run(context.Background(), o); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	return 0 // it has lived to the end, which the test does not want
}

// part names what an entry holds.
func part(e entry) string {
	switch {
	case e.Repair != nil && e.Repair.Decision.Order != nil:
		return "order"
	case e.Struck != nil:
		return "struck"
	case e.Asked != nil:
		return "asked"
	case e.Placed != nil:
		return "placed"
	case e.Sent != nil:
		return "sent"
	case e.Ended != nil:
		return "ended"
	case e.Halted != nil:
		return "halted"
	case e.Loaded != nil:
		return "loaded"
	case e.Done != nil:
		return "done"
	}
	return ""
}

// life plays a run whose first controller dies, and then goes on with a second
// one. It returns what this one says.
func life(t *testing.T, s *stand, f fate) (*Result, error) {
	t.Helper()
	raw, err := json.Marshal(s.options.Limits)
	if err != nil {
		t.Fatal(err)
	}
	f.Site, f.Dir, f.Options, f.Timeline = s.options.Site, s.options.Dir, raw, s.options.timeline
	path := filepath.Join(t.TempDir(), "fate.json")
	if err := write(path, f); err != nil {
		t.Fatal(err)
	}
	c := exec.CommandContext(t.Context(), os.Args[0]) //nolint:gosec // this program
	c.Env = append(os.Environ(), mortalEnv+"="+path)
	out, err := c.CombinedOutput()
	if state, ok := c.ProcessState.Sys().(syscall.WaitStatus); !ok || !state.Signaled() {
		t.Fatalf("the first controller has not died: %v, %s", err, out)
	}
	o, err := f.options()
	if err != nil {
		t.Fatal(err)
	}
	o.Log = s.options.Log
	if s.after != nil {
		s.after()
	}
	return Resume(t.Context(), o)
}

func newLife(t *testing.T) *stand {
	highest := hold("highest", plan.Rising, 5, 10*time.Minute)
	return newStand(t, plan.Timeline{highest, home}, site.Chat, site.Chat)
}

var lifeSteps = []stageList{
	{hold("first", plan.Rising, 3, 20*time.Second)},
	{hold("second", plan.Throughput, 5, 20*time.Second)},
	{{Name: "home", Phase: plan.Recovery, Ramp: 2 * time.Second, Hold: 3 * time.Second, Level: level(20, 2, plan.Probe)}},
}

// Wherever the first controller dies, the run is the same as with only one: no
// message is missing and none is written twice.
func TestAnotherControllerGoesOn(t *testing.T) {
	t.Parallel()
	for name, f := range map[string]fate{
		"before the first question":       {Entry: "asked"},
		"before the first stage":          {Entry: "placed"},
		"before a question":               {Entry: "asked", Number: 1},
		"before a stage is written down":  {Entry: "placed", Number: 1},
		"before a stage is sent":          {Entry: "placed", Number: 1, Written: true},
		"in a stage":                      {Entry: "sent", Number: 1, Written: true},
		"in the last stage":               {Entry: "sent", Number: 2, Written: true},
		"when the load has ended":         {Entry: "loaded"},
		"after the last answers":          {Entry: "done", Written: true},
		"when the evidence is complete":   {Entry: "done", Number: 2, Written: true},
		"before the last look at numbers": {Entry: "done", Number: 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLife(t)
			f.Stages, f.Backend = lifeSteps, t.TempDir()
			res, err := life(t, s, f)
			if err != nil {
				t.Fatal(err)
			}
			if res.Verdict != audit.Pass || res.Stopped != "" {
				t.Errorf("%s: %v, stopped %q", res.Verdict, res.Why, res.Stopped)
			}
			if got := names(res.Stages); !slices.Equal(got, []string{"first", "second", "home"}) {
				t.Errorf("%v", got)
			}
			for _, x := range res.Stages {
				if x.Verdict != Met {
					t.Errorf("%s: %s, %s", x.Name, x.Verdict, x.Why)
				}
			}
			if want := 3*20 + 5*20 + 2.6*2 + 3*plan.Probe; res.Audit == nil || math.Abs(float64(res.Audit.Planned)-want) > 1.5 || res.Audit.Missing != 0 {
				t.Errorf("the plan has %.1f messages: %+v", want, res.Audit)
			}
			s.once(t, 3)
			whole(t, s.options.Dir)
		})
	}
}

// once checks that the workers have been told each stage with one beginning only.
func (s *stand) once(t *testing.T, stages int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	starts := map[int]time.Time{}
	for _, c := range s.told {
		if before, ok := starts[c.Index]; ok && !before.Equal(c.Start) {
			t.Errorf("stage %d was placed twice: %v and %v", c.Index, before, c.Start)
		}
		starts[c.Index] = c.Start
	}
	if len(starts) != stages {
		t.Errorf("%d stages were placed, not %d", len(starts), stages)
	}
}

// whole checks that no file of the run has a hole or something twice.
func whole(t *testing.T, dir string) {
	t.Helper()
	windows, err := readLines[stats.Window](filepath.Join(dir, WindowsFile))
	if err != nil {
		t.Fatal(err)
	}
	brief, err := readLines[Line](filepath.Join(dir, RunFile))
	if err != nil || len(brief) != len(windows) {
		t.Errorf("%d windows, but %d lines for the charts, %v", len(windows), len(brief), err)
	}
	for i, w := range windows {
		if w.Index != i || i < len(brief) && brief[i].Elapsed != float64(10*(i+1)) {
			t.Errorf("window %d has the number %d", i, w.Index)
		}
	}
	placed, err := readLines[Placed](filepath.Join(dir, StagesFile))
	if err != nil {
		t.Fatal(err)
	}
	for i, p := range placed {
		if p.Index != i {
			t.Errorf("line %d of the stages has the number %d", i, p.Index)
		}
	}
}

// An order that was written down is never sent by another controller.
func TestAnotherControllerNeverRepeatsAnOrder(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		fate
		sent    int
		verdict audit.Verdict
		what    string
	}{
		"before it is written down": {fate{Entry: "order"}, 1, audit.Pass, "the order is done"},
		"before it is sent":         {fate{Entry: "order", Written: true}, 0, audit.Fail, "the repair was given up"},
		"while it runs":             {fate{Sending: true}, 1, audit.Pass, "the order is done"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLife(t)
			w := ward{dir: t.TempDir()}
			w.put("broken", "")
			c.Stages, c.Backend = lifeSteps, w.dir
			res, err := life(t, s, c.fate)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := os.ReadFile(filepath.Join(w.dir, "sent"))
			if n := bytes.Count(raw, []byte("\n")); n != c.sent {
				t.Errorf("the order was sent %d times, not %d", n, c.sent)
			}
			if res.Verdict != c.verdict || !slices.Contains(names(res.Stages), "home") {
				t.Errorf("%s: %v, %v", res.Verdict, res.Why, names(res.Stages))
			}
			events, _ := os.ReadFile(filepath.Join(s.options.Dir, RepairsFile))
			if !strings.Contains(string(events), c.what) {
				t.Errorf("%q is not in %s", c.what, events)
			}
			s.once(t, len(res.Stages))
			whole(t, s.options.Dir)
		})
	}
}

// A stage or a run that ends early does so only once.
func TestAnotherControllerAfterAnEarlyEnd(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		fate
		wrong   string
		names   []string
		verdict audit.Verdict
	}{
		"a stage has ended early":     {fate{Entry: "ended", Written: true}, "busy", []string{"first", "second", "home"}, audit.Pass}, // an answer of the search, but not a healthy load
		"the run will be stopped":     {fate{Entry: "halted", Written: true}, "full", []string{"first", "stop"}, audit.Fail},
		"the last stage is not sent":  {fate{Entry: "placed", Number: 1, Written: true}, "full", []string{"first", "stop"}, audit.Fail},
		"the run was stopped already": {fate{Entry: "loaded", Written: true}, "full", []string{"first", "stop"}, audit.Fail},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, w := newLife(t), ward{dir: t.TempDir()}
			w.put(c.wrong, "")
			s.after = func() { w.put("calm", "") }
			c.Stages, c.Backend = lifeSteps, w.dir
			res, err := life(t, s, c.fate)
			if err != nil {
				t.Fatal(err)
			}
			if got := names(res.Stages); res.Verdict != c.verdict || !slices.Equal(got, c.names) {
				t.Errorf("%s: %v, %v", res.Verdict, res.Why, got)
			}
			if first := res.Stages[0]; c.wrong == "busy" && (first.Verdict == Met || first.Why == "") {
				t.Errorf("the stage that has ended early: %s, %q", first.Verdict, first.Why)
			}
			placed, err := readLines[Placed](filepath.Join(s.options.Dir, StagesFile))
			if err != nil || len(placed) == 0 {
				t.Fatal(placed, err)
			}
			last := newStep(placed[len(placed)-1].Command)
			if want := last.Base + last.sent(last.until); res.Audit == nil || math.Abs(float64(res.Audit.Planned)-want) > 1.5 || res.Audit.Missing != 0 || res.Audit.Duplicates != 0 {
				t.Errorf("the plan has %.1f messages: %+v", want, res.Audit)
			}
			s.once(t, len(c.names))
		})
	}
}

// If the workers have ended the run themselves, all that is left is the evidence.
func TestAnotherControllerComesTooLate(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(t *testing.T, s *stand){
		"they have stopped writing": func(_ *testing.T, s *stand) { s.halted.Store(true) },
		"one was started again":     func(t *testing.T, s *stand) { s.restart(t, 1) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLife(t)
			dir := t.TempDir()
			s.after = func() { change(t, s) }
			res, err := life(t, s, fate{Entry: "sent", Number: 1, Written: true, Stages: lifeSteps, Backend: dir})
			if err != nil {
				t.Fatal(err)
			}
			if res.Verdict != audit.Invalid || !has(res.Why, "too late") || res.Audit == nil || res.Audit.Planned == 0 {
				t.Errorf("%s: %v, %+v", res.Verdict, res.Why, res.Audit)
			}
			if got := names(res.Stages); !slices.Equal(got, []string{"first", "stop"}) {
				t.Errorf("%v", got)
			}
		})
	}
}

func TestWhatCannotGoOn(t *testing.T) {
	t.Parallel()
	place := &site.Site{RunID: "x", Workers: []site.Worker{{ID: "a", Role: site.Chat}}}
	good := Manifest{RunID: "x", Workers: place.Ordered(), Timeline: plan.Timeline{home}, Arch: runtime.GOARCH}
	for name, c := range map[string]struct {
		change func(t *testing.T, dir string, m *Manifest) bool // false: there is no manifest
		want   string
	}{
		"it has not begun":          {func(*testing.T, string, *Manifest) bool { return false }, "before its first message"},
		"another kind of run":       {func(_ *testing.T, _ string, m *Manifest) bool { m.Timeline = plan.Timeline{{Name: "x"}}; return true }, "looks for limits"},
		"it belongs to others":      {func(_ *testing.T, _ string, m *Manifest) bool { m.Workers = nil; return true }, "other machines"},
		"made on another processor": {func(_ *testing.T, _ string, m *Manifest) bool { m.Arch = "pdp11"; return true }, "another schedule"},
		"made before it was noted":  {func(_ *testing.T, _ string, m *Manifest) bool { m.Arch = ""; return true }, "another schedule"},
		"it has ended": {func(t *testing.T, dir string, _ *Manifest) bool {
			return write(filepath.Join(dir, ResultFile), 1) == nil
		}, "its result"},
		"somebody else plays it": {func(t *testing.T, dir string, _ *Manifest) bool {
			j, _, _, err := openJournal(dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = j.close() })
			return true
		}, errPlayed.Error()},
	} {
		dir, m := t.TempDir(), good
		if c.change(t, dir, &m) {
			if err := write(filepath.Join(dir, ManifestFile), m); err != nil {
				t.Fatal(err)
			}
		}
		if name == "somebody else plays it" {
			if _, err := Rescue(t.Context(), place, token, dir); !errors.Is(err, errPlayed) {
				t.Errorf("the evidence was taken away from another controller: %v", err)
			}
		}
		if _, err := Resume(t.Context(), Options{Site: place, Dir: dir, Log: slog.New(slog.DiscardHandler)}); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestTheJournalIsReadAgain(t *testing.T) {
	dir := t.TempDir()
	j, _, _, err := openJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []entry{{Began: &began{1}}, {Known: &known{Poor: "no money"}}, {Began: &began{2}}} {
		if err := j.write(e, true); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, JournalFile)
	add := func(text string) {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.WriteString(text)
		_ = f.Close()
	}
	add(`{"known":{"fault":"cut`)
	j, entries, gap, err := openJournal(dir)
	if err != nil || gap != "" || len(entries) != 3 || j.generation != 3 {
		t.Fatalf("%d entries, generation %d, %q, %v", len(entries), j.generation, gap, err)
	}
	if err := j.write(entry{Loaded: &loaded{}}, false); err != nil {
		t.Fatal(err)
	}
	_ = j.close()
	add("not JSON\n")
	j, entries, gap = reopened(t, dir)
	if !strings.Contains(gap, "line 5") || len(entries) != 4 {
		t.Errorf("%d entries, %q, %v", len(entries), gap, err)
	}
	_ = j.close()
}

// The same questions must have the same answers after they were on the disk.
func TestTheSearchSaysTheSameAgain(t *testing.T) {
	for _, profile := range []string{plan.AxesSmall, plan.FixedSmall, plan.Fixed200, plan.BK300, plan.BK200, plan.BKSmall} {
		t.Run(profile, func(t *testing.T) { saysTheSame(t, profile) })
	}
}

func saysTheSame(t *testing.T, profile string) {
	timeline, err := plan.New(profile, plan.Options{Faults: profile == plan.FixedSmall || profile == plan.Fixed200})
	if err != nil {
		t.Fatal(err)
	}
	tooMuch := 100.0
	if timeline.Fixed() {
		tooMuch = 2.5 * plan.ReferenceOf(timeline)
	}
	var entries []entry
	s, at, news, stages := search.For(timeline, time.Hour), time.Duration(0), []heard(nil), 0
	for range 500 {
		room := search.Room{Users: 300_000, Sends: 1e5}
		if len(entries) == 20 {
			room.Hold = "something is repaired"
		}
		list := make([]search.Outcome, len(news))
		for i, n := range news {
			list[i] = n.Outcome
		}
		step := s.Next(at, list, room)
		raw, err := json.Marshal(entry{Asked: &asked{at, news, room, step}})
		if err != nil {
			t.Fatal(err)
		}
		var e entry
		if err := json.Unmarshal(raw, &e); err != nil {
			t.Fatal(err)
		}
		entries, news = append(entries, e), nil
		if len(step.Stages) == 0 {
			break
		}
		for _, x := range step.Stages {
			h := heard{Outcome: search.Outcome{Index: stages, Stage: x, Level: x.Level, Health: search.Healthy, From: at, To: at + x.Length()}, Final: true}
			if x.Phase == plan.Throughput && x.Level.Sends > tooMuch || x.Phase == plan.Connections && x.Level.Users > 1200 {
				h.Health, h.Ceiling, h.Why = search.Missed, search.Goal, "too much"
			}
			news, at, stages = append(news, h), h.To, stages+1
		}
	}
	if len(entries) < 20 {
		t.Fatalf("only %d questions", len(entries))
	}
	r := questing(t, &script{}, time.Minute)
	r.quest.searcher = search.For(timeline, time.Hour)
	if odd := r.replay(entries); odd != "" {
		t.Error(odd)
	}
	r.quest.searcher = search.For(timeline, time.Hour)
	entries[3].Asked.Step.Stages[0].Hold++
	if odd := r.replay(entries); !strings.Contains(odd, "something else") {
		t.Errorf("another answer was not noticed: %q", odd)
	}
}

// What the first controller has had in its memory, the second one has too.
func TestTheStateComesBack(t *testing.T) {
	a := questing(t, &script{}, 100*time.Second)
	var err error
	if a.journal, _, _, err = openJournal(a.out.dir); err != nil {
		t.Fatal(err)
	}
	must := func(_ int, _ time.Time, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	a.consult(0, nil, search.Room{})
	must(a.place(t.Context(), append([]plan.Stage{hold("first", plan.Rising, 5, time.Minute)}, burst(8, 2*time.Minute, time.Minute)...)))
	a.mark(20*time.Second, mark{key: "gone", health: search.Missed, ceiling: search.Down, why: "a server is gone"})
	a.mark(30*time.Second, mark{key: "gone", health: search.Missed, ceiling: search.Down, why: "a server is gone"})
	a.shorten("a server is gone")
	a.consult(100*time.Second, a.news(), search.Room{Hold: "it is started again"})
	must(a.place(t.Context(), []plan.Stage{hold("held", plan.Rising, 2, time.Minute)}))
	a.quest.poor = "no money"
	a.must("something else")
	_ = a.keep(entry{Known: &known{Poor: "no money"}})
	_ = a.journal.close()

	b := questing(t, &script{}, 0)
	b.start = a.start
	_, entries, gap := reopened(t, a.out.dir)
	if gap != "" {
		t.Fatal(gap)
	}
	b.quest.searcher = &script{}
	if odd := b.replay(entries); odd != "" {
		t.Fatal(odd)
	}
	if len(a.placed) != 3 || !same(steppedOf(a.placed), steppedOf(b.placed)) {
		t.Errorf("%+v\n%+v", a.placed, b.placed)
	}
	if x, y := fmt.Sprint(rounded(a.quest.marks), a.quest.told, a.quest.fresh, a.quest.poor, a.quest.held, a.urgent), fmt.Sprint(rounded(b.quest.marks), b.quest.told, b.quest.fresh, b.quest.poor, b.quest.held, b.urgent); x != y {
		t.Errorf("%s\n%s", x, y)
	}
	if !b.spot.playing || !b.spot.sent || b.spot.first != 2 {
		t.Errorf("%+v", b.spot)
	}
}

// rounded forgets what the clock of the system does not know.
func rounded(marks map[int][]mark) map[int][]mark {
	for _, list := range marks {
		for i := range list {
			list[i].last = list[i].last.Round(time.Millisecond)
		}
	}
	return marks
}

// steppedOf is all that a step holds, as it can be compared.
func steppedOf(list []step) (all []string) {
	for _, s := range list {
		c := s.Command
		c.Start = c.Start.UTC().Round(0)
		all = append(all, fmt.Sprintf("%+v %v %q", c, s.until.UTC().Round(0), s.held))
	}
	return all
}

// If a stage ends early and the next one comes late, the workers have gone on with
// the first one: its messages belong to the plan.
func TestALateStageAfterAnEarlyEnd(t *testing.T) {
	r := questing(t, &script{}, 100*time.Second, hold("first", plan.Rising, 5, 10*time.Minute))
	r.placed[0].until = r.start.Add(80 * time.Second)
	if _, _, err := r.place(t.Context(), []plan.Stage{hold("next", plan.Rising, 2, time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if a, b := r.placed[0], r.placed[1]; !b.Start.Equal(a.until) || math.Abs(b.Base-5*b.Start.Sub(r.start).Seconds()) > 1e-6 || b.Start.Before(time.Now()) {
		t.Errorf("%+v\n%+v", a, b)
	}
}

func TestAStageThatPerhapsNobodyHas(t *testing.T) {
	for name, c := range map[string]struct {
		began time.Duration // before now
		sent  bool
		ends  bool
	}{
		"it has not begun":   {-3 * time.Second, false, false},
		"it began long ago":  {30 * time.Second, false, true},
		"all workers had it": {30 * time.Second, true, false},
	} {
		r := questing(t, &script{}, c.began, hold("first", plan.Rising, 5, 10*time.Minute))
		if why := r.rejoin(t.Context(), spot{playing: true, sent: c.sent, end: r.placed[0].until}); why != "" || (r.hurry() != "") != c.ends {
			t.Errorf("%s: %q, %q", name, why, r.hurry())
		}
	}
}
