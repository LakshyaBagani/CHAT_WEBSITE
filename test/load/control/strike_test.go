package control

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

func fault(d time.Duration) plan.Stage {
	s := hold("faults_chat", plan.Faults, 3, d)
	s.Check, s.Fault = plan.CheckLate, "chat"
	return s
}

var chatOne = repair.Target{Host: "chat-1", Service: "chat"}

func striking(t *testing.T, ago time.Duration) *run {
	t.Helper()
	r := questing(t, &script{}, ago, fault(4*time.Minute))
	r.Breakable = map[string]repair.Target{"chat": chatOne}
	r.quest.state.Up = map[string]monitor.Members{"chat": {Up: 7, All: 7}, "kafka": {Up: 3, All: 3}}
	return r
}

func TestWhenSomethingIsBroken(t *testing.T) {
	for name, c := range map[string]struct {
		change func(r *run)
		d      repair.Decision
		ago    time.Duration
		ok     bool
	}{
		"all is well":               {func(*run) {}, repair.Decision{}, 10 * time.Second, true},
		"it is too late":            {func(*run) {}, repair.Decision{}, 90 * time.Second, false},
		"the stage has not begun":   {func(*run) {}, repair.Decision{}, -5 * time.Second, false},
		"another server is away":    {func(r *run) { r.quest.state.Up["kafka"] = monitor.Members{Up: 2, All: 3} }, repair.Decision{}, 10 * time.Second, false},
		"there is only one":         {func(r *run) { r.quest.state.Up["chat"] = monitor.Members{Up: 1, All: 1} }, repair.Decision{}, 10 * time.Second, false},
		"something is repaired":     {func(*run) {}, repair.Decision{Hold: "x"}, 10 * time.Second, false},
		"a repair was given up":     {func(r *run) { r.quest.lame = "x" }, repair.Decision{}, 10 * time.Second, false},
		"the run ends":              {func(r *run) { r.urgent = "x" }, repair.Decision{}, 10 * time.Second, false},
		"there is no money":         {func(r *run) { r.quest.poor = "x" }, repair.Decision{}, 10 * time.Second, false},
		"nobody may break it":       {func(r *run) { r.Breakable = nil }, repair.Decision{}, 10 * time.Second, false},
		"it is not a fault at all":  {func(r *run) { r.placed[0].Stage.Fault = "" }, repair.Decision{}, 10 * time.Second, false},
		"it was broken before that": {func(r *run) { r.quest.strikes = []strike{{Stage: 0}} }, repair.Decision{}, 10 * time.Second, false},
	} {
		r := striking(t, c.ago)
		c.change(r)
		before := len(r.quest.strikes)
		o, ok := r.strike(c.d)
		if ok != c.ok || ok && (o.Target != chatOne || o.Document != repair.Restart || len(o.Token) > 64) || len(r.quest.strikes)-before != map[bool]int{true: 1}[ok] {
			t.Errorf("%s: %v, %+v", name, ok, o)
		}
		if _, again := r.strike(c.d); again {
			t.Errorf("%s: it is broken twice", name)
		}
	}
}

// Only the restart that was ordered is no failure. That a program stays away is one,
// and so is a restart of anything else.
func TestAlarmsOfAFault(t *testing.T) {
	alarm := func(r *run, rule, host string, after time.Duration) monitor.Incident {
		return monitor.Incident{
			Rule: rule, Text: rule, Ceiling: search.Down, Stop: true, From: r.start.Add(after),
			Labels: prom.Labels{"host": host, "service": "chat", "cluster": "chat"},
		}
	}
	for name, c := range map[string]struct {
		rule, host string
		after      time.Duration
		marks      int
	}{
		"our restart":              {"restart", "chat-1", 20 * time.Second, 0},
		"a restart before":         {"restart", "chat-1", 5 * time.Second, 1},
		"a restart much later":     {"restart", "chat-1", 6 * time.Minute, 1},
		"a restart somewhere else": {"restart", "chat-2", 20 * time.Second, 1},
		"it does not come back":    {"silent", "chat-1", 20 * time.Second, 1},
	} {
		r := striking(t, 100*time.Second)
		r.Watch, r.quest.seen = &seer{}, time.Now()
		r.quest.strikes = []strike{{Stage: 0, At: 10 * time.Second, Order: repair.Order{Target: chatOne}, Status: repair.Done}}
		i := alarm(r, c.rule, c.host, c.after)
		r.heed([]monitor.Incident{i})
		r.quest.state.Open = []monitor.Incident{i}
		in, ok := r.symptoms()
		if len(r.quest.marks[0]) != c.marks || !ok || len(in.Cases) != c.marks {
			t.Errorf("%s: %+v, %+v", name, r.quest.marks[0], in.Cases)
		}
	}
}

// A fault that perhaps never came is no proof that the backend can bear it.
func TestAFaultThatNobodyHasSeen(t *testing.T) {
	for status, want := range map[repair.Status]string{"none": Useless, "": Useless, repair.Running: Useless, repair.Failed: Useless, repair.Unclear: Useless, repair.Done: Met} {
		r := striking(t, 4*time.Minute)
		if status != "none" {
			r.quest.strikes = []strike{{Stage: 0, At: 10 * time.Second, Order: repair.Order{Target: chatOne}, Status: status}}
		}
		for range 24 {
			r.seen(20, 1)
		}
		if g := r.grade(r.placed[0]); g.Verdict != want || (want == Useless) != (g.ceiling == search.Tool) {
			t.Errorf("%q: %s, %s", status, g.Verdict, g.Why)
		}
	}
}

// Wherever the controller dies, a program is broken at most once in a stage.
func TestAnotherControllerNeverBreaksItTwice(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		fate
		sent    int
		verdict string
	}{
		"before it is written down": {fate{Entry: "struck"}, 1, Met},
		"before it is sent":         {fate{Entry: "struck", Written: true}, 0, Useless},
		"while it runs":             {fate{Sending: true}, 1, Met},
		"after it is done":          {fate{Entry: "struck", Number: 2, Written: true}, 1, Met},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newLife(t)
			w := ward{dir: t.TempDir()}
			c.Stages, c.Backend = []stageList{{fault(30 * time.Second)}, lifeSteps[2]}, w.dir
			res, err := life(t, s, c.fate)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := os.ReadFile(filepath.Join(w.dir, "sent"))
			if n := bytes.Count(raw, []byte("\n")); n != c.sent {
				t.Errorf("the order was sent %d times, not %d", n, c.sent)
			}
			if len(res.Stages) != 2 || res.Stages[0].Verdict != c.verdict || (res.Verdict == audit.Pass) != (c.verdict == Met) {
				t.Errorf("%s: %v, %+v", res.Verdict, res.Why, res.Stages)
			}
			s.once(t, len(res.Stages))
			whole(t, s.options.Dir)
		})
	}
}

func TestAPlanWithFaultsNeedsAnOperator(t *testing.T) {
	s := newLife(t)
	s.options.timeline = plan.Timeline{fault(time.Minute), home}
	if _, err := Run(t.Context(), s.options); err == nil || !strings.Contains(err.Error(), "no operator") {
		t.Error(err)
	}
	s.options.Operator = &silentOperator{}
	if _, err := Run(t.Context(), s.options); err == nil || !strings.Contains(err.Error(), "may not start") {
		t.Error(err)
	}
}

// planned is the site for which a profile was made, with caps that are just enough.
func planned(profile string) *site.Site {
	n := plan.FleetOf(profile)
	s := &site.Site{
		Profile:   profile,
		Placement: &site.Placement{Mode: site.SingleAZ, Zone: "fixture", ZoneID: "fixture-A"},
		Admin: site.Admin{
			Connection: make([]string, n.App), Chat: make([]string, n.App), User: make([]string, n.App),
			Bookie: make([]string, n.Bookies), Kafka: make([]string, n.Kafka), LiveKit: make([]string, n.Calls),
		},
		Caps:    site.Caps{ServerUsers: map[string]int{plan.BK300: 4_700, plan.BK200: 9_000}[profile], WorkerUsers: 20_600, WorkerSends: 1_100, WorkerCalls: 210, Budget: "budget.json"},
		Agents:  make([]site.Agent, n.Machines),
		Workers: slices.Repeat([]site.Worker{{Role: site.Media}}, n.Workers),
	}
	return s
}

func TestAFleetThatCannotShowIt(t *testing.T) {
	for _, profile := range []string{plan.BK300, plan.BK200} {
		timeline, err := plan.New(profile, plan.Options{})
		if err != nil {
			t.Fatal(err)
		}
		n := plan.FleetOf(profile)
		for name, c := range map[string]struct {
			change func(s *site.Site)
			why    string // "": it may run
		}{
			"the planned one":             {func(*site.Site) {}, ""},
			"servers with too few places": {func(s *site.Site) { s.Caps.ServerUsers = 200_000 / n.App }, "users on the Connection servers"},
			"nobody knows the servers":    {func(s *site.Site) { s.Caps.ServerUsers = 0 }, "nobody has said how many users on the Connection servers"},
			"workers with too few phones": {func(s *site.Site) { s.Caps.WorkerUsers = 20_000 }, "users on the workers"},
			"nobody knows the workers":    {func(s *site.Site) { s.Caps.WorkerUsers = 0 }, "nobody has said how many users on the workers"},
			"workers that cannot begin":   {func(s *site.Site) { s.Caps.WorkerSends = 200 }, "messages a second"},
			"too few calls":               {func(s *site.Site) { s.Caps.WorkerCalls = 200 }, "calls on the workers"},
			"a Chat server less":          {func(s *site.Site) { s.Admin.Chat = s.Admin.Chat[1:] }, fmt.Sprintf("%d Chat servers", n.App-1)},
			"a shared server more":        {func(s *site.Site) { s.Admin.User = append(s.Admin.User, "x") }, fmt.Sprintf("%d servers of the other services", n.App+1)},
			"a bookie less":               {func(s *site.Site) { s.Admin.Bookie = s.Admin.Bookie[1:] }, "5 bookies"},
			"no bookies":                  {func(s *site.Site) { s.Admin.Bookie = nil }, "0 bookies"},
			"a Kafka server less":         {func(s *site.Site) { s.Admin.Kafka = s.Admin.Kafka[1:] }, fmt.Sprintf("%d Kafka servers", n.Kafka-1)},
			"no servers for calls":        {func(s *site.Site) { s.Admin.LiveKit = nil }, "0 LiveKit servers"},
			"a worker less":               {func(s *site.Site) { s.Workers = s.Workers[1:] }, "9 workers that write and call"},
			"a worker that only writes":   {func(s *site.Site) { s.Workers[0].Role = site.Chat }, "1 workers that only write"},
			"a machine less":              {func(s *site.Site) { s.Agents = s.Agents[1:] }, fmt.Sprintf("%d machines", n.Machines-1)},
			"a machine more":              {func(s *site.Site) { s.Agents = append(s.Agents, site.Agent{Host: "x"}) }, fmt.Sprintf("%d machines", n.Machines+1)},
			"nobody says where it is":     {func(s *site.Site) { s.Placement = nil }, "no placement"},
			"nobody has approved it":      {func(s *site.Site) { s.Caps.Budget = "" }, "budget"},
		} {
			s := planned(profile)
			c.change(s)
			err := able(timeline, s, fleet.ShapeFor(timeline, 1, s.Count(site.Chat), s.Count(site.Media)))
			if (err == nil) != (c.why == "") || err != nil && !strings.Contains(err.Error(), c.why) {
				t.Errorf("%s, %s: %v", profile, name, err)
			}
		}
	}
	if err := errors.Join(able(plan.Timeline{home}, &site.Site{}, fleet.Shape{})); err != nil {
		t.Error("another plan needs nothing of this:", err)
	}
}
