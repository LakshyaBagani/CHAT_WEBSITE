package repair

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

const tick = 10 * time.Second

var began = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

// program is one of the made-up backend.
type program struct {
	away   bool
	gone   time.Duration // when it ended
	came   time.Duration // when it started again, or 0
	itself time.Duration // for so long it is away before it starts by itself; 0: never
	stays  bool          // a restart does not help
	sent   int           // restarts that have reached it
}

// world is a made-up backend with its monitor and an operator. Nothing here is
// AWS: it only behaves like it.
type world struct {
	t        *testing.T
	now      time.Duration
	programs map[Target]*program
	names    []Target           // in a fixed order
	extra    []monitor.Incident // what else the monitor says
	calm     bool
	stop     string
	noUp     bool // the monitor does not know who answers

	lose    bool                     // the answer to Send is lost
	refuse  bool                     // Send is refused
	takes   time.Duration            // of an order
	running map[string]time.Duration // tokens and when they end
	orders  []Order                  // that were sent
	at      []time.Duration
	kinds   map[string]Status // how an order ends, by document; Done if not said

	state   *State
	result  *Result
	resumes bool // the controller starts again after each input
	quick   bool // without the comparison in each step
	inputs  []Input
}

func newWorld(t *testing.T) *world {
	w := &world{t: t, calm: true, takes: 15 * time.Second, programs: map[Target]*program{}, running: map[string]time.Duration{}, kinds: map[string]Status{}, state: New("run-7"), now: time.Minute}
	for i := range 3 {
		for _, s := range []string{"chat", "user", "gateway"} {
			w.programs[Target{fmt.Sprintf("app-%d", i+1), s}] = &program{}
		}
		w.programs[Target{fmt.Sprintf("cassandra-%d", i+1), "cassandra"}] = &program{}
		w.programs[Target{fmt.Sprintf("kafka-%d", i+1), "kafka"}] = &program{}
		w.programs[Target{fmt.Sprintf("kafka-%d", i+1), "zookeeper"}] = &program{}
	}
	w.names = slices.SortedFunc(maps.Keys(w.programs), func(a, b Target) int { return strings.Compare(a.String(), b.String()) })
	return w
}

func (w *world) end(host, service string) *program {
	p := w.programs[Target{host, service}]
	p.away, p.gone = true, w.now
	return p
}

// incidents are what the rules of the monitor would say.
func (w *world) incidents() []monitor.Incident {
	list := slices.Clone(w.extra)
	for _, t := range w.names {
		p := w.programs[t]
		if !p.away && (p.came == 0 || w.now-p.came >= 2*time.Minute) {
			continue
		}
		// These are the labels in deploy/aws/hosts/render.py.
		labels := prom.Labels{"host": t.Host, "cluster": strings.TrimRight(t.Host, "-0123456789")}
		rule := "silent"
		switch t.Service {
		case "kafka", "cassandra", "gateway":
		case "zookeeper":
			rule, labels["service"] = "silent_other", t.Service
		default:
			labels["service"] = t.Service
		}
		if p.away && w.now-p.gone >= time.Minute {
			list = append(list, monitor.Incident{Rule: rule, Text: "does not answer", Labels: labels, From: began.Add(p.gone), Stop: rule == "silent"})
		}
		if !p.away {
			list = append(list, monitor.Incident{Rule: "restart", Text: "has started again", Labels: prom.Labels{"host": t.Host, "service": t.Service, "role": labels["cluster"], "cluster": labels["cluster"]}, From: began.Add(p.came), Stop: true, Ceiling: search.Down})
		}
	}
	return list
}

func (w *world) up() map[string]monitor.Members {
	if w.noUp {
		return nil
	}
	all := map[string]monitor.Members{}
	for t, p := range w.programs {
		m := all[t.Service]
		if m.All++; !p.away {
			m.Up++
		}
		all[t.Service] = m
	}
	return all
}

func (w *world) come(p *program) { p.away, p.came = false, w.now }

// step is one look of the controller, ten seconds after the last one.
func (w *world) step() Decision {
	w.t.Helper()
	w.now += tick
	for _, p := range w.programs {
		if p.away && p.itself > 0 && w.now-p.gone >= p.itself {
			w.come(p)
		}
	}
	anyAway := false
	for _, p := range w.programs {
		anyAway = anyAway || p.away
	}
	in := Input{At: w.now, Up: w.up(), Calm: w.calm && !anyAway, Result: w.result, Stop: w.stop}
	for _, i := range w.incidents() {
		if c, ok := Classify(i, began); ok {
			in.Cases = append(in.Cases, c)
		}
	}
	w.inputs = append(w.inputs, in)
	var twin *State
	if !w.quick {
		twin = copied(w.t, w.state)
	}
	d := w.state.Next(in)
	if twin != nil {
		if other := twin.Next(in); !reflect.DeepEqual(d, other) || !reflect.DeepEqual(copied(w.t, w.state), copied(w.t, twin)) {
			w.t.Fatalf("after a restart it decides something else:\n%+v\n%+v", d, other)
		}
	}
	if w.resumes {
		w.state = copied(w.t, w.state)
	}
	w.result = nil
	if d.Order != nil && d.Find != nil {
		w.t.Fatal("it sends and looks up in one decision")
	}
	if d.Order != nil {
		r, _ := w.Send(w.t.Context(), *d.Order)
		w.result = &r
	}
	if d.Find != nil {
		r, _ := w.Find(w.t.Context(), *d.Find)
		w.result = &r
	}
	return d
}

func copied(t *testing.T, s *State) *State {
	t.Helper()
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	next := new(State)
	if err := json.Unmarshal(raw, next); err != nil {
		t.Fatal(err)
	}
	return next
}

// Send is that of an Operator.
func (w *world) Send(_ context.Context, o Order) (Result, error) {
	w.orders, w.at = append(w.orders, o), append(w.at, w.now)
	switch {
	case w.refuse:
		return Result{Token: o.Token, Status: Failed}, nil
	case w.takes > 0:
		w.running[o.Token] = w.now + w.takes
	}
	if p := w.programs[o.Target]; o.Document == Restart && !w.refuse {
		p.sent++
	}
	if w.lose {
		return Result{Token: o.Token, Status: Unclear}, nil
	}
	return Result{Token: o.Token, Status: Running}, nil
}

// Find is that of an Operator.
func (w *world) Find(_ context.Context, o Order) (Result, error) {
	end, ok := w.running[o.Token]
	if !ok {
		return Result{Token: o.Token, Status: Unclear}, nil
	}
	if w.now < end {
		return Result{Token: o.Token, Status: Running}, nil
	}
	status := Done
	if s := w.kinds[string(o.Document)]; s != "" {
		status = s
	}
	if p := w.programs[o.Target]; status == Done && o.Document == Restart && p.away && !p.stays {
		w.come(p)
	}
	return Result{Token: o.Token, Status: status}, nil
}

// until steps until something is true, for at most so many steps.
func (w *world) until(what string, most int, is func(Decision) bool) Decision {
	w.t.Helper()
	for range most {
		if d := w.step(); is(d) {
			return d
		}
	}
	w.t.Fatalf("no %s within %d steps; state %+v, orders %v", what, most, w.state, w.orders)
	return Decision{}
}

// well waits for a case, if there is none, and for its good end.
func (w *world) well() Decision {
	w.t.Helper()
	w.until("case", 20, func(Decision) bool { return len(w.state.Cases) > 0 })
	return w.until("end of the case", 70, func(d Decision) bool {
		if d.GiveUp != "" {
			w.t.Fatalf("it gave up: %s", d.GiveUp)
		}
		return len(w.state.Cases) == 0
	})
}

func (w *world) givesUp(why string) {
	w.t.Helper()
	d := w.until("giving up", 70, func(d Decision) bool { return d.GiveUp != "" })
	if !strings.Contains(d.GiveUp, why) {
		w.t.Errorf("it gave up because %q and not because %q", d.GiveUp, why)
	}
	n := len(w.orders)
	for range 30 {
		if d := w.step(); d.GiveUp == "" || d.Order != nil {
			w.t.Fatalf("it goes on after it gave up: %+v", d)
		}
	}
	if len(w.orders) != n {
		w.t.Error("orders after it gave up")
	}
}

// sent lists the orders as text.
func (w *world) sent() string {
	var list []string
	for _, o := range w.orders {
		list = append(list, string(o.Document)+" "+o.Target.Service+"@"+o.Target.Host)
	}
	return strings.Join(list, ", ")
}
