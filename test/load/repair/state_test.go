package repair

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"regexp"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
)

// Row 3 of section 6: a spike of ten seconds.

func TestRow3TransientSpikeIsNotRepaired(t *testing.T) {
	w := newWorld(t)
	w.calm = false // one bad look
	w.step()
	w.calm = true
	for range 60 {
		if d := w.step(); d.Order != nil || d.Hold != "" || d.GiveUp != "" {
			t.Fatalf("%+v", d)
		}
	}
	if len(w.state.Cases) != 0 {
		t.Errorf("%+v", w.state.Cases)
	}
}

// Row 4: overload, a failover by itself, a dead service.

func TestRow4OverloadIsNeverRepaired(t *testing.T) {
	w := newWorld(t)
	w.calm = false
	for _, r := range []string{"app_cpu", "kafka_backlog", "chat_backlog"} {
		w.extra = append(w.extra, monitor.Incident{Rule: r, Text: r, Labels: prom.Labels{"host": "app-1", "cluster": "app"}, From: began, Stop: true, Ceiling: search.Goal})
	}
	for range 100 {
		if d := w.step(); d.Order != nil || d.Hold != "" || d.GiveUp != "" {
			t.Fatalf("%+v", d)
		}
	}
}

func TestRow4OwnRestartNeedsNoOrder(t *testing.T) {
	w := newWorld(t)
	w.end("app-2", "chat").itself = 15 * time.Second
	w.until("hold", 3, func(d Decision) bool { return d.Hold != "" })
	from := w.now
	w.well()
	if len(w.orders) != 0 {
		t.Errorf("orders: %s", w.sent())
	}
	if took := w.now - from; took < 110*time.Second || took > 150*time.Second {
		t.Errorf("it was well after %s", took)
	}
	for range 20 { // the rule still says that it has started again
		if d := w.step(); d.Hold != "" {
			t.Fatalf("the same end of a program is a new case: %+v", d)
		}
	}
}

func TestRow4DeadServiceIsRestartedOnce(t *testing.T) {
	w := newWorld(t)
	w.end("app-2", "chat")
	w.extra = []monitor.Incident{{Rule: "no_master", Text: "a shard has no master", Labels: prom.Labels{"shard": "s2"}, From: began.Add(w.now), Stop: true, Ceiling: search.Down}}
	w.until("restart", 20, func(d Decision) bool { return d.Order != nil && d.Order.Document == Restart })
	if len(w.state.Cases) > 2 { // the shard was seen first, and is over together with Chat
		t.Errorf("%d cases for one cause", len(w.state.Cases))
	}
	w.extra = nil
	w.well()
	if w.sent() != "diagnose chat@app-2, restart chat@app-2" {
		t.Errorf("orders: %s", w.sent())
	}
	good := regexp.MustCompile(`^[a-z0-9-]{8,64}$`)
	if a, b := w.orders[0].Token, w.orders[1].Token; a == b || !good.MatchString(a) || !good.MatchString(b) {
		t.Errorf("tokens %s and %s", a, b)
	}
}

func TestRow4SeveralAlertsAreOneCase(t *testing.T) {
	w := newWorld(t)
	for target := range w.programs {
		if target.Host == "app-3" {
			w.end(target.Host, target.Service)
		}
	}
	w.extra = []monitor.Incident{{Rule: "silent", Text: "does not answer", Labels: prom.Labels{"host": "app-3", "cluster": "app", "role": "app"}, From: began.Add(w.now), Stop: true}}
	for range 10 {
		w.step()
	}
	if len(w.state.Cases) != 1 || w.state.Cases[0].Kind != Unreachable {
		t.Fatalf("cases: %+v", w.state.Cases)
	}
	w.extra = nil // the machine is there again, but its programs are not
	for _, p := range w.programs {
		if p.away {
			w.come(p)
		}
	}
	w.well()
	if len(w.orders) != 0 {
		t.Errorf("orders for a dead machine: %s", w.sent())
	}
}

// Row 5: members of clusters, and orders that go wrong.

func TestRow5QuorumGate(t *testing.T) {
	for _, service := range []string{"bookie", "kafka", "zookeeper"} {
		host := service
		if service == "zookeeper" {
			host = "kafka"
		}
		t.Run(service+", one is away", func(t *testing.T) {
			w := newWorld(t)
			w.end(host+"-1", service)
			w.well()
			if want := fmt.Sprintf("diagnose %s@%s-1, restart %s@%s-1", service, host, service, host); w.sent() != want {
				t.Errorf("orders: %s", w.sent())
			}
		})
		t.Run(service+", two are away", func(t *testing.T) {
			w := newWorld(t)
			w.end(host+"-1", service)
			w.end(host+"-2", service)
			w.givesUp("is not well after 10 minutes")
			if len(w.orders) != 0 {
				t.Errorf("orders without the others: %s", w.sent())
			}
		})
		t.Run(service+", nobody knows who answers", func(t *testing.T) {
			w := newWorld(t)
			w.noUp = true
			w.end(host+"-1", service)
			w.givesUp("is not well after 10 minutes")
			if len(w.orders) != 0 {
				t.Errorf("orders without knowing the others: %s", w.sent())
			}
		})
	}
}

func TestRow5SecondMemberGoesAwayBeforeTheRestart(t *testing.T) {
	w := newWorld(t)
	w.end("bookie-1", "bookie")
	w.until("diagnosis", 20, func(d Decision) bool { return d.Order != nil })
	w.end("bookie-2", "bookie").itself = 100 * time.Second
	w.until("return of the second one", 20, func(d Decision) bool {
		away := w.programs[Target{"bookie-2", "bookie"}].away
		if away && d.Order != nil {
			t.Errorf("a member was restarted while another one was away: %s", w.sent())
		}
		return !away
	})
	w.well()
	if w.sent() != "diagnose bookie@bookie-1, restart bookie@bookie-1" {
		t.Errorf("orders: %s", w.sent())
	}
}

func TestRow5WhatOthersNeedComesFirst(t *testing.T) {
	w := newWorld(t)
	for _, x := range []Target{{"app-1", "gateway"}, {"app-1", "chat"}, {"bookie-1", "bookie"}, {"kafka-1", "zookeeper"}} {
		w.end(x.Host, x.Service)
	}
	w.takes = 5 * time.Second
	w.until("case", 20, func(Decision) bool { return len(w.state.Cases) > 0 })
	w.until("four restarts or the end", 60, func(d Decision) bool { return d.GiveUp != "" || len(w.state.Cases) == 0 })
	want := []string{"zookeeper", "bookie", "chat", "gateway"}
	n := 0
	for _, o := range w.orders {
		if o.Document == Restart {
			if o.Target.Service != want[n] {
				t.Errorf("restart %d is that of %s", n, o.Target)
			}
			n++
		}
	}
	if n < 3 {
		t.Errorf("only %s", w.sent())
	}
}

func TestRow5FailedRestartIsNotRepeated(t *testing.T) {
	t.Run("the order fails", func(t *testing.T) {
		w := newWorld(t)
		w.kinds[string(Restart)] = Failed
		w.end("app-1", "chat")
		w.givesUp("has failed")
		if w.sent() != "diagnose chat@app-1, restart chat@app-1" {
			t.Errorf("orders: %s", w.sent())
		}
	})
	t.Run("the program stays away", func(t *testing.T) {
		w := newWorld(t)
		w.end("app-1", "chat").stays = true
		w.givesUp("is not well after 10 minutes")
		if w.sent() != "diagnose chat@app-1, restart chat@app-1" {
			t.Errorf("orders: %s", w.sent())
		}
	})
}

func TestRow5PauseAfterARestart(t *testing.T) {
	w := newWorld(t)
	w.takes = time.Second
	w.end("app-1", "chat")
	w.end("app-2", "user")
	w.until("second restart", 60, func(d Decision) bool {
		return d.Order != nil && d.Order.Document == Restart && d.Order.Target.Service == "user"
	})
	if w.sent() != "diagnose chat@app-1, restart chat@app-1, diagnose user@app-2, restart user@app-2" {
		t.Errorf("orders: %s", w.sent())
	}
	if pause := w.at[2] - w.at[1]; pause < rest {
		t.Errorf("only %s after a restart", pause)
	}
	w.well()
}

func TestRow5AmbiguousSubmission(t *testing.T) {
	t.Run("it has arrived", func(t *testing.T) {
		w := newWorld(t)
		w.lose = true
		w.end("app-1", "chat")
		w.well()
		if w.sent() != "diagnose chat@app-1, restart chat@app-1" {
			t.Errorf("orders: %s", w.sent())
		}
	})
	t.Run("it has not arrived", func(t *testing.T) {
		w := newWorld(t)
		w.lose, w.takes = true, 0
		w.end("app-1", "chat")
		w.givesUp("nobody knows what has become of the order to diagnose")
		if w.sent() != "diagnose chat@app-1" {
			t.Errorf("orders: %s", w.sent())
		}
	})
}

func TestRow5DelayedSuccess(t *testing.T) {
	w := newWorld(t)
	w.takes = 100 * time.Second
	w.end("app-1", "chat")
	w.well()
	if w.sent() != "diagnose chat@app-1, restart chat@app-1" {
		t.Errorf("orders: %s", w.sent())
	}
}

func TestRow5CommandTimeout(t *testing.T) {
	w := newWorld(t)
	w.takes = time.Hour
	w.end("app-1", "chat")
	w.givesUp("nobody knows what has become of the order")
	if len(w.orders) != 1 {
		t.Errorf("orders: %s", w.sent())
	}
}

// The controller ends after it has written the order down. It has sent it, or it
// has not: the next one cannot know this.
func TestRow5ControllerCrash(t *testing.T) {
	for _, sent := range []bool{false, true} {
		t.Run(fmt.Sprintf("the order was sent: %v", sent), func(t *testing.T) {
			w := newWorld(t)
			w.end("app-1", "chat")
			w.until("restart", 20, func(d Decision) bool { return d.Order != nil && d.Order.Document == Restart })
			last := w.orders[len(w.orders)-1]
			if !sent {
				delete(w.running, last.Token)
			}
			w.state, w.result = copied(t, w.state), nil
			w.now += 40 * time.Second // until the next controller is there
			if d := w.step(); d.Order != nil || d.Find == nil || *d.Find != last {
				t.Fatalf("it does not look the order up: %+v", d)
			}
			if sent {
				w.well()
			} else {
				w.givesUp("nobody knows")
			}
			if len(w.orders) != 2 {
				t.Errorf("orders: %s", w.sent())
			}
		})
	}
}

// Row 6: when there is nothing more to do.

func TestRow6StopsAndStaysStopped(t *testing.T) {
	incident := func(rule string, c search.Ceiling) func(*world) {
		return func(w *world) {
			w.extra = []monitor.Incident{{Rule: rule, Text: rule, Labels: prom.Labels{"host": "bookie-1", "cluster": "bookie"}, From: began.Add(w.now), Stop: true, Ceiling: c}}
		}
	}
	stop := func(why string) func(*world) { return func(w *world) { w.stop = why } }
	for name, x := range map[string]struct {
		change func(*world)
		why    string
	}{
		"no more goals are met":    {func(w *world) { w.calm = false; w.programs[Target{"app-1", "chat"}].itself = 20 * time.Second }, "is not well after 10 minutes"},
		"SSM agent unavailable":    {func(w *world) { w.refuse = true }, "the order to diagnose chat on app-1 has failed"},
		"numbers are too old":      {stop("no numbers for 60 s"), "no numbers"},
		"the cost is not known":    {stop("nobody knows the cost"), "the cost"},
		"wrong data":               {stop("a message is missing"), "is missing"},
		"a disk is full":           {incident("disk", search.Safety), "disk"},
		"a shard has two masters":  {incident("two_masters", search.Safety), "two_masters"},
		"a rule that nobody knows": {incident("something_new", search.Down), "something_new"},
		"a machine that says nothing": {func(w *world) {
			w.extra = []monitor.Incident{{Rule: "silent", Text: "x", Labels: prom.Labels{"host": "app-1", "cluster": "app", "role": "app"}, From: began, Stop: true}}
		}, "the machine app-1 is not well"},
		"Redis does not come back": {func(w *world) {
			w.extra = []monitor.Incident{{Rule: "silent_database", Text: "x", Labels: prom.Labels{"service": "redis", "server": "r:6379"}, From: began}}
		}, "redis is not well"},
		"it was started twice before": {func(w *world) { w.state.Starts = map[string]int{"chat on app-1": 2} }, "was already started again 2 times"},
		"an order is out when it stops": {func(w *world) {
			w.takes = time.Hour
			w.until("order", 20, func(d Decision) bool { return d.Order != nil })
			w.stop = "wrong data"
		}, "wrong data"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.end("app-1", "chat")
			x.change(w)
			w.givesUp(x.why)
			for _, o := range w.orders {
				if o.Document == Restart {
					t.Errorf("orders: %s", w.sent())
				}
			}
		})
	}
}

func TestRow6TwoRestartsForAProgramAreTheMost(t *testing.T) {
	w := newWorld(t)
	for range 2 {
		w.end("app-1", "chat")
		w.until("case", 20, func(Decision) bool { return len(w.state.Cases) > 0 })
		w.well()
		for range 15 {
			w.step()
		}
	}
	w.end("app-1", "chat")
	w.givesUp("was already started again 2 times")
	if n := w.programs[Target{"app-1", "chat"}].sent; n != 2 {
		t.Errorf("%d restarts", n)
	}
}

// Row 7: the next controller plays the journal again and is where the last one was.
func TestRow7NextControllerPlaysTheJournal(t *testing.T) {
	w := newWorld(t)
	w.end("kafka-2", "zookeeper")
	w.end("app-1", "chat")
	for range 60 {
		w.step()
		next := New("run-7")
		tokens := 0
		for _, in := range w.inputs {
			if d := next.Next(in); d.Order != nil {
				if d.Order.Token != w.orders[tokens].Token {
					t.Fatalf("order %d has another token", tokens)
				}
				tokens++
			}
		}
		if tokens != len(w.orders) || !reflect.DeepEqual(copied(t, next), copied(t, w.state)) {
			t.Fatalf("%+v is not %+v", next, w.state)
		}
	}
	if w.sent() != "diagnose zookeeper@kafka-2, restart zookeeper@kafka-2, diagnose chat@app-1, restart chat@app-1" {
		t.Errorf("orders: %s", w.sent())
	}
}

// Row 8: the end of the 10 minutes is too near for another restart.
func TestRow8NoTimeLeft(t *testing.T) {
	w := newWorld(t)
	w.end("bookie-1", "bookie")
	w.end("bookie-2", "bookie").itself = 9 * time.Minute
	w.givesUp("there is no time left")
	if len(w.orders) != 0 {
		t.Errorf("orders: %s", w.sent())
	}
}

func TestCalmMustBeInARow(t *testing.T) {
	w := newWorld(t)
	w.end("app-1", "chat").itself = 5 * time.Second
	w.until("ten calm looks", 20, func(Decision) bool { return w.state.Calm == 10 })
	w.now += 30 * time.Second // nobody has looked
	if w.step(); w.state.Calm != 1 {
		t.Errorf("%d in a row", w.state.Calm)
	}
	w.calm = false
	if w.step(); w.state.Calm != 0 {
		t.Errorf("%d in a row", w.state.Calm)
	}
	w.calm = true
	w.well()
}

func TestClassify(t *testing.T) {
	for _, x := range []struct {
		rule    string
		stop    bool
		ceiling search.Ceiling
		labels  prom.Labels
		kind    Kind // empty: only a hint
		target  Target
		back    bool
	}{
		{"app_cpu", true, search.Goal, prom.Labels{"host": "app-1", "cluster": "app"}, Overload, Target{"app-1", "gateway"}, false},
		{"kafka_backlog", true, search.Goal, prom.Labels{"topic": "chat.copies"}, Overload, Target{}, false},
		{"bookkeeper_disk", true, search.Safety, prom.Labels{"host": "bookie-1", "cluster": "bookie", "path": "/"}, Danger, Target{"bookie-1", "bookie"}, false},
		{"bookkeeper_disk", true, search.Safety, prom.Labels{"host": "bookie-1", "cluster": "bookie", "path": "/ledgers"}, Danger, Target{"bookie-1", "bookie"}, false},
		{"silent", true, search.Down, prom.Labels{"host": "bookie-2", "cluster": "bookie"}, Member, Target{"bookie-2", "bookie"}, false},
		{"silent", true, search.Down, prom.Labels{"service": "bookie", "instance": "bookie-3:8000"}, Member, Target{"local", "bookie-3"}, false},
		{"restart", true, search.Down, prom.Labels{"host": "app-1", "cluster": "app", "role": "app", "service": "bridge"}, Stopped, Target{"app-1", "bridge"}, true},
		{"two_masters", true, search.Safety, prom.Labels{"shard": "s1"}, Danger, Target{}, false},
		{"no_master", true, search.Down, prom.Labels{"shard": "s1"}, Stopped, Target{"", "chat"}, false},
		{"restart", true, search.Down, prom.Labels{"host": "app-1", "cluster": "app", "role": "app", "service": "chat"}, Stopped, Target{"app-1", "chat"}, true},
		{"restart", true, search.Down, prom.Labels{"host": "docker", "cluster": "local", "service": "chat-2"}, Stopped, Target{"local", "chat-2"}, true},
		{"restart", true, search.Down, prom.Labels{"host": "docker", "cluster": "local", "service": "redis"}, Managed, Target{"local", "redis"}, true},
		{"restart", true, search.Down, prom.Labels{"host": "control", "cluster": "control", "role": "control", "service": "prometheus"}, Managed, Target{"control", "prometheus"}, true},
		{"out_of_memory", true, search.Down, prom.Labels{"host": "kafka-1", "cluster": "kafka", "role": "kafka", "service": "zookeeper"}, Member, Target{"kafka-1", "zookeeper"}, true},
		{"out_of_memory", true, search.Down, prom.Labels{"host": "app-1", "cluster": "app", "role": "app"}, Overload, Target{"app-1", ""}, true},
		{"silent", true, search.Down, prom.Labels{"host": "app-1", "cluster": "app", "service": "user"}, Stopped, Target{"app-1", "user"}, false},
		{"silent", true, search.Down, prom.Labels{"service": "chat", "instance": "chat-2:9100"}, Stopped, Target{"local", "chat-2"}, false},
		{"silent", true, search.Down, prom.Labels{"host": "app-1", "cluster": "app"}, Stopped, Target{"app-1", "gateway"}, false},
		{"silent", true, search.Down, prom.Labels{"host": "app-1", "cluster": "app", "role": "app"}, Unreachable, Target{"app-1", ""}, false},
		{"silent", true, search.Down, prom.Labels{"host": "worker-3", "cluster": "workers", "role": "worker"}, Unreachable, Target{"worker-3", ""}, false},
		{"silent", true, search.Down, prom.Labels{"host": "docker", "cluster": "local"}, Unreachable, Target{"local", ""}, false},
		{"silent", true, search.Down, prom.Labels{"host": "bookie-2", "cluster": "bookie"}, Member, Target{"bookie-2", "bookie"}, false},
		{"silent", true, search.Down, prom.Labels{"host": "kafka-2", "cluster": "kafka"}, Member, Target{"kafka-2", "kafka"}, false},
		{"silent_other", false, "", prom.Labels{"host": "kafka-2", "cluster": "kafka", "service": "zookeeper"}, Member, Target{"kafka-2", "zookeeper"}, false},
		{"silent_other", false, "", prom.Labels{"host": "media-1", "cluster": "media", "service": "livekit"}, Stopped, Target{"media-1", "livekit"}, false},
		{"silent_database", false, "", prom.Labels{"instance": "127.0.0.1:7072", "server": "x:6379", "service": "redis"}, Managed, Target{"", "redis"}, false},
		{"a_new_rule", true, search.Down, nil, Danger, Target{}, false},
		{"busy_machine", false, "", prom.Labels{"host": "app-1"}, "", Target{}, false},
		{"gateway_full", false, search.Setting, nil, "", Target{}, false},
	} {
		c, ok := Classify(monitor.Incident{Rule: x.rule, Text: "text", Labels: x.labels, From: began.Add(time.Minute), Stop: x.stop, Ceiling: x.ceiling}, began)
		if ok != (x.kind != "") || c.Kind != x.kind {
			t.Errorf("%s %v: %+v, %v", x.rule, x.labels, c, ok)
			continue
		}
		if ok && x.kind != Danger && x.kind != Overload && (c.Target != x.target || c.Back != x.back || c.Since != time.Minute || c.Why == "") {
			t.Errorf("%s %v: %+v", x.rule, x.labels, c)
		}
	}
	for _, r := range monitor.Rules { // each rule that ends a run has a kind that somebody has thought of
		if c, ok := Classify(monitor.Incident{Rule: r.Name, Stop: r.Stop, Ceiling: r.Ceiling}, began); r.Stop && (!ok || c.Kind == Danger && r.Ceiling != search.Safety) {
			t.Errorf("%s is %+v, %v", r.Name, c, ok)
		}
	}
}

// Thousands of made-up runs, in which programs end and orders get lost at random.
// The limits must hold in all of them, also if the controller starts again after
// each look.
func TestLimitsInRandomRuns(t *testing.T) {
	const parts, runs = 8, 250
	for part := range uint64(parts) {
		t.Run(fmt.Sprint("part ", part), func(t *testing.T) {
			t.Parallel()
			randomRuns(t, part*runs, runs)
		})
	}
}

func randomRuns(t *testing.T, from, runs uint64) {
	var restarts, gaveUp, well int
	for seed := from; seed < from+runs; seed++ {
		r := rand.New(rand.NewPCG(20261229, seed))
		w := newWorld(t)
		w.quick, w.resumes = seed%10 != 0, seed%4 == 0
		var targets []Target
		for _, s := range []string{"bookie", "kafka"} {
			for i := range 3 {
				targets = append(targets, Target{fmt.Sprintf("%s-%d", s, i+1), s})
			}
		}
		targets = append(targets, Target{"kafka-1", "zookeeper"}, Target{"kafka-2", "zookeeper"}, Target{"app-1", "chat"}, Target{"app-2", "chat"}, Target{"app-3", "gateway"}, Target{"app-1", "user"})
		check := &limits{t: t, seed: seed, seen: map[Target]time.Duration{}, starts: map[Target]int{}, inCase: map[Target]int{}}
		for range 250 {
			if r.Float64() < 0.02 {
				x := targets[r.IntN(len(targets))]
				if p := w.programs[x]; !p.away {
					*p = program{away: true, gone: w.now, stays: r.Float64() < 0.1, sent: p.sent}
					if r.Float64() < 0.5 {
						p.itself = time.Duration(5+r.IntN(200)) * time.Second
					}
				}
			}
			w.lose, w.refuse, w.noUp, w.calm = r.Float64() < 0.2, r.Float64() < 0.02, r.Float64() < 0.02, r.Float64() > 0.02
			w.takes = time.Duration(r.IntN(60)) * time.Second // 0: it is lost on the way
			if r.Float64() < 0.03 {
				w.takes = time.Duration(r.IntN(400)) * time.Second
			}
			if r.Float64() < 0.0005 {
				w.extra = []monitor.Incident{{Rule: "two_masters", Text: "two", From: began.Add(w.now), Stop: true, Ceiling: search.Safety}}
			}
			if r.Float64() < 0.01 { // the controller was away
				w.now += time.Duration(r.IntN(90)) * time.Second
				w.result = nil
			}
			up := w.up
			check.look(w, w.step(), up)
		}
		for _, n := range check.starts {
			restarts += n
		}
		if check.over {
			gaveUp++
		}
		well += check.well
	}
	if restarts < 100 || gaveUp < 50 || well < 100 {
		t.Errorf("the runs are too much alike: %d restarts, %d gave up, %d times well", restarts, gaveUp, well)
	}
	t.Logf("%d restarts, %d runs gave up, %d times all was well again", restarts, gaveUp, well)
}

// limits checks a run from outside.
type limits struct {
	t      *testing.T
	seed   uint64
	out    string // the token of the order that has not ended
	seen   map[Target]time.Duration
	starts map[Target]int
	inCase map[Target]int
	rested time.Duration // the last restart
	over   bool
	well   int
}

func (l *limits) look(w *world, d Decision, up func() map[string]monitor.Members) {
	fail := func(format string, args ...any) {
		l.t.Helper()
		l.t.Fatalf("seed %d at %s: %s\norders %s", l.seed, w.now, fmt.Sprintf(format, args...), w.sent())
	}
	if l.over && (d.Order != nil || d.Find != nil || d.GiveUp == "") {
		fail("something happens after the end: %+v", d)
	}
	l.over = l.over || d.GiveUp != ""
	if len(w.extra) > 0 && !l.over {
		fail("it goes on after a danger")
	}
	if d.Find != nil && d.Find.Token != l.out {
		fail("it looks up an order that is not the last one")
	}
	if d.Find == nil {
		l.out = ""
	}
	if d.Order != nil {
		if l.out != "" {
			fail("two orders at once")
		}
		l.out = d.Order.Token
		l.order(w, *d.Order, up(), fail)
	}
	open := map[Target]bool{}
	for _, c := range w.state.Cases {
		open[c.Target] = true
		if _, ok := l.seen[c.Target]; !ok {
			l.seen[c.Target] = w.now
		}
	}
	if l.over {
		return
	}
	for target, at := range l.seen {
		if !open[target] {
			delete(l.seen, target)
			delete(l.inCase, target)
			l.well++
		} else if w.now-at >= caseLimit {
			fail("the case of %s has no end", target)
		}
	}
}

func (l *limits) order(w *world, o Order, up map[string]monitor.Members, fail func(string, ...any)) {
	for _, before := range w.orders[:len(w.orders)-1] {
		if before.Token == o.Token {
			fail("the token %s comes twice", o.Token)
		}
	}
	if m := up[o.Target.Service]; members[o.Target.Service] > 0 && m.Up != m.All-1 {
		fail("%s of %s while %d of %d answer", o.Document, o.Target, m.Up, m.All)
	}
	if o.Document != Restart {
		return
	}
	if l.starts[o.Target]++; l.starts[o.Target] > 2 {
		fail("%s was restarted %d times", o.Target, l.starts[o.Target])
	}
	if l.inCase[o.Target]++; l.inCase[o.Target] > 1 {
		fail("%s was restarted twice in one case", o.Target)
	}
	if l.rested > 0 && w.now-l.rested < rest {
		fail("no pause between two restarts")
	}
	l.rested = w.now
}
