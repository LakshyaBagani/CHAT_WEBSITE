package report

import (
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/repair"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/talk"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

// sampleDay is the mix of the invented run.
var sampleDay = talk.Daily(7)

// day adds what people wrote and did to a window with so many original messages.
func (s *sample) day(w *stats.Window, users int, due, done, each float64, spread func(name string, middle, wide, wait float64), middle, wait float64) {
	put := func(name string, n float64) { // over many windows the rest of a number is not lost
		if s.rest == nil {
			s.rest = map[string]float64{}
		}
		n += s.rest[name]
		s.rest[name] = n - math.Floor(n)
		w.Counts[name] = int64(n)
	}
	family := func(f talk.Family, n, slower float64) {
		put(dueOf+f.String(), n)
		put(confirmedOf+f.String(), n*done/due)
		put(copiesOfOne+f.String(), n*done/due*each)
		if n > 0.05 {
			spread(tickOf+f.String(), slower*middle, 0.55, wait)
		}
	}
	files := min(5*float64(users)/100_000*stats.Width.Seconds(), 0.2*due)
	off := map[talk.Family]float64{talk.Photo: 1.03, talk.Video: 0.96, talk.Voice: 0.9, talk.Document: 1.1}
	sum := 0.0
	for _, k := range sampleDay.Files {
		n := files * k.Share
		if x := off[k.Family]; x > 0 {
			n *= x
		}
		sum += n
		family(k.Family, n, 1.1)
	}
	texts := due - sum
	family(talk.Text, texts, 1)
	for i, c := range sampleDay.Texts {
		put(phone.TextsDue+c.Name, texts*c.Share*[]float64{1.01, 0.99, 1, 1.02, 0.9}[i])
	}
	put(phone.RepliesSent, due*0.078)
	put(phone.ForwardsSent, due*0.0195)
	put(phone.ReplyMissed, due*0.002)
	put(phone.ForwardMissed, due*0.0005)
	actions := 0.0
	for f, share := range map[talk.Family]float64{talk.React: 0.039, talk.Rereact: 0.0049, talk.Unreact: 0.0047, talk.Edit: 0.0049, talk.Delete: 0.0024} {
		family(f, due*share, 1.3)
		actions += due * share
	}
	put(phone.ActionMissed, due*0.0004)
	put(phone.ActionsRefused, due*0.0001)
	put(phone.ActionsRetried, 0)
	put(phone.Reads, due*each*0.9)
	put(phone.ReadMissed, 0)
	put("actions_due", actions)
	put("actions_confirmed", actions*done/due)
	uploads := sum * 0.9
	put(filesDue, uploads)
	put(filesSent, 0.985*uploads)
	put(filesLate, 0.013*uploads)
	put(filesFailed, 0.002*uploads)
	put(bytesUp, 1.1e6*uploads)
	put(bytesDown, 2.2e6*uploads)
	put(filesOpened, 0.2*uploads)
	put(filesBroken, 0)
	put(phone.CopiesDue, due*each*1.1)
	put(phone.AwayDue, due*each*1.1*0.094)
}

func dayFamilies(windows []stats.Window) map[string]*audit.Family {
	found := map[string]*audit.Family{}
	for _, f := range talk.Families()[1:] {
		x := &audit.Family{}
		for _, w := range windows {
			x.Planned += w.Counts[dueOf+f.String()]
			x.Confirmed += w.Counts[confirmedOf+f.String()]
			x.Copies += w.Counts[copiesOfOne+f.String()]
		}
		x.Bytes = 60 * x.Confirmed
		if f == talk.Text {
			x.Bytes = 420 * x.Confirmed
		}
		found[f.String()] = x
	}
	return found
}

// sampleRepairs are two cases: a program that was started again by a fake, and a
// server that came back by itself.
func sampleRepairs(start time.Time, first, second float64) []repairEvent {
	chat, kafka := repair.Target{Host: "app-3", Service: "chat"}, repair.Target{Host: "kafka-2", Service: "kafka"}
	case1 := &repair.Case{Kind: repair.Stopped, Target: chat, Why: "a program has ended", Since: time.Duration(first * float64(time.Second))}
	case2 := &repair.Case{Kind: repair.Member, Target: kafka, Why: "2 of 3 servers answer", Since: time.Duration(second * float64(time.Second))}
	look, again := &repair.Order{Token: "sample-diagnose-1", Document: repair.Diagnose, Target: chat}, &repair.Order{Token: "sample-restart-1", Document: repair.Restart, Target: chat}
	done := func(token string) *repair.Result { return &repair.Result{Token: token, Status: repair.Done} }
	var list []repairEvent
	add := func(at float64, what, why string, c *repair.Case, o *repair.Order, r *repair.Result) {
		list = append(list, repairEvent{repair.Event{Time: start.Add(time.Duration(at * float64(time.Second))), Elapsed: at, What: what, Why: why, Case: c, Order: o, Result: r}, "fake"})
	}
	add(first+10, "something is wrong", "chat on app-3 has ended", case1, nil, nil)
	add(first+70, "an order is sent: diagnose", "it did not come back by itself", case1, look, nil)
	add(first+80, "the order is done", "", nil, look, done(look.Token))
	add(first+90, "an order is sent: restart", "the same container with the same settings", case1, again, nil)
	add(first+120, "the order is done", "", nil, again, done(again.Token))
	add(first+260, "the load may grow again", "", nil, nil, nil)
	add(second+10, "something is wrong", "kafka on kafka-2 does not answer", case2, nil, nil)
	add(second+190, "well again", "it came back by itself", case2, nil, nil)
	return list
}

func TestRepairs(t *testing.T) {
	r := &Report{repaired: sampleRepairs(rowStart, 100, 900)}
	all := r.broken()
	if len(all) != 2 || len(all[0].orders) != 2 || all[0].orders[1].after != 30 || all[0].well != 360 || len(all[1].orders) != 0 || all[1].well != 1090 {
		t.Fatalf("%+v", all)
	}
	for operator, want := range map[string]string{"ssm": "over AWS Systems Manager", "command": "no test of AWS", "fake": "no test of AWS", "": "no test of AWS"} {
		for i := range r.repaired {
			r.repaired[i].Operator = operator
		}
		if got := r.operator(); !strings.Contains(got, want) {
			t.Errorf("%q: %s", operator, got)
		}
	}
	r.repaired = append(r.repaired[:5:5], repairEvent{Event: repair.Event{Elapsed: 700, What: "the repairs have given up", Why: "ten minutes are over"}})
	if all = r.broken(); len(all) != 1 || all[0].lost != "ten minutes are over" || !strings.Contains(r.wentOn(all[0]), "no more growth") {
		t.Errorf("%+v", all[0])
	}
}

func TestPublic(t *testing.T) {
	for text, want := range map[string]string{
		"10.0.1.23:7070 does not answer":                 "[hidden] does not answer",
		"i-0abc12345def67890 in 123456789012":            "[hidden] in [hidden]",
		"chat.abc.ap-south-1.rds.amazonaws.com is away":  "[hidden] is away",
		"somebody@example.com":                           "[hidden]",
		"ip-10-0-1-23":                                   "[hidden]",
		"chat on app-3, 1,234,567 copies, 99.9%, v1.2.3": "chat on app-3, 1,234,567 copies, 99.9%, v1.2.3",
	} {
		if got := public(text); got != want {
			t.Errorf("%q became %q", text, got)
		}
	}
}

// A long hold that failed, or a run without an audit, must not look confirmed.
func TestConfirmed(t *testing.T) {
	all := t.TempDir()
	run, _ := searchedRun(t, all)
	made, err := Make(run, "")
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		change func(r *Report)
		want   string // "" is confirmed
	}{
		"as it was":             {func(*Report) {}, ""},
		"no audit":              {func(r *Report) { r.Result.Audit = nil }, "there is no audit"},
		"copies are missing":    {func(r *Report) { r.Result.Audit.Stages[r.axis(plan.Throughput).Best.Stages[0]].Missing = 1 }, "the audit found 1 missing"},
		"the tool was at fault": {func(r *Report) { r.Result.Verdict = audit.Invalid }, "INVALID"},
		"the hold failed": {func(r *Report) {
			i := r.axis(plan.Throughput).Best.Stages[0]
			r.Result.Stages[i].Verdict, r.Result.Stages[i].Why = control.Missed, "too slow"
		}, "missed after 20 min: too slow"},
		"it was never held": {func(r *Report) {
			a := r.axis(plan.Throughput)
			r.Result.Stages[a.Best.Stages[0]].Phase, a.Best.Seconds = "", 240
		}, "it was not held for longer"},
	} {
		t.Run(name, func(t *testing.T) {
			one := *made
			r := &one
			r.Result = control.Result{} // or all cases would share its parts
			if err := read(filepath.Join(run, control.ResultFile), &r.Result); err != nil {
				t.Fatal(err)
			}
			c.change(r)
			if _, missing := r.confirmed(r.axis(plan.Throughput)); (missing == "") != (c.want == "") || !strings.Contains(missing, c.want) {
				t.Errorf("got %q, want %q", missing, c.want)
			}
		})
	}
}

func TestSteps(t *testing.T) {
	at := func(rate float64) plan.Level { return level(100, rate, 0) }
	r := &Report{Result: control.Result{Axes: []search.Axis{{Phase: plan.Throughput, Fixed: at(10), Step: plan.Level{Sends: 1}, Coarse: &search.Point{Level: at(20), Stages: []int{4}}}}}, placed: map[int]control.Placed{}}
	var want []step
	for i, x := range []struct {
		name    string
		rate    float64
		verdict string
		want    step
	}{
		{"throughput_30_burst", 30, control.Watched, burstStep},
		{"throughput_10_recover", 10, control.Missed, afterBurst},
		{"throughput_10_recover_2", 10, control.Met, afterBurst},
		{"throughput_5_ease", 5, control.Met, easyStep},
		{"throughput_20", 20, control.Missed, firstFailure},
		{"throughput_10_settle", 10, control.Met, goingBack},
		{"throughput_10_again", 10, control.Met, goingBack},
		{"throughput_11_ramp", 11, control.Missed, wayUp},
		{"throughput_11", 11, control.Met, smallStep},
		{"throughput_11_repair", 11, control.Missed, repairStep},
		{"throughput_12", 12, control.Useless, notValid},
		{"throughput_12_ramp", 12, control.Missed, nextFailure},
		{"throughput_12", 12, control.Missed, nextFailure},
		{"throughput_11_settle", 11, control.Met, goingBack},
		{"throughput_11_confirm", 11, control.Met, longHold},
	} {
		r.Result.Stages = append(r.Result.Stages, control.StageResult{Index: i, Name: x.name, Phase: plan.Throughput, Level: at(x.rate), Verdict: x.verdict})
		stage := plan.Stage{Name: x.name, Hold: time.Minute}
		if plan.Named(x.name, "_ramp") {
			stage.Ramp, stage.Hold = stage.Hold, 0
		}
		r.placed[i] = control.Placed{Command: worker.Command{Index: i, Stage: stage}}
		want = append(want, x.want)
	}
	names := r.steps(plan.Throughput)
	for i, w := range want {
		if names[i] != w {
			t.Errorf("%s is %q, want %q", r.Result.Stages[i].Name, names[i], w)
		}
	}
}

// The way up to a load that was healthy stays in the report as it was: missed.
func TestTheWayUpToAHealthyLoad(t *testing.T) {
	stage := func(i int, name string, verdict string, s plan.Stage) (control.StageResult, control.Placed) {
		s.Name, s.Phase = name, plan.Rising
		return control.StageResult{Index: i, Name: name, Phase: plan.Rising, Level: level(200, 8, 0), Verdict: verdict, Why: "media that arrives is 83.87%"}, control.Placed{Command: worker.Command{Index: i, Stage: s}}
	}
	up, a := stage(0, "waves_200_ramp", control.Missed, plan.Stage{Ramp: time.Minute})
	hold, b := stage(1, "waves_200", control.Met, plan.Stage{Hold: time.Minute})
	r := &Report{Result: control.Result{Axes: []search.Axis{{Phase: plan.Rising}}, Stages: []control.StageResult{up, hold}}, Rows: make([]Row, 2), placed: map[int]control.Placed{0: a, 1: b}}
	if names := r.steps(plan.Rising); names[0] != wayUp || names[1] != plannedStep {
		t.Errorf("%v", names)
	}
	var text strings.Builder
	r.wayTable(func(format string, args ...any) { fmt.Fprintf(&text, format+"\n", args...) }, plan.Rising)
	if want := string(wayUp) + " | 200 users"; !strings.Contains(text.String(), want) || !strings.Contains(text.String(), "missed") {
		t.Errorf("the table does not show it:\n%s", text.String())
	}
}
