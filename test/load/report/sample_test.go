package report

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/audit"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/budget"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/control"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/fleet"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/gate"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/monitor"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/phone"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/plan"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/stats"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/worker"
)

// SampleDir makes the test keep its invented run, to look at the charts:
//
//	LOAD_SAMPLE=/tmp/sample go test ./test/load/report -run TestSearchedRun
const SampleDir = "LOAD_SAMPLE"

var rowStart = time.Date(2027, 1, 2, 1, 0, 0, 0, time.UTC)

// rows are the 77 rows of the agreed plan.
func rows(t *testing.T) plan.Timeline {
	t.Helper()
	f, err := os.Open("testdata/rows.csv")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	table, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	phases := map[string]plan.Phase{
		"Checkpoint": plan.Reference, "Throughput": plan.Throughput, "Connections": plan.Connections, "Combined": plan.Combined, "Recovery": plan.Recovery,
	}
	var line plan.Timeline
	for _, x := range table[1:] {
		n := func(i int) int { v, _ := strconv.Atoi(x[i]); return v }
		sends, _ := strconv.ParseFloat(x[5], 64)
		s := plan.Stage{Name: "row_" + x[0], Row: n(0), Phase: phases[x[1]], Level: level(n(4), sends, n(6))}
		s.Level.GroupRooms = n(7)
		if s.Phase == "" {
			s.Phase = plan.Rising
		}
		if d := time.Duration(n(2)) * time.Second; x[3] == "ramp" {
			s.Ramp = d
		} else {
			s.Hold = d
		}
		line = append(line, s)
	}
	return line
}

func level(users int, sends float64, calls int) plan.Level {
	return plan.Level{Users: users, Senders: min(max(int(sends*5), 2), users), Sends: sends, PairCalls: calls}
}

// sample is an invented run. It fails early, as we expect it of the real one, and
// then looks for its three limits with a smaller crowd.
type sample struct {
	stages  []control.StageResult
	placed  []control.Placed
	windows []stats.Window
	lines   []control.Line
	reads   []monitor.Reading
	at      time.Duration
	before  plan.Level
	backlog float64 // messages
	random  *rand.Rand
	start   time.Time
	shape   fleet.Shape
	rest    map[string]float64
}

// play adds a stage. cut ends it early.
func (s *sample) play(name string, phase plan.Phase, row int, l plan.Level, ramp, hold, cut time.Duration, verdict, why string) int {
	st := plan.Stage{Name: name, Phase: phase, Row: row, Level: l, Ramp: ramp, Hold: hold}
	index := len(s.stages)
	long := st.Length()
	if cut > 0 {
		long = cut
	}
	s.placed = append(s.placed, control.Placed{Command: worker.Command{Index: index, Stage: st, Before: s.before, Start: s.start.Add(s.at)}, From: s.at.Seconds()})
	for t := time.Duration(0); t < long; t += stats.Width {
		want := st.At(s.before, t+stats.Width/2)
		s.window(name, want, st.At(s.before, t+stats.Width))
	}
	s.before = st.At(s.before, long)
	if cut == 0 {
		s.before = l
	}
	s.stages = append(s.stages, control.StageResult{Name: name, Index: index, Phase: phase, Row: row, Level: s.before, From: s.at.Seconds(), To: (s.at + long).Seconds(), Verdict: verdict, Why: why})
	s.at += long
	return index
}

// canTake is how many messages a second the invented backend can handle.
func canTake(stage string) float64 {
	if stage == "row_7" {
		return 1150 // many log in at the same time
	}
	return 2400
}

func (s *sample) window(name string, want, end plan.Level) {
	i := len(s.windows)
	noise := func() float64 { return 1 + 0.03*s.random.NormFloat64() }
	width, most := stats.Width.Seconds(), canTake(name)
	due := want.Sends * width
	in := due * min(noise(), 1)
	done := min(in+s.backlog, most*width)
	s.backlog += in - done
	wait := s.backlog / most // seconds
	busy := min(want.Sends/most, 0.96)
	middle := 14 / (1 - 0.75*busy) // milliseconds

	w := stats.Window{Index: i, Counts: map[string]int64{}, Times: map[string]stats.Dist{}, Gauges: map[string]int64{"online": int64(end.Users), "senders": int64(end.Senders), "unsent": int64(s.backlog)}}
	spread := func(name string, middle, wide, wait float64) {
		var h stats.Histogram
		for range 40 {
			h.Add(int64(1000 * (middle*math.Exp(wide*s.random.NormFloat64()) + 1000*wait*(0.6+0.4*s.random.Float64()))))
		}
		w.Times[name] = h.Dist()
	}
	spread(phone.Tick, middle, 0.55, wait)
	spread(phone.Direct, 1.8*middle, 0.5, wait)
	spread(phone.TwoTicks, 2.6*middle, 0.5, wait)
	spread(phone.PairShown, 1.6*middle, 0.4, wait)
	each := 1.0
	if want.Users > 50 {
		spread(phone.InGroup, 2.2*middle, 0.5, wait)
		each = 4.14
	}
	late := 0.0
	if wait > 1 {
		late = min(wait/10, 0.8)
	}
	for name, n := range map[string]float64{phone.Due: due, phone.Sent: in, phone.FirstTry: done * (1 - late), phone.Confirmed: done, phone.Copies: done * each, phone.Retried: in * late, phone.Refused: 0, phone.Lost: float64(want.Users) * 1e-6} {
		w.Counts[name] = int64(math.Round(n))
	}
	pairs := fleet.Cohorts(want.PairCalls, 0, true, true)
	pairs[fleet.PairAudio] = 1
	for _, kind := range fleet.AllCohorts {
		n := pairs[kind]
		if n == 0 {
			continue
		}
		w.Counts["call_active_ms_"+string(kind)] = int64(n) * stats.Width.Milliseconds()
		w.Counts["call_ok_"+string(kind)] = int64(n+9) / 10
		spread("call_setup_"+string(kind), 380*(1+0.6*busy+wait/20), 0.3, 0)
		spread("loss_"+string(kind), 0.2*(1+busy+wait/50), 0.6, 0)
		spread("jitter_"+string(kind), 4*(1+busy), 0.4, 0)
	}
	if due > 0 {
		s.day(&w, want.Users, due, done, each, spread, middle, wait)
	}
	s.windows = append(s.windows, w)

	q := func(name string, q float64) stats.Number { return stats.Number(w.Times[name].Millis(q)) }
	missed, _ := gate.Missed([]stats.Window{w})
	s.lines = append(s.lines, control.Line{
		Elapsed: float64(i+1) * width, Stage: name, Users: int64(end.Users), WantUsers: end.Users, Senders: int64(end.Senders), WantSenders: end.Senders,
		SendRPS: in / width, WantRPS: want.Sends, AckRPS: done / width, CopiesRPS: done * each / width,
		AudioCalls: math.Round(0.8*float64(want.PairCalls)) + 1, VideoCalls: math.Round(0.2 * float64(want.PairCalls)), WantCalls: want.PairCalls,
		AckP50: q(phone.Tick, .5), AckP95: q(phone.Tick, .95), AckP99: q(phone.Tick, .99), DirectP50: q(phone.Direct, .5), DirectP95: q(phone.Direct, .95), DirectP99: q(phone.Direct, .99),
		GroupP50: q(phone.InGroup, .5), GroupP95: q(phone.InGroup, .95), GroupP99: q(phone.InGroup, .99), PairP99: q(phone.PairShown, .99), FailurePct: 100 * missed, Unsent: int64(s.backlog),
	})

	values := map[string]map[string]monitor.Value{}
	set := func(signal, labels string, v float64) {
		if values[signal] == nil {
			values[signal] = map[string]monitor.Value{}
		}
		values[signal][labels] = monitor.Value(v)
	}
	rate, users := done/width, float64(end.Users)
	set("cassandra_requests", `{scope="CASWrite"}`, 1.05*rate*noise())
	set("cassandra_requests", `{scope="Write"}`, 6.4*rate*noise())
	set("cassandra_requests", `{scope="Read"}`, 2.2*rate*noise())
	set("chat_tasks_waiting", `{}`, 40*noise()+4*s.backlog)
	set("chat_oldest_task", `{}`, 0.2*noise()+1.5*wait)
	set("kafka_oldest", `{topic="chat.fanout"}`, 0.1+wait)
	set("conn_open", `{}`, users)
	set("conn_open_most", `{}`, users/12*1.04)
	set("service_memory", `{service="connection"}`, 9e7+users/12*34e3*noise())
	set("service_memory", `{service="chat"}`, 6e8+2e5*rate)
	set("service_cpu", `{service="connection"}`, 0.2+rate*3e-3+users*4e-5)
	set("service_cpu", `{service="chat"}`, 0.3+rate*9e-3)
	for h := range 4 {
		set("host_cpu", fmt.Sprintf(`{cluster="app",host="app-%d"}`, h+1), min((0.04+0.24*busy+users*8e-7)*noise(), 1))
		set("host_cpu", fmt.Sprintf(`{cluster="cassandra",host="cassandra-%d"}`, h+1), min((0.05+0.88*busy)*noise(), 1))
		set("host_memory", fmt.Sprintf(`{cluster="app",host="app-%d"}`, h+1), 0.21+users*2.4e-6)
		set("host_memory", fmt.Sprintf(`{cluster="cassandra",host="cassandra-%d"}`, h+1), 0.62)
	}
	s.reads = append(s.reads, monitor.Reading{Time: s.start.Add(time.Duration(i+1) * stats.Width), Values: values})
}

func many[T any](t *testing.T, path string, list []T) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	b := bufio.NewWriter(f)
	for _, v := range list {
		if err := json.NewEncoder(b).Encode(v); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func searchedRun(t *testing.T, dir string) (run, watched string) {
	t.Helper()
	run, watched = filepath.Join(dir, "run"), filepath.Join(dir, "monitor")
	for _, d := range []string{run, watched} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	line := rows(t)
	s := &sample{random: rand.New(rand.NewPCG(1, 2)), start: rowStart, before: line[0].Level, shape: fleet.ShapeFor(line, 1, 15, 3)}
	const m = time.Minute
	for i := range 6 {
		s.play(line[i].Name, plan.Rising, i+1, line[i].Level, line[i].Ramp, line[i].Hold, 0, control.Met, "")
	}
	slow := "single tick p99 is 1,900 ms, want at most 250"
	firstFail := s.play("row_7", plan.Rising, 7, line[6].Level, 5*m, 0, 4*m+30*time.Second, control.Missed, "35% of the messages were not confirmed on the first try")
	failed := s.stages[firstFail].Level
	fine := func(name string, p plan.Phase, l plan.Level, ramp, hold time.Duration) int {
		return s.play(name, p, 0, l, ramp, hold, 0, control.Met, "")
	}
	bad := func(name string, p plan.Phase, l plan.Level, ramp, hold time.Duration, why string) int {
		return s.play(name, p, 0, l, ramp, hold, 0, control.Missed, why)
	}
	watch := func(name string, p plan.Phase, l plan.Level, hold time.Duration) int {
		return s.play(name, p, 0, l, 0, hold, 0, control.Watched, "")
	}
	small, ref := line[5].Level, level(34_000, 1360, 170)
	fine("settle_1", plan.Rising, small, 0, 4*m)
	try := fine("between_1", plan.Rising, ref, 2*m, 4*m)
	hold := fine("reference", plan.Reference, ref, 0, 20*m)
	at := func(rate float64) plan.Level { l := ref; l.Sends = rate; l.Senders = int(rate * 5); return l }
	burst := watch("throughput_3400_burst", plan.Throughput, at(3400), m)
	after := fine("throughput_1360_recover", plan.Throughput, ref, 0, 4*m)
	fine("throughput_2040_ramp", plan.Throughput, at(2040), m, 0)
	fine("throughput_2040", plan.Throughput, at(2040), 0, 4*m)
	fine("throughput_2720_ramp", plan.Throughput, at(2720), m, 0)
	tooMuch := bad("throughput_2720", plan.Throughput, at(2720), 0, 4*m, slow)
	fine("throughput_2040_settle", plan.Throughput, at(2040), 0, 3*m)
	fine("throughput_2040_again", plan.Throughput, at(2040), 0, 4*m)
	for rate := 2108.0; rate < 2400; rate += 68 {
		fine(plan.StageName(plan.Throughput, at(rate), "_ramp"), plan.Throughput, at(rate), m, 0)
		fine(plan.StageName(plan.Throughput, at(rate), ""), plan.Throughput, at(rate), 0, 4*m)
	}
	fine("throughput_2448_ramp", plan.Throughput, at(2448), m, 0)
	again := bad("throughput_2448", plan.Throughput, at(2448), 0, 4*m, "single tick p99 is 1,100 ms, want at most 250")
	fine("throughput_2312_settle", plan.Throughput, at(2312), 0, 3*m)
	fine("throughput_2380_up", plan.Throughput, at(2380), m, 0)
	confirm := fine("throughput_2380_confirm", plan.Throughput, at(2380), 0, 20*m)
	fine("throughput_1360_back", plan.Throughput, ref, 2*m, 3*m)
	crowd := func(users int) plan.Level { l := ref; l.Active, l.Users = ref.Users, users; return l }
	first := fine("connections_51000", plan.Connections, crowd(51_000), 2*m, 4*m)
	second := fine("connections_76500", plan.Connections, crowd(76_500), 2*m, 4*m)
	most := fine("connections_114000", plan.Connections, crowd(114_000), 2*m, 4*m)
	mostHeld := fine("connections_114000_confirm", plan.Connections, crowd(114_000), 0, 8*m)
	fine("connections_34000_back", plan.Connections, ref, 2*m, 0)
	fine("combined_37400", plan.Combined, level(37_400, 1700, 187), 2*m, 3*m)
	bothBad := bad("combined_40800", plan.Combined, level(40_800, 2900, 204), 2*m, 3*m, "single tick p99 is 1,400 ms, want at most 250")
	fine("combined_37400_settle", plan.Combined, level(37_400, 1700, 187), 0, 4*m)
	fine("combined_37740", plan.Combined, level(37_740, 1820, 189), 2*m, 3*m)
	both := fine("combined_38080", plan.Combined, level(38_080, 1940, 190), 2*m, 3*m)
	bothHeld := s.play("combined_38080_confirm", plan.Combined, 0, level(38_080, 1940, 190), 0, 15*m, 6*m, control.Met, "")
	s.play("row_75", plan.Recovery, 75, level(6_800, 272, 34), 6*m, 0, 0, control.Met, "")
	s.play("row_76", plan.Recovery, 76, line[75].Level, 2*m, 0, 0, control.Met, "")
	s.play("row_77", plan.Recovery, 77, line[76].Level, 0, 2*m, 0, control.Met, "")

	skipped := func(from, to int, why string) (list []search.Skip) {
		for _, x := range line[from-1 : to] {
			list = append(list, search.Skip{Row: x.Row, Level: x.Level, Why: why})
		}
		return list
	}
	point := func(health search.Health, why string, seconds float64, stages ...int) *search.Point {
		return &search.Point{Level: s.stages[stages[0]].Level, Stages: stages, Seconds: seconds, Health: health, Why: why}
	}
	const smaller = "the crowd is smaller than planned"
	axes := []search.Axis{
		{Phase: plan.Rising, Best: point(search.Healthy, "", 240, try), Failed: point(search.Missed, s.stages[firstFail].Why, 0, firstFail), Ceiling: search.Goal, Skipped: skipped(8, 26, "a load below this one was not healthy")},
		{Phase: plan.Reference, Label: "a smaller crowd: 34,000 users", Best: point(search.Healthy, "", 1200, hold), Held: point(search.Healthy, "", 1200, hold), Failed: point(search.Missed, s.stages[firstFail].Why, 0, firstFail), Ceiling: search.Goal, Skipped: skipped(27, 28, smaller)},
		{Phase: plan.Throughput, Fixed: ref, Label: "a smaller crowd", Best: point(search.Healthy, "", 1200, confirm), Held: point(search.Healthy, "", 1200, confirm), Burst: point(search.Missed, "slow, but healthy again after it", 60, burst, after), Step: plan.Level{Sends: 68}, Coarse: point(search.Missed, slow, 240, tooMuch), Failed: point(search.Missed, s.stages[again].Why, 240, again), Ceiling: search.Goal, Skipped: skipped(29, 52, smaller)},
		{Phase: plan.Connections, Fixed: ref, Label: "a smaller crowd", Best: point(search.Healthy, "", 720, most, mostHeld), Held: point(search.Healthy, "", 720, most, mostHeld), Ceiling: search.Setting,
			Skipped: append(skipped(53, 64, smaller), search.Skip{Level: crowd(171_000), Why: "the Connection servers take no more than 120,000 connections"})},
		{Phase: plan.Combined, Best: point(search.Healthy, "", 540, both, bothHeld), Step: plan.Level{Users: 340, Sends: 120}, Coarse: point(search.Missed, s.stages[bothBad].Why, 180, bothBad), Failed: point(search.Missed, s.stages[bothBad].Why, 180, bothBad), Ceiling: search.Clock, Skipped: skipped(65, 74, smaller)},
	}
	found := &audit.Report{Verdict: audit.Pass, Stages: map[int]*audit.Stage{}}
	for i, x := range s.stages {
		var n audit.Stage
		for _, w := range within(s.windows, x.From, x.To) {
			n.Planned += w.Counts[phone.Due]
			n.Confirmed += w.Counts[phone.Confirmed]
		}
		found.Stages[i] = &n
		found.Planned += n.Planned
		found.Confirmed += n.Confirmed
	}
	found.Expected = found.Confirmed * 46 / 10
	found.Arrived = found.Expected
	found.Families = dayFamilies(s.windows)
	end := s.at.Seconds()
	var agents []site.Agent
	for _, x := range []struct {
		cluster string
		n       int
	}{{"app", 12}, {"cassandra", 12}, {"kafka", 3}, {"media", 2}} {
		for i := range x.n {
			agents = append(agents, site.Agent{Cluster: x.cluster, Host: fmt.Sprintf("%s-%d", x.cluster, i+1)})
		}
	}
	write(t, run, control.ManifestFile, control.Manifest{RunID: "INVENTED", Profile: "axes250", Start: s.start, Timeline: line, Shape: s.shape, Limits: gate.Goals, Agents: agents})
	write(t, run, control.ResultFile, control.Result{RunID: "INVENTED", Verdict: audit.Fail, Why: []string{"invented numbers, made by a test"}, Stages: s.stages, Axes: axes, Audit: found, Seconds: end, Broke: &s.stages[firstFail]})
	write(t, run, control.PricesFile, budget.Prices{
		Currency: "USD", Taken: s.start.AddDate(0, 0, -1), Began: s.start.Add(-45 * m), Hourly: 14, Once: 5, PerMillionMessages: 0.2, PerMillionCopies: 0.1, PerGBFiles: 0.01, After: time.Hour,
		Approval: budget.Approval{Soft: 100, Most: 160, Nominal: 21_600, Longest: 28_800, Cleanup: 3600, CleanupCost: 10},
	})
	write(t, run, control.WorkloadFile, sampleDay)
	many(t, filepath.Join(run, control.RepairsFile), sampleRepairs(s.start, s.stages[first].To-30, s.stages[second].To-20))
	write(t, watched, monitor.SummaryFile, monitor.Summary{From: s.start.Add(-m), To: s.start.Add(s.at + m)})
	many(t, filepath.Join(run, control.WindowsFile), s.windows)
	many(t, filepath.Join(run, control.RunFile), s.lines)
	many(t, filepath.Join(run, control.StagesFile), s.placed)
	many(t, filepath.Join(run, control.DecisionsFile), []control.Decision{
		{Elapsed: 0, What: "stage row_1", Why: "from 0s: 2 users"}, {Elapsed: 60, What: "row_1: met"},
		{Elapsed: s.stages[firstFail].To, What: "back to the last healthy load", Why: fmt.Sprintf("%d users were too many", failed.Users)},
		{Elapsed: s.stages[hold].From, What: "a smaller reference", Why: "250,000 users cannot be reached"},
	})
	many(t, filepath.Join(watched, monitor.ReadingsFile), s.reads)
	return run, watched
}
