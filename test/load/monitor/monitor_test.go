package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/agent"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/search"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

const token access.Token = "a-secret-for-the-tests"

func series(host string, v float64) prom.Series {
	return prom.Series{Labels: prom.Labels{"host": host, "job": "agents", "instance": host + ":7071"}, Point: prom.Point{Value: v}}
}

func TestRulesNeedTheirTime(t *testing.T) {
	r := Rule{Name: "app_cpu", Text: "too busy", For: 20 * time.Second, Stop: true}
	start := time.Now()
	at := func(s int) time.Time { return start.Add(time.Duration(s) * time.Second) }
	j := newJudge()
	look := func(s int, bad ...prom.Series) (began, ended int) {
		t.Helper()
		b, e := j.look(at(s), r, bad)
		return len(b), len(e)
	}
	if b, e := look(0, series("app-1", 0.91)); b+e != 0 {
		t.Error("too early")
	}
	if b, e := look(10); b+e != 0 { // it was good in between
		t.Error("an incident without its time")
	}
	look(20, series("app-1", 0.91))
	look(30, series("app-1", 0.99), series("app-2", 0.92))
	if b, _ := look(40, series("app-1", 0.95), series("app-2", 0.92)); b != 1 {
		t.Errorf("%d incidents began", b)
	}
	open := j.open()
	if len(open) != 1 || !open[0].Stop || open[0].Peak != 0.99 || !open[0].From.Equal(at(20)) || open[0].Labels["host"] != "app-1" || len(open[0].Labels) != 1 {
		t.Errorf("open: %+v", open)
	}
	other := Rule{Name: "app"} // its name is the beginning of the other one
	if _, e := j.look(at(45), other, nil); len(e) != 0 {
		t.Error("another rule has ended the incident")
	}
	_, ended := j.look(at(50), r, []prom.Series{series("app-2", math.NaN())})
	if len(ended) != 1 || !ended[0].To.Equal(at(50)) || len(j.open()) != 0 {
		t.Errorf("ended: %+v", ended)
	}
}

func TestNamesOfSignalsAndRules(t *testing.T) {
	seen := map[string]bool{}
	for _, s := range Signals {
		if seen[s.Name] || strings.Trim(s.Name, "abcdefghijklmnopqrstuvwxyz0123456789_") != "" || strings.Count(s.Expr, "(") != strings.Count(s.Expr, ")") {
			t.Errorf("signal %s: %s", s.Name, s.Expr)
		}
		seen[s.Name] = true
	}
	stops := 0
	for _, r := range Rules {
		if seen["rule "+r.Name] || r.Text == "" || strings.Count(r.Expr, "(") != strings.Count(r.Expr, ")") {
			t.Errorf("rule %s: %s", r.Name, r.Expr)
		}
		seen["rule "+r.Name] = true
		if r.Stop {
			stops++
		}
		if r.Stop != (r.Ceiling == search.Safety || r.Ceiling == search.Down || r.Ceiling == search.Goal) {
			t.Errorf("rule %s: stops a run is %v, but its ceiling is %q", r.Name, r.Stop, r.Ceiling)
		}
	}
	if stops != 10 { // with bookkeeper_disk
		t.Errorf("%d rules stop the run", stops)
	}
}

// backend is a Prometheus and an agent.
type backend struct {
	mu     sync.Mutex
	down   bool
	values map[string]string // expression to result
	lines  []logs.Entry
}

func (b *backend) set(f func()) { b.mu.Lock(); defer b.mu.Unlock(); f() }

func (b *backend) query(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.down {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	expr := r.FormValue("query")
	if strings.Contains(expr, "wrong(") {
		_, _ = io.WriteString(w, `{"status":"error","errorType":"bad_data","error":"parse error"}`)
		return
	}
	_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[%s]}}`, b.values[expr])
}

func (b *backend) log(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	from, err := agent.ParsePlace(r.FormValue("from"))
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	w.Header().Set(agent.NextHeader, agent.Place{File: 1, Byte: int64(len(b.lines))}.String())
	w.Header().Set(agent.NowHeader, time.Now().Add(200*time.Millisecond).Format(time.RFC3339Nano))
	for _, e := range b.lines[from.Byte:] {
		_ = json.NewEncoder(w).Encode(e)
	}
}

func newMonitor(t *testing.T, b *backend, dir string) *Monitor {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/query", b.query)
	mux.Handle("/v1/logs", token.Guard(http.HandlerFunc(b.log)))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	m, err := New(Options{
		Site:  &site.Site{Prometheus: server.URL, Agents: []site.Agent{{Host: "app-1", Cluster: "app", URL: server.URL}}},
		Token: token, Dir: dir, Log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func rule(name string) Rule {
	for _, r := range Rules {
		if r.Name == name {
			return r
		}
	}
	panic(name)
}

func TestMonitor(t *testing.T) {
	dir := t.TempDir()
	at := time.Date(2026, 12, 26, 1, 0, 0, 0, time.UTC)
	b := &backend{values: map[string]string{
		backlog:         `{"metric":{},"value":[1,"3"]}`,
		Signals[0].Expr: `{"metric":{"host":"app-1"},"value":[1,"0.25"]}`,
	}}
	for i := range 3 {
		b.lines = append(b.lines, logs.Entry{Time: at.Add(time.Duration(i) * time.Second), Service: "chat", Level: logs.Error, Text: fmt.Sprintf(`{"level":"ERROR","msg":"append failed","err":"timeout after %d ms"}`, i)})
	}
	b.lines = append(b.lines, logs.Entry{Time: at, Service: "chat", Level: logs.Info, Text: "fine"})
	m := newMonitor(t, b, dir)
	if err := m.Check(t.Context()); err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(m.Handler())
	defer front.Close()
	client := NewClient(front.URL, token)
	if why, err := client.Ready(t.Context()); why != "" || err == nil {
		t.Errorf("all is well before the first look: %q, %v", why, err)
	}

	m.look(t.Context(), time.Now())
	if left, err := client.Backlog(t.Context()); err != nil || left != 3 {
		t.Errorf("backlog %v, %v", left, err)
	}
	if why, err := client.Alarm(t.Context()); why != "" || err != nil {
		t.Errorf("alarm %q, %v", why, err)
	}
	b.set(func() { b.values[rule("silent").Expr] = `{"metric":{"host":"app-2"},"value":[1,"0"]}` })
	m.look(t.Context(), time.Now()) // must go on for a minute
	if why, err := client.Alarm(t.Context()); why != "" || err != nil {
		t.Errorf("alarm %q, %v", why, err)
	}
	if why, err := client.Ready(t.Context()); !strings.Contains(why, `does not answer {host="app-2"}`) || err != nil {
		t.Errorf("a run could begin although %q, %v", why, err)
	}
	b.set(func() {
		delete(b.values, rule("silent").Expr)
		b.values[rule("disk").Expr] = `{"metric":{"host":"app-1","path":"/"},"value":[1,"0.95"]}`
	})
	m.look(t.Context(), time.Now())
	if why, err := client.Alarm(t.Context()); !strings.Contains(why, `a disk is 90% full {host="app-1",path="/"}`) || err != nil {
		t.Errorf("alarm %q, %v", why, err)
	}
	b.set(func() { delete(b.values, rule("disk").Expr); b.down = true })
	m.look(t.Context(), time.Now())
	if why, err := client.Alarm(t.Context()); why == "" || err != nil {
		t.Errorf("one failed look has changed the state: %q, %v", why, err)
	}
	m.good = time.Now().Add(-2 * blindAfter)
	if _, err := client.Alarm(t.Context()); err == nil {
		t.Error("nobody notices that Prometheus is gone")
	}
	b.set(func() { b.down = false })
	m.look(t.Context(), time.Now())
	if why, err := client.Alarm(t.Context()); why != "" || err != nil {
		t.Errorf("alarm %q, %v", why, err)
	}
	if _, err := NewClient(front.URL, "another-wrong-token").State(t.Context()); err == nil {
		t.Error("the state is open for everybody")
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel() // only the last fetch is left
	if err := m.Run(ctx); err != nil {
		t.Fatal(err)
	}
	var s Summary
	raw, err := os.ReadFile(filepath.Join(dir, SummaryFile))
	if err != nil || json.Unmarshal(raw, &s) != nil {
		t.Fatal(err)
	}
	if len(s.Problems) != 1 || s.Problems[0].Count != 3 || s.Problems[0].Hosts[0] != "app-1" || !s.Problems[0].Last.Equal(at.Add(2*time.Second)) || s.Lines["chat"][logs.Info] != 1 {
		t.Errorf("problems: %+v, lines: %v", s.Problems, s.Lines)
	}
	if len(s.Incidents) != 1 || s.Incidents[0].Rule != "disk" || s.Incidents[0].To.IsZero() {
		t.Errorf("incidents: %+v", s.Incidents)
	}
	if len(s.NoValues) != len(Signals)-1 || s.Clocks["app-1"] < 150 {
		t.Errorf("%d signals without values, clocks %v", len(s.NoValues), s.Clocks)
	}

	// The next start goes on after the last line.
	b.set(func() {
		b.lines = append(b.lines, logs.Entry{Time: at.Add(time.Hour), Service: "chat", Level: logs.Warn, Text: "new"})
	})
	m = newMonitor(t, b, dir)
	if err := m.Run(ctx); err != nil {
		t.Fatal(err)
	}
	var texts []string
	for e, err := range logs.Search(t.Context(), filepath.Join(dir, "logs"), logs.Query{Hosts: []string{"app-1"}, Clusters: []string{"app"}}) {
		if err != nil {
			t.Fatal(err)
		}
		texts = append(texts, e.Text)
	}
	if len(texts) != 5 || texts[4] != "new" {
		t.Errorf("got %q", texts)
	}
}

// A run that looks for limits needs more than "stop".
func TestWhatASearchMustKnow(t *testing.T) {
	b := &backend{values: map[string]string{rule("disk").Expr: `{"metric":{"host":"c-1","path":"/"},"value":[1,"0.95"]}`}}
	for i, f := range facts {
		b.values[f.Expr] = fmt.Sprintf(`{"metric":{},"value":[1,"%d"]}`, i+1)
	}
	m := newMonitor(t, b, t.TempDir())
	m.look(t.Context(), time.Now().Add(-20*time.Second))
	front := httptest.NewServer(m.Handler())
	defer front.Close()
	s, err := NewClient(front.URL, token).State(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if s.Backlog == nil || *s.Backlog != 1 || s.Oldest == nil || *s.Oldest != 2 || s.Spread == nil || *s.Spread != 3 || s.Connected == nil || *s.Connected != 4 || s.DiskLeft == nil || *s.DiskLeft != 5 || s.Age < 19 {
		t.Errorf("%+v", s)
	}
	if len(s.Open) != 1 || s.Open[0].Ceiling != search.Safety {
		t.Errorf("open: %+v", s.Open)
	}
	b.set(func() { clear(b.values) })
	m.look(t.Context(), time.Now())
	if s := m.State(); s.Backlog != nil || s.Spread != nil || s.DiskLeft != nil {
		t.Errorf("old facts are still there: %+v", s)
	}
}

func TestCheckFindsWrongQuestions(t *testing.T) {
	m := newMonitor(t, &backend{}, t.TempDir())
	good := Rules
	defer func() { Rules = good }()
	Rules = append([]Rule{{Name: "bad", Expr: "wrong("}}, good...)
	if err := m.Check(t.Context()); err == nil || !strings.Contains(err.Error(), "bad") {
		t.Errorf("got %v", err)
	}
}

func TestAnAgentThatIsGone(t *testing.T) {
	t.Parallel()
	c, err := newCollector(t.TempDir(), []site.Agent{{Host: "x", URL: "http://127.0.0.1:1"}}, token)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // only the last fetch is left
	if err := c.run(ctx); err == nil {
		t.Error("no error")
	}
	if at, ok := c.silent["x"]; !ok || !at.IsZero() {
		t.Errorf("silent: %v", c.silent)
	}
}

// A machine that has died can leave half a line. All others are still wanted.
func TestABrokenLine(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(agent.NextHeader, "2:7")
		_, _ = io.WriteString(w, `{"service":"chat","level":"info","text":"one"}`+"\n"+`{"service":"ch{"service":"chat"}`+"\n"+`{"service":"chat","level":"info","text":"two"}`+"\n")
	}))
	defer server.Close()
	c, err := newCollector(t.TempDir(), []site.Agent{{Host: "x", URL: server.URL}}, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.fetch(t.Context(), c.agents[0]); err != nil {
		t.Fatal(err)
	}
	if c.counts["chat"][logs.Info] != 2 || c.broken != 1 || c.places["x"] != "2:7" {
		t.Errorf("%v, %d broken, next %s", c.counts, c.broken, c.places["x"])
	}
	if err := errors.Join(c.save(), c.store.Close()); err != nil {
		t.Error(err)
	}
}

func TestParseInfo(t *testing.T) {
	text := "# Server\r\nredis_version:8.0\r\nused_memory:1000\r\nused_cpu_sys_main_thread:1.5\r\nused_cpu_user_main_thread:2.5\r\n" +
		"cmdstat_get:calls=10,usec=2000000,usec_per_call=0.2,rejected_calls=0,failed_calls=1\r\nlatency_percentiles_usec_hset:p50=1.0,p99=2000,p99.9=3\r\ndb0:keys=42,expires=1\r\nevicted_keys:0\r\n"
	got := map[string]float64{}
	for _, s := range parseInfo(text, prom.Labels{"server": "r"}) {
		got[s.Name+s.Labels.String()] = s.Value
	}
	for name, want := range map[string]float64{
		`redis_memory_used_bytes{server="r"}`: 1000, `redis_cpu_main_seconds_total{server="r"}`: 4, `redis_command_seconds_total{command="get",server="r"}`: 2,
		`redis_command_failed_total{command="get",server="r"}`: 1, `redis_command_p99_seconds{command="hset",server="r"}`: 0.002, `redis_keys{database="0",server="r"}`: 42,
	} {
		if v, ok := got[name]; !ok || v != want {
			t.Errorf("%s: got %v (%v), want %v", name, v, ok, want)
		}
	}
}
