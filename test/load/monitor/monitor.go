// Package monitor watches the backend during a test. It brings the log lines of
// all machines together, asks Prometheus for the numbers of all programs, notes
// each time in which something was bad, and tells the controller when the run
// must end.
package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

// Files of the monitor, in its folder. The lines are in the folder logs.
const (
	ReadingsFile  = "monitor.jsonl"   // the values of all signals, every ten seconds
	IncidentsFile = "incidents.jsonl" // when something was bad
	SummaryFile   = "monitor.json"    // at the end
)

const (
	lookEvery  = 10 * time.Second
	lookLimit  = 9 * time.Second
	lag        = time.Second // Prometheus stores a moment later
	atOnce     = 8           // questions to Prometheus
	blindAfter = 60 * time.Second
	clockMost  = 50 * time.Millisecond
)

// Options say what is watched.
type Options struct {
	Site             *site.Site
	Token            access.Token
	Dir              string
	RedisPassword    string
	PostgresPassword string
	Log              *slog.Logger
}

// Monitor watches. Make it with New and start it with Run.
type Monitor struct {
	Options

	start    time.Time
	prom     *prom.Client // nil without Prometheus
	lines    *collector
	redis    []*redisServer
	postgres []*postgresServer
	asking   sync.Mutex // the databases, one after the other
	files    map[string]*os.File

	mu        sync.Mutex
	judge     *judge
	incidents []Incident         // that are over
	facts     map[string]float64 // of the last look that worked
	up        map[string]Members // of the last look, or nil
	seen      map[string]bool    // signals that had a value
	good      time.Time          // the last look that worked, or zero
	failed    string             // why the last one did not
	holes     int                // looks without all values for the charts
}

// New opens the files.
func New(o Options) (*Monitor, error) {
	if err := os.MkdirAll(o.Dir, 0o700); err != nil {
		return nil, fmt.Errorf("monitor: %w", err)
	}
	m := &Monitor{Options: o, start: time.Now(), judge: newJudge(), seen: map[string]bool{}, files: map[string]*os.File{}}
	if o.Site.Prometheus != "" {
		m.prom = prom.NewClient(o.Site.Prometheus)
	}
	for _, s := range o.Site.Admin.Redis {
		m.redis = append(m.redis, newRedis(s, o.RedisPassword))
	}
	for _, s := range o.Site.Admin.Postgres {
		p, err := newPostgres(s, o.PostgresPassword)
		if err != nil {
			return nil, err
		}
		m.postgres = append(m.postgres, p)
	}
	for _, name := range []string{ReadingsFile, IncidentsFile} {
		f, err := os.OpenFile(filepath.Join(o.Dir, name), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, fmt.Errorf("monitor: %w", err)
		}
		m.files[name] = f
	}
	var err error
	m.lines, err = newCollector(o.Dir, o.Site.Agents, o.Token)
	return m, err
}

// Check asks every question once. A question that Prometheus does not
// understand would otherwise be a rule that never says anything.
func (m *Monitor) Check(ctx context.Context) error {
	if m.prom == nil {
		return nil
	}
	var g errgroup.Group
	g.SetLimit(atOnce)
	ask := func(name, expr string) {
		g.Go(func() error {
			if _, err := m.prom.Query(ctx, expr, time.Now()); err != nil {
				return fmt.Errorf("monitor: %s: %w", name, err)
			}
			return nil
		})
	}
	for _, s := range Signals {
		ask(s.Name, s.Expr)
	}
	for _, r := range Rules {
		ask(r.Name, r.Expr)
	}
	for _, f := range slices.Concat(facts, []Signal{{"servers", serversExpr}, {"containers", containersExpr}}) {
		ask(f.Name, f.Expr)
	}
	return g.Wait()
}

// Run watches until ctx ends. Then it fetches the last lines and writes the
// summary.
func (m *Monitor) Run(ctx context.Context) error {
	var g sync.WaitGroup
	var lost error
	g.Go(func() { lost = m.lines.run(ctx) })
	every := time.NewTicker(lookEvery)
	defer every.Stop()
	for ctx.Err() == nil {
		m.look(ctx, time.Now())
		select {
		case <-ctx.Done():
		case <-every.C:
		}
	}
	g.Wait()
	errs := []error{lost, m.finish()}
	for _, f := range m.files {
		errs = append(errs, f.Sync(), f.Close())
	}
	for _, r := range m.redis {
		errs = append(errs, r.client.Close())
	}
	return errors.Join(errs...)
}

// Value is a number with as many digits as a chart can show.
type Value float64

// MarshalJSON writes null for what is not a number.
func (v Value) MarshalJSON() ([]byte, error) {
	if f := float64(v); !math.IsNaN(f) && !math.IsInf(f, 0) {
		return strconv.AppendFloat(nil, f, 'g', 6, 64), nil
	}
	return []byte("null"), nil
}

// UnmarshalJSON reads null as "not a number".
func (v *Value) UnmarshalJSON(raw []byte) error {
	if string(raw) == "null" {
		*v = Value(math.NaN())
		return nil
	}
	f, err := strconv.ParseFloat(string(raw), 64)
	*v = Value(f)
	return err
}

// Reading is one line of ReadingsFile.
type Reading struct {
	Time   time.Time                   `json:"t"`
	Values map[string]map[string]Value `json:"values"` // signal and labels
}

// look asks all questions once. Those that can end the run come first, because
// there can be no time left for the others.
func (m *Monitor) look(ctx context.Context, now time.Time) {
	for _, r := range m.redis {
		m.slow(ctx, r)
	}
	if m.prom == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, lookLimit)
	defer cancel()
	at := now.Add(-lag)
	bad := make([][]prom.Series, len(Rules))
	known := make([]float64, len(facts))
	g, asking := errgroup.WithContext(ctx)
	g.SetLimit(atOnce)
	for i, r := range Rules {
		g.Go(func() (err error) {
			bad[i], err = m.prom.Query(asking, r.Expr, at)
			return err
		})
	}
	for i, f := range facts {
		g.Go(func() error {
			known[i] = math.NaN()
			list, err := m.prom.Query(asking, f.Expr, at)
			if err == nil && len(list) == 1 {
				known[i] = list[0].Point.Value
			}
			return err
		})
	}
	var servers, containers []prom.Series
	g.Go(func() (err error) { servers, err = m.prom.Query(asking, serversExpr, at); return err })
	g.Go(func() (err error) { containers, err = m.prom.Query(asking, containersExpr, at); return err })
	err := g.Wait()
	m.took(now, bad, known, members(servers, containers), err)
	m.read(ctx, Reading{Time: now.UTC(), Values: map[string]map[string]Value{}}, at)
}

// read asks for the values of the charts.
func (m *Monitor) read(ctx context.Context, r Reading, at time.Time) {
	var mu sync.Mutex
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(atOnce)
	for _, s := range Signals {
		g.Go(func() error {
			list, err := m.prom.Query(ctx, s.Expr, at)
			if err != nil || len(list) == 0 {
				return err
			}
			values := make(map[string]Value, len(list))
			for _, x := range list {
				values[x.Labels.String()] = Value(x.Point.Value)
			}
			mu.Lock()
			defer mu.Unlock()
			r.Values[s.Name] = values
			return nil
		})
	}
	err := g.Wait()
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		if m.holes++; m.holes == 1 {
			m.Log.Warn("some values for the charts are missing", "err", err)
		}
	}
	for name := range r.Values {
		m.seen[name] = true
	}
	m.write(ReadingsFile, r)
}

// took notes what is bad. After an error the rules stay as they were.
func (m *Monitor) took(now time.Time, bad [][]prom.Series, known []float64, up map[string]Members, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		if m.failed == "" {
			m.Log.Warn("Prometheus does not answer", "err", err)
		}
		m.failed, m.up = err.Error(), nil // an old answer must not allow a restart
		return
	}
	m.failed, m.good, m.facts, m.up = "", now, map[string]float64{}, up
	for i, f := range facts {
		if !math.IsNaN(known[i]) {
			m.facts[f.Name] = known[i]
		}
	}
	for i, r := range Rules {
		began, ended := m.judge.look(now, r, bad[i])
		for _, x := range began {
			m.Log.Warn("something is bad", "rule", x.Rule, "what", x.String(), "value", x.Peak, "stops_the_run", x.Stop)
			m.write(IncidentsFile, x)
		}
		for _, x := range ended {
			m.Log.Info("it is good again", "rule", x.Rule, "what", x.String(), "after_s", int(x.To.Sub(x.From).Seconds()), "peak", x.Peak)
			m.write(IncidentsFile, x)
		}
		m.incidents = append(m.incidents, ended...)
	}
}

// write needs mu.
func (m *Monitor) write(file string, v any) {
	raw, err := json.Marshal(v)
	if err == nil {
		_, err = m.files[file].Write(append(raw, '\n'))
	}
	if err != nil {
		m.Log.Error("a line could not be written", "file", file, "err", err)
	}
}

// slow puts the slow commands of Redis into the logs.
func (m *Monitor) slow(ctx context.Context, r *redisServer) {
	ctx, cancel := context.WithTimeout(ctx, databaseLimit)
	defer cancel()
	m.asking.Lock()
	entries, err := r.slow(ctx)
	m.asking.Unlock()
	if err == nil {
		err = m.lines.extra(entries)
	}
	if err != nil && ctx.Err() == nil {
		m.Log.Warn("the slow commands of Redis are not known", "err", err)
	}
}

// samples are the numbers of the databases and of the logs.
func (m *Monitor) samples(ctx context.Context) []prom.Sample {
	ctx, cancel := context.WithTimeout(ctx, databaseLimit)
	defer cancel()
	m.asking.Lock()
	defer m.asking.Unlock()
	list := m.lines.samples()
	note := func(more []prom.Sample, err error) {
		list = append(list, more...)
		if err != nil {
			m.Log.Warn("a database gives no numbers", "err", err)
		}
	}
	for _, r := range m.redis {
		note(r.samples(ctx))
	}
	for _, p := range m.postgres {
		note(p.samples(ctx))
	}
	return list
}

// State is what the controller must know.
type State struct {
	Now     time.Time `json:"now"`
	Blind   string    `json:"blind,omitempty"` // why nothing is known
	Stop    string    `json:"stop,omitempty"`  // why the run must end
	Doubt   string    `json:"doubt,omitempty"` // why it must end soon, if this goes on
	Age     float64   `json:"age_s"`           // since the last look that worked
	Backlog *Value    `json:"backlog,omitempty"`
	// The others are for a run that looks for limits. One that is not there is not
	// known.
	Oldest    *Value `json:"oldest_s,omitempty"`    // how long the oldest work has waited
	Spread    *Value `json:"spread,omitempty"`      // most connections of one server against the average
	Connected *Value `json:"connected,omitempty"`   // connections that all Connection servers have
	DiskLeft  *Value `json:"disk_left_s,omitempty"` // until a disk with messages is 80% full; not there if none grows

	// Up says for each kind of program how many of its servers answer. It is not
	// there if the last look did not work.
	Up map[string]Members `json:"up,omitempty"`

	Open   []Incident `json:"open,omitempty"`
	Errors []Problem  `json:"errors,omitempty"` // the most frequent ones
}

// State says how things are.
func (m *Monitor) State() State {
	errs := m.lines.list(logs.Error, 5)
	m.mu.Lock()
	defer m.mu.Unlock()
	s := State{Now: time.Now().UTC(), Open: m.judge.open(), Errors: errs}
	if m.prom == nil {
		return s
	}
	s.Backlog, s.Oldest, s.Spread, s.DiskLeft = m.fact(backlogFact), m.fact(oldestFact), m.fact(spreadFact), m.fact(diskFact)
	s.Connected = m.fact(connectedFact)
	s.Up = m.up // it is replaced and never changed
	if m.good.IsZero() {
		s.Blind = "there are no numbers yet " + m.failed
	} else {
		quiet := time.Since(m.good)
		if s.Age = quiet.Seconds(); quiet > blindAfter {
			s.Blind = fmt.Sprintf("no numbers for %.0f s: %s", quiet.Seconds(), m.failed)
		}
	}
	s.Stop = together(slices.DeleteFunc(m.judge.open(), func(i Incident) bool { return !i.Stop }))
	s.Doubt = together(m.judge.doubts())
	return s
}

// fact is nil if it is not known. It needs mu.
func (m *Monitor) fact(name string) *Value {
	f, ok := m.facts[name]
	if !ok {
		return nil
	}
	v := Value(f)
	return &v
}

func together(list []Incident) string {
	var texts []string
	for _, i := range list {
		texts = append(texts, i.String())
	}
	return strings.Join(texts, "; ")
}

// Handler shows the metrics to Prometheus and the state to those with the token.
func (m *Monitor) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", prom.Handler(m.samples))
	mux.Handle("GET /v1/state", m.Token.Guard(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(m.State())
	})))
	return mux
}

// Summary is what the monitor says at the end.
type Summary struct {
	From      time.Time                       `json:"from"`
	To        time.Time                       `json:"to"`
	Incidents []Incident                      `json:"incidents"` // the first one is the best hint for the bottleneck
	Lines     map[string]map[logs.Level]int64 `json:"lines"`     // by service
	Problems  []Problem                       `json:"problems"`
	Other     int64                           `json:"other_problems"` // lines of kinds that were too many
	NoValues  []string                        `json:"signals_without_values,omitempty"`
	Clocks    map[string]Value                `json:"clocks_off_ms,omitempty"` // only those that matter
	// Silent are the machines whose last lines are missing, and when they were last
	// heard: never, or before the end.
	Silent map[string]time.Time `json:"silent_machines,omitempty"`
	Broken int64                `json:"broken_lines,omitempty"` // that could not be read
	Holes  int                  `json:"looks_with_holes,omitempty"`
}

// Those from before a run are in it too, and must not push others out.
const problemsInSummary = 1000

func (m *Monitor) finish() error {
	problems := m.lines.list(logs.Warn, problemsInSummary)
	m.mu.Lock()
	defer m.mu.Unlock()
	s := Summary{From: m.start.UTC(), To: time.Now().UTC(), Problems: problems, Clocks: map[string]Value{}}
	s.Incidents = append(slices.Clone(m.incidents), m.judge.open()...)
	slices.SortStableFunc(s.Incidents, func(a, b Incident) int { return a.From.Compare(b.From) })
	if m.prom != nil {
		for _, x := range Signals {
			if !m.seen[x.Name] {
				s.NoValues = append(s.NoValues, x.Name)
			}
		}
	}
	m.lines.mu.Lock()
	defer m.lines.mu.Unlock()
	s.Lines, s.Other, s.Silent, s.Broken, s.Holes = m.lines.counts, m.lines.other, m.lines.silent, m.lines.broken, m.holes
	for host, off := range m.lines.offsets {
		if off.Abs() > clockMost {
			s.Clocks[host] = Value(float64(off.Microseconds()) / 1000)
		}
	}
	raw, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return fmt.Errorf("monitor: %w", err)
	}
	return os.WriteFile(filepath.Join(m.Dir, SummaryFile), append(raw, '\n'), 0o600)
}

// Client is the monitor as the controller sees it.
type Client struct {
	url   string
	token access.Token
	http  http.Client
}

// NewClient is for the monitor at a URL.
func NewClient(url string, token access.Token) *Client {
	return &Client{url: strings.TrimRight(url, "/"), token: token, http: http.Client{Timeout: databaseLimit}}
}

// State asks how things are.
func (c *Client) State(ctx context.Context) (s State, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url+"/v1/state", nil)
	if err != nil {
		return s, err
	}
	c.token.Sign(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return s, fmt.Errorf("monitor: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return s, fmt.Errorf("monitor: status %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return s, fmt.Errorf("monitor: %w", err)
	}
	if s.Blind != "" {
		return s, fmt.Errorf("monitor: %s", s.Blind)
	}
	return s, nil
}

// Ready says why no run should begin now, or "".
func (c *Client) Ready(ctx context.Context) (string, error) {
	s, err := c.State(ctx)
	if s.Stop != "" {
		return s.Stop, err
	}
	return s.Doubt, err
}

// Alarm says why the run must end, or "".
func (c *Client) Alarm(ctx context.Context) (string, error) {
	s, err := c.State(ctx)
	return s.Stop, err
}

// Backlog is how much work the backend still has to do.
func (c *Client) Backlog(ctx context.Context) (float64, error) {
	s, err := c.State(ctx)
	switch {
	case err != nil:
		return 0, err
	case s.Backlog == nil:
		return 0, errors.New("monitor: the backlog is not known")
	}
	return float64(*s.Backlog), nil
}
