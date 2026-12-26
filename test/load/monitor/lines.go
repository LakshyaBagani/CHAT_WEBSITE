package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/access"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/agent"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/site"
)

const (
	fetchEvery = 2 * time.Second
	fetchLimit = 30 * time.Second
	flushEvery = 5 * time.Second
	lastWait   = 2 * time.Minute // for the last lines of all machines
	placesFile = "places.json"
	mostKinds  = 5000
	mostHosts  = 20
	example    = 600 // bytes of a line that is shown
)

// Problem is a kind of line that came again and again.
type Problem struct {
	Service string     `json:"service"`
	Level   logs.Level `json:"level"`
	Kind    string     `json:"kind"`
	Count   int64      `json:"count"`
	First   time.Time  `json:"first"`
	Last    time.Time  `json:"last"`
	Hosts   []string   `json:"hosts"`
	Example string     `json:"example"`
}

type problemKey struct {
	service string
	level   logs.Level
	kind    string
}

// collector brings the log lines of all machines together.
type collector struct {
	agents []site.Agent
	token  access.Token
	store  *logs.Store
	dir    string
	http   http.Client

	mu       sync.Mutex
	places   map[string]string // host to the place after the last line that is stored
	heard    map[string]time.Time
	offsets  map[string]time.Duration // how far the clocks are off
	counts   map[string]map[logs.Level]int64
	problems map[problemKey]*Problem
	other    int64                // lines of kinds that were too many
	broken   int64                // lines that are not JSON
	silent   map[string]time.Time // hosts whose last lines could not be had, and when they were heard
}

func newCollector(dir string, agents []site.Agent, token access.Token) (*collector, error) {
	store, err := logs.Open(filepath.Join(dir, "logs"))
	if err != nil {
		return nil, err
	}
	c := &collector{
		agents: agents, token: token, store: store, dir: dir, http: http.Client{Timeout: fetchLimit},
		places: map[string]string{}, heard: map[string]time.Time{}, offsets: map[string]time.Duration{},
		counts: map[string]map[logs.Level]int64{}, problems: map[problemKey]*Problem{}, silent: map[string]time.Time{},
	}
	raw, err := os.ReadFile(filepath.Join(dir, placesFile))
	if err == nil {
		err = json.Unmarshal(raw, &c.places)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("monitor: %w", err)
	}
	return c, nil
}

// run follows all machines until ctx ends. Then it fetches the last lines.
func (c *collector) run(ctx context.Context) error {
	var g sync.WaitGroup
	for _, a := range c.agents {
		g.Go(func() {
			for ctx.Err() == nil {
				if more, err := c.fetch(ctx, a); err != nil || !more {
					wait(ctx, fetchEvery)
				}
			}
		})
	}
	g.Go(func() {
		for ctx.Err() == nil {
			wait(ctx, flushEvery)
			_ = c.save() // Close reports an error that stays
		}
	})
	g.Wait()

	rest, cancel := context.WithTimeout(context.WithoutCancel(ctx), lastWait)
	defer cancel()
	errs := make([]error, len(c.agents))
	for i, a := range c.agents {
		g.Go(func() {
			for more, tries := true, 0; more && rest.Err() == nil; {
				if more, errs[i] = c.fetch(rest, a); errs[i] != nil {
					if tries++; tries < 5 {
						more = true
						wait(rest, fetchEvery)
					}
				}
			}
		})
	}
	g.Wait()
	c.mu.Lock()
	for i, a := range c.agents {
		if errs[i] != nil {
			c.silent[a.Host] = c.heard[a.Host]
		}
	}
	c.mu.Unlock()
	return errors.Join(append(errs, c.save(), c.store.Close())...)
}

func wait(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// fetch takes the next lines of a machine. more says that there were many.
func (c *collector) fetch(ctx context.Context, a site.Agent) (more bool, err error) {
	c.mu.Lock()
	place := c.places[a.Host]
	c.mu.Unlock()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(a.URL, "/")+"/v1/logs?from="+url.QueryEscape(place), nil)
	if err != nil {
		return false, err
	}
	c.token.Sign(req)
	asked := time.Now()
	resp, err := c.http.Do(req)
	if err != nil {
		return false, fmt.Errorf("the logs of %s: %w", a.Host, err)
	}
	defer func() { _ = resp.Body.Close() }()
	trip := time.Since(asked)
	if resp.StatusCode != http.StatusOK {
		text, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
		return false, fmt.Errorf("the logs of %s: status %d: %s", a.Host, resp.StatusCode, strings.TrimSpace(string(text)))
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return false, fmt.Errorf("the logs of %s: %w", a.Host, err)
	}
	var entries []logs.Entry
	broken := int64(0)
	for line := range bytes.Lines(body) {
		var e logs.Entry
		if json.Unmarshal(line, &e) != nil {
			broken++ // it would be the same the next time
			continue
		}
		e.Host, e.Cluster = a.Host, a.Cluster
		entries = append(entries, e)
	}
	next := resp.Header.Get(agent.NextHeader)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.broken += broken
	if err := c.add(entries); err != nil {
		return false, err
	}
	c.places[a.Host], c.heard[a.Host] = next, time.Now()
	if now, err := time.Parse(time.RFC3339Nano, resp.Header.Get(agent.NowHeader)); err == nil && trip < 100*time.Millisecond {
		c.offsets[a.Host] = now.Sub(asked.Add(trip / 2))
	}
	return len(entries) > 1000, nil
}

// add stores entries and counts them. It needs mu.
func (c *collector) add(entries []logs.Entry) error {
	if err := c.store.Add(entries); err != nil {
		return err
	}
	for _, e := range entries {
		if c.counts[e.Service] == nil {
			c.counts[e.Service] = map[logs.Level]int64{}
		}
		c.counts[e.Service][e.Level]++
		if !e.Level.AtLeast(logs.Warn) {
			continue
		}
		key := problemKey{e.Service, e.Level, e.Kind()}
		p := c.problems[key]
		if p == nil {
			if len(c.problems) >= mostKinds {
				c.other++
				continue
			}
			p = &Problem{Service: e.Service, Level: e.Level, Kind: key.kind, First: e.Time, Last: e.Time, Example: strings.ToValidUTF8(e.Text[:min(len(e.Text), example)], "")}
			c.problems[key] = p
		}
		p.Count++
		if e.Time.Before(p.First) {
			p.First = e.Time
		}
		if e.Time.After(p.Last) {
			p.Last = e.Time
		}
		if len(p.Hosts) < mostHosts && !slices.Contains(p.Hosts, e.Host) {
			p.Hosts = append(p.Hosts, e.Host)
		}
	}
	return nil
}

// extra adds lines that no agent has.
func (c *collector) extra(entries []logs.Entry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.add(entries)
}

// save makes the lines safe, and only then notes where they ended.
func (c *collector) save() error {
	c.mu.Lock()
	raw, err := json.Marshal(c.places)
	c.mu.Unlock()
	if err = errors.Join(err, c.store.Flush()); err != nil {
		return err
	}
	path := filepath.Join(c.dir, placesFile)
	if err := os.WriteFile(path+".new", raw, 0o600); err != nil {
		return err
	}
	return os.Rename(path+".new", path)
}

// list gives the problems, the worst and the most frequent first.
func (c *collector) list(level logs.Level, most int) []Problem {
	c.mu.Lock()
	defer c.mu.Unlock()
	var all []Problem
	for _, p := range c.problems {
		if p.Level.AtLeast(level) {
			q := *p
			q.Hosts = slices.Clone(p.Hosts)
			slices.Sort(q.Hosts)
			all = append(all, q)
		}
	}
	slices.SortFunc(all, func(a, b Problem) int {
		if a.Level != b.Level {
			if a.Level.AtLeast(b.Level) {
				return -1
			}
			return 1
		}
		if a.Count != b.Count {
			return int(b.Count - a.Count)
		}
		return strings.Compare(a.Service+a.Kind, b.Service+b.Kind)
	})
	return all[:min(len(all), most)]
}

// samples are the numbers about the logs, for Prometheus.
func (c *collector) samples() (list []prom.Sample) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for service, levels := range c.counts {
		for level, n := range levels {
			list = append(list, prom.Sample{Name: "log_lines_total", Labels: prom.Labels{"service": service, "level": string(level)}, Value: float64(n)})
		}
	}
	for host, off := range c.offsets {
		list = append(list, prom.Sample{Name: "host_clock_offset_seconds", Labels: prom.Labels{"host": host}, Value: off.Seconds()})
	}
	for host, at := range c.heard {
		list = append(list, prom.Sample{Name: "log_agent_silent_seconds", Labels: prom.Labels{"host": host}, Value: time.Since(at).Seconds()})
	}
	return list
}
