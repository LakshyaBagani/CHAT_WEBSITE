// Package prom speaks with Prometheus: it writes numbers in its text format,
// and asks it for what it has stored.
package prom

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Labels say what a number belongs to.
type Labels map[string]string

// String is the usual form: {a="1",b="2"}, or nothing.
func (l Labels) String() string {
	if len(l) == 0 {
		return ""
	}
	parts := make([]string, 0, len(l))
	for _, k := range slices.Sorted(maps.Keys(l)) {
		parts = append(parts, k+"="+quote(l[k]))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

var escape = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func quote(s string) string { return `"` + escape.Replace(s) + `"` }

// Sample is one number of a program.
type Sample struct {
	Name   string
	Labels Labels
	Value  float64
}

// Write writes samples in the text format. Samples with the same name must
// follow each other; Write sorts them for this.
func Write(w io.Writer, samples []Sample) error {
	samples = slices.Clone(samples)
	slices.SortStableFunc(samples, func(a, b Sample) int { return strings.Compare(a.Name, b.Name) })
	out := bufio.NewWriter(w)
	for _, s := range samples {
		_, _ = out.WriteString(s.Name + s.Labels.String() + " " + strconv.FormatFloat(s.Value, 'g', -1, 64) + "\n")
	}
	return out.Flush() // the first error of all writes
}

// Handler shows the samples that a function collects.
func Handler(collect func(ctx context.Context) []Sample) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_ = Write(w, collect(r.Context()))
	})
}

// Client asks a Prometheus server.
type Client struct {
	url  string
	http *http.Client
}

// NewClient is for the server at a URL.
func NewClient(url string) *Client {
	return &Client{strings.TrimRight(url, "/"), &http.Client{Timeout: 30 * time.Second}}
}

// Point is a value at a time.
type Point struct {
	Time  time.Time
	Value float64
}

// UnmarshalJSON reads [1766700000.123, "0.5"].
func (p *Point) UnmarshalJSON(raw []byte) error {
	var pair [2]any
	if err := json.Unmarshal(raw, &pair); err != nil {
		return err
	}
	at, ok := pair[0].(float64)
	text, isText := pair[1].(string)
	if !ok || !isText {
		return fmt.Errorf("%s is not a point", raw)
	}
	v, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return err
	}
	p.Time, p.Value = time.UnixMilli(int64(math.Round(at*1000))), v
	return nil
}

// Series are the values of one set of labels.
type Series struct {
	Labels Labels  `json:"metric"`
	Point  Point   `json:"value"`  // of Query
	Points []Point `json:"values"` // of Range
}

func (c *Client) ask(ctx context.Context, path string, values url.Values) ([]Series, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url+path, strings.NewReader(values.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("prometheus: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var answer struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Type   string          `json:"resultType"`
			Result json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		return nil, fmt.Errorf("prometheus: status %d: %w", resp.StatusCode, err)
	}
	if answer.Status != "success" {
		return nil, fmt.Errorf("prometheus: %s", answer.Error)
	}
	if answer.Data.Type == "scalar" {
		var p Point
		err := json.Unmarshal(answer.Data.Result, &p)
		return []Series{{Point: p}}, err
	}
	var list []Series
	if err := json.Unmarshal(answer.Data.Result, &list); err != nil {
		return nil, fmt.Errorf("prometheus: %w", err)
	}
	return list, nil
}

func seconds(t time.Time) string { return strconv.FormatFloat(float64(t.UnixMilli())/1000, 'f', 3, 64) }

// Query asks for the value of an expression at a time.
func (c *Client) Query(ctx context.Context, expr string, at time.Time) ([]Series, error) {
	return c.ask(ctx, "/api/v1/query", url.Values{"query": {expr}, "time": {seconds(at)}})
}

// Range asks for the values of an expression in a part of time.
func (c *Client) Range(ctx context.Context, expr string, from, to time.Time, step time.Duration) ([]Series, error) {
	return c.ask(ctx, "/api/v1/query_range", url.Values{"query": {expr}, "start": {seconds(from)}, "end": {seconds(to)}, "step": {strconv.FormatFloat(step.Seconds(), 'f', -1, 64)}})
}
