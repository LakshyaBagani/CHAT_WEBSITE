package agent

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/prom"
)

// docker asks the Docker Engine over its socket.
type docker struct {
	http    *http.Client
	project string // of Compose; empty for all containers
}

func newDocker(socket, project string) *docker {
	return &docker{project: project, http: &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "unix", socket)
		},
		MaxIdleConnsPerHost: 8,
	}}}
}

const askLimit = 10 * time.Second

func (d *docker) open(ctx context.Context, path string, values url.Values) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker"+path+"?"+values.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := d.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("docker: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("docker: %s: status %d", path, resp.StatusCode)
	}
	return resp, nil
}

func (d *docker) ask(ctx context.Context, path string, values url.Values, out any) error {
	ctx, cancel := context.WithTimeout(ctx, askLimit)
	defer cancel()
	resp, err := d.open(ctx, path, values)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	return json.NewDecoder(resp.Body).Decode(out)
}

// container is one that is followed.
type container struct {
	ID     string            `json:"Id"`
	Names  []string          `json:"Names"`
	State  string            `json:"State"`
	Labels map[string]string `json:"Labels"`
}

const composeLabel = "com.docker.compose."

// service is the name in Compose, or else that of the container.
func (c container) service() string {
	if s := c.Labels[composeLabel+"service"]; s != "" {
		return s
	}
	if len(c.Names) > 0 {
		return strings.TrimPrefix(c.Names[0], "/")
	}
	return c.ID[:min(12, len(c.ID))]
}

func (d *docker) list(ctx context.Context) ([]container, error) {
	values := url.Values{"all": {"1"}}
	if d.project != "" {
		filter, err := json.Marshal(map[string][]string{"label": {composeLabel + "project=" + d.project}})
		if err != nil {
			return nil, err
		}
		values.Set("filters", string(filter))
	}
	var list []container
	err := d.ask(ctx, "/containers/json", values, &list)
	return list, err
}

// details are the parts of a container that the list does not have.
type details struct {
	RestartCount int `json:"RestartCount"`
	State        struct {
		Running   bool `json:"Running"`
		OOMKilled bool `json:"OOMKilled"`
		ExitCode  int  `json:"ExitCode"`
		Health    struct {
			Status string `json:"Status"`
		} `json:"Health"`
		StartedAt time.Time `json:"StartedAt"`
	} `json:"State"`
	Config struct {
		TTY bool `json:"Tty"`
	} `json:"Config"`
}

type usage struct {
	CPU struct {
		Usage struct {
			Total float64 `json:"total_usage"`
		} `json:"cpu_usage"`
		Throttling struct {
			Time float64 `json:"throttled_time"`
		} `json:"throttling_data"`
	} `json:"cpu_stats"`
	Memory struct {
		Usage float64            `json:"usage"`
		Limit float64            `json:"limit"`
		Stats map[string]float64 `json:"stats"`
	} `json:"memory_stats"`
	Pids struct {
		Current float64 `json:"current"`
	} `json:"pids_stats"`
	Networks map[string]struct {
		In  float64 `json:"rx_bytes"`
		Out float64 `json:"tx_bytes"`
	} `json:"networks"`
}

// samples are the numbers of one container.
func (d *docker) samples(ctx context.Context, c container) []prom.Sample {
	labels := prom.Labels{"service": c.service()}
	var list []prom.Sample
	add := func(name string, v float64) {
		list = append(list, prom.Sample{Name: "container_" + name, Labels: labels, Value: v})
	}
	var more details
	if d.ask(ctx, "/containers/"+c.ID+"/json", nil, &more) != nil {
		return nil // it is gone
	}
	add("running", bit(more.State.Running))
	add("unhealthy", bit(more.State.Health.Status == "unhealthy"))
	add("starting", bit(more.State.Health.Status == "starting"))
	add("oom_killed", bit(more.State.OOMKilled))
	add("restarts_total", float64(more.RestartCount))
	if !more.State.StartedAt.IsZero() { // else its first start would look like another one
		add("start_time_seconds", float64(more.State.StartedAt.Unix()))
	}
	if !more.State.Running {
		add("exit_code", float64(more.State.ExitCode))
		return list
	}
	var u usage
	if d.ask(ctx, "/containers/"+c.ID+"/stats", url.Values{"stream": {"0"}, "one-shot": {"1"}}, &u) != nil {
		return list
	}
	add("cpu_seconds_total", u.CPU.Usage.Total/1e9)
	add("cpu_held_back_seconds_total", u.CPU.Throttling.Time/1e9)
	add("memory_bytes", u.Memory.Usage-u.Memory.Stats["inactive_file"])
	add("memory_limit_bytes", u.Memory.Limit)
	add("processes", u.Pids.Current)
	if len(u.Networks) > 0 {
		var in, out float64
		for _, n := range u.Networks {
			in, out = in+n.In, out+n.Out
		}
		add("network_in_bytes_total", in)
		add("network_out_bytes_total", out)
	}
	return list
}

func bit(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

const longestLine = 16 << 10

// follow calls f for each line of a container from a time on, until ctx ends or
// the container stops.
func (d *docker) follow(ctx context.Context, c container, since time.Time, f func(at time.Time, text string)) error {
	var more details
	if err := d.ask(ctx, "/containers/"+c.ID+"/json", nil, &more); err != nil {
		return err
	}
	resp, err := d.open(ctx, "/containers/"+c.ID+"/logs", url.Values{
		"follow": {"1"}, "stdout": {"1"}, "stderr": {"1"}, "timestamps": {"1"},
		"since": {fmt.Sprintf("%d.%09d", since.Unix(), since.Nanosecond())},
	})
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	lines := &splitter{f: f}
	defer lines.end()
	if more.Config.TTY {
		_, err = io.Copy(lines, resp.Body)
		return err
	}
	// Both streams come in one, in parts with a head: which one, and how long.
	in := bufio.NewReaderSize(resp.Body, 64<<10)
	both := map[byte]*splitter{1: lines, 2: {f: f}}
	defer both[2].end()
	for {
		var head [8]byte
		if _, err := io.ReadFull(in, head[:]); err != nil {
			if err == io.EOF || ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		out := both[head[0]]
		if out == nil {
			return errors.New("docker: the log has an unknown format")
		}
		if _, err := io.CopyN(out, in, int64(binary.BigEndian.Uint32(head[4:]))); err != nil {
			return err
		}
	}
}

// splitter puts lines together that come in pieces, and reads the time in front
// of each.
type splitter struct {
	f    func(at time.Time, text string)
	rest []byte
	long bool // the rest of a line that was too long is left out
}

func (s *splitter) Write(b []byte) (int, error) {
	n := len(b)
	for len(b) > 0 {
		part, after, whole := strings.Cut(string(b), "\n")
		b = []byte(after)
		if !s.long {
			s.rest = append(s.rest, part...)
		}
		if len(s.rest) > longestLine {
			s.line()
			s.long = !whole
			continue
		}
		if whole {
			s.line()
			s.long = false
		}
	}
	return n, nil
}

func (s *splitter) end() { s.line() }

func (s *splitter) line() {
	text := strings.TrimRight(string(s.rest[:min(len(s.rest), longestLine)]), "\r\n ")
	s.rest = s.rest[:0]
	stamp, text, _ := strings.Cut(text, " ")
	at, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil || strings.TrimSpace(text) == "" {
		return
	}
	s.f(at, strings.ToValidUTF8(text, "?"))
}
