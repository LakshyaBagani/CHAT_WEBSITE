package agent

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
)

func read(t *testing.T, s *spool, from Place, most int64) ([]logs.Entry, Place) {
	t.Helper()
	var out bytes.Buffer
	next, err := s.read(&out, from, most)
	if err != nil {
		t.Fatal(err)
	}
	var list []logs.Entry
	for d := json.NewDecoder(&out); ; {
		var e logs.Entry
		if err := d.Decode(&e); err == io.EOF {
			return list, next
		} else if err != nil {
			t.Fatal(err)
		}
		list = append(list, e)
	}
}

func TestSpool(t *testing.T) {
	dir := t.TempDir()
	s, err := newSpool(dir, 600, 3)
	if err != nil {
		t.Fatal(err)
	}
	add := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			if err := s.add(logs.Entry{Service: "chat", Level: logs.Info, Text: fmt.Sprintf("line %03d", i)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	add(0, 10)
	var got []logs.Entry
	var at Place
	for range 50 { // in small parts
		var part []logs.Entry
		part, at = read(t, s, at, 200)
		got = append(got, part...)
	}
	if len(got) != 10 || got[0].Text != "line 000" || got[9].Text != "line 009" {
		t.Fatalf("got %d lines: %+v", len(got), got)
	}
	add(10, 12)
	if got, _ = read(t, s, at, 1e6); len(got) != 2 || got[0].Text != "line 010" {
		t.Errorf("got %+v", got)
	}

	// After a restart the lines are still there, and new ones follow.
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	if s, err = newSpool(dir, 600, 3); err != nil {
		t.Fatal(err)
	}
	add(12, 13)
	if got, _ = read(t, s, at, 1e6); len(got) != 3 || got[2].Text != "line 012" {
		t.Errorf("after a restart: %+v", got)
	}

	// The oldest files go. A reader who comes too late goes on with what is there.
	add(13, 100)
	if got, _ = read(t, s, Place{}, 1e6); len(got) >= 87 || got[len(got)-1].Text != "line 099" || s.dropped == 0 {
		t.Errorf("%d lines, %d files dropped", len(got), s.dropped)
	}
	if _, err := s.read(io.Discard, Place{File: 9999}, 10); err == nil {
		t.Error("a place of the future was found")
	}

	// The machine died in the middle of a line. What came before and after it is
	// still read, also in small parts.
	last := s.names[len(s.names)-1]
	f, err := os.OpenFile(s.path(last), os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"service":"cha`); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(f.Close(), s.close()); err != nil {
		t.Fatal(err)
	}
	if s, err = newSpool(dir, 600, 3); err != nil {
		t.Fatal(err)
	}
	add(100, 103)
	at, got = Place{File: last}, nil
	for range 20 {
		var part []logs.Entry
		part, at = read(t, s, at, 150)
		got = append(got, part...)
	}
	if len(got) < 4 || got[len(got)-4].Text != "line 099" || got[len(got)-1].Text != "line 102" {
		t.Errorf("after half a line: %+v", got)
	}
	for _, bad := range []string{"x", "1", "1:x", "-1:0", "1:-5"} {
		if _, err := ParsePlace(bad); err == nil {
			t.Errorf("%q is a place", bad)
		}
	}
	if p, err := ParsePlace(Place{3, 77}.String()); err != nil || p != (Place{3, 77}) {
		t.Errorf("got %v, %v", p, err)
	}
}

// What does not fit after another file is not an error: it comes the next time.
func TestSpoolStopsBetweenTwoFiles(t *testing.T) {
	s, err := newSpool(t.TempDir(), 100, 5)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1, 200} {
		if err := s.add(logs.Entry{Service: "chat", Text: strings.Repeat("x", n)}); err != nil {
			t.Fatal(err)
		}
	}
	first, next := read(t, s, Place{}, 250) // the second line is longer than the rest
	if len(first) != 1 {
		t.Fatalf("got %d lines", len(first))
	}
	if second, _ := read(t, s, next, 400); len(second) != 1 || len(second[0].Text) != 200 {
		t.Errorf("got %+v", second)
	}
	if _, err := s.read(io.Discard, next, 50); err == nil {
		t.Error("a limit that is too small for any line would never end")
	}
}

func TestAContainerThatWasNeverStarted(t *testing.T) {
	state := `{"RestartCount":0,"State":{"Running":false,"StartedAt":"0001-01-01T00:00:00Z"}}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, state) }))
	defer server.Close()
	d := &docker{http: &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	}}}}
	list := d.samples(t.Context(), container{ID: "abc"})
	if len(list) == 0 {
		t.Fatal("no samples")
	}
	for _, s := range list {
		if s.Name == "container_start_time_seconds" {
			t.Error("its first start would look like a restart")
		}
	}
}

// engine is a Docker with one container.
type engine struct {
	mu     sync.Mutex
	lines  []string // with their times
	more   chan struct{}
	stop   chan struct{}
	asked  []string // the values of since
	labels string
}

func frame(stream byte, text string) []byte {
	head := []byte{stream, 0, 0, 0, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(head[4:], uint32(len(text)))
	return append(head, text...)
}

func (e *engine) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/containers/json", func(w http.ResponseWriter, r *http.Request) {
		e.mu.Lock()
		e.labels = r.FormValue("filters")
		e.mu.Unlock()
		_, _ = io.WriteString(w, `[{"Id":"abc","Names":["/x-chat-1"],"State":"running","Labels":{"com.docker.compose.service":"chat"}}]`)
	})
	mux.HandleFunc("/containers/abc/json", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"RestartCount":2,"State":{"Running":true,"OOMKilled":true,"StartedAt":"2026-12-26T00:00:00Z"},"Config":{"Tty":false}}`)
	})
	mux.HandleFunc("/containers/abc/stats", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"cpu_stats":{"cpu_usage":{"total_usage":2500000000},"throttling_data":{"throttled_time":0}},"memory_stats":{"usage":1000,"limit":4000,"stats":{"inactive_file":200}},"pids_stats":{"current":7}}`)
	})
	mux.HandleFunc("/containers/abc/logs", func(w http.ResponseWriter, r *http.Request) {
		since := r.FormValue("since")
		var sec, ns int64
		_, _ = fmt.Sscanf(since, "%d.%d", &sec, &ns)
		e.mu.Lock()
		e.asked = append(e.asked, since)
		stop := e.stop
		e.mu.Unlock()
		for sent := 0; ; {
			e.mu.Lock()
			lines, more := e.lines, e.more
			e.mu.Unlock()
			for ; sent < len(lines); sent++ {
				stamp, _, _ := strings.Cut(lines[sent], " ")
				if at, _ := time.Parse(time.RFC3339Nano, stamp); at.Before(time.Unix(sec, ns)) {
					continue
				}
				// A line can come in two parts, and on two streams.
				half := len(lines[sent]) / 2
				stream := byte(1 + sent%2)
				_, _ = w.Write(frame(stream, lines[sent][:half]))
				_, _ = w.Write(frame(stream, lines[sent][half:]+"\n"))
			}
			w.(http.Flusher).Flush()
			select {
			case <-more:
			case <-stop:
				return
			case <-r.Context().Done():
				return
			}
		}
	})
	return mux
}

func (e *engine) say(at time.Time, text string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.lines = append(e.lines, at.UTC().Format(time.RFC3339Nano)+" "+text)
	close(e.more)
	e.more = make(chan struct{})
}

// restart ends the stream of the log, like a container that is started again.
func (e *engine) restart() {
	e.mu.Lock()
	defer e.mu.Unlock()
	close(e.stop)
	e.stop = make(chan struct{})
}

func TestFollowsContainers(t *testing.T) {
	dir, err := os.MkdirTemp("", "a") // the path of a socket must be short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "d")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	e := &engine{more: make(chan struct{}), stop: make(chan struct{})}
	server := &httptest.Server{Listener: listener, Config: &http.Server{Handler: e.handler()}}
	server.Start()
	t.Cleanup(server.Close)

	now := time.Now()
	e.say(now.Add(-time.Hour), "INFO too old")
	e.say(now, `{"level":"ERROR","msg":"a query failed"}`)
	e.say(now.Add(time.Millisecond), "\tat a line of a stack")
	a, err := New(Options{Data: dir, Docker: socket, Project: "x", Since: time.Minute, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- a.Run(ctx) }()
	guard := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") == "" {
				w.WriteHeader(401)
				return
			}
			h.ServeHTTP(w, r)
		})
	}
	front := httptest.NewServer(a.Handler(guard))
	t.Cleanup(front.Close)

	wait := func(n int) []logs.Entry {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			list, _ := read(t, a.spool, Place{}, 1e6)
			var own []logs.Entry
			for _, l := range list {
				if l.Service == "chat" { // on Linux there is the journal too
					own = append(own, l)
				}
			}
			if len(own) >= n {
				return own
			}
			if time.Now().After(end) {
				t.Fatalf("got only %+v", own)
			}
		}
	}
	got := wait(2)
	if len(got) != 2 || got[0].Level != logs.Error || !got[0].Time.Equal(now.Truncate(1)) {
		t.Errorf("got %+v", got)
	}
	e.restart()
	e.say(now.Add(time.Second), "WARN after the restart")
	if got = wait(3); len(got) != 3 || got[2].Level != logs.Warn {
		t.Errorf("lines came twice or not at all: %+v", got)
	}

	resp, err := http.Get(front.URL + "/v1/logs")
	if err != nil || resp.StatusCode != 401 {
		t.Errorf("the lines are open for everybody: %v, %v", resp, err)
	}
	req, _ := http.NewRequest(http.MethodGet, front.URL+"/v1/logs?from=", nil)
	req.Header.Set("Authorization", "x")
	if resp, err = http.DefaultClient.Do(req); err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	next, err := ParsePlace(resp.Header.Get(NextHeader))
	if err != nil || next.Byte == 0 || strings.Count(string(body), "chat") != 3 || resp.Header.Get(NowHeader) == "" {
		t.Errorf("next %v, %v, body %s", next, err, body)
	}
	if resp, err = http.Get(front.URL + "/metrics"); err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	for _, want := range []string{
		`container_restarts_total{service="chat"} 2`, `container_oom_killed{service="chat"} 1`, `container_cpu_seconds_total{service="chat"} 2.5`,
		`container_memory_bytes{service="chat"} 800`, "agent_log_lines_failed_total 0",
	} {
		if !strings.Contains(string(body), want+"\n") {
			t.Errorf("%s is missing in\n%s", want, body)
		}
	}
	e.mu.Lock()
	if !strings.Contains(e.labels, "project=x") {
		t.Errorf("all containers were asked for: %s", e.labels)
	}
	e.mu.Unlock()

	cancel()
	if err := <-ended; err != nil {
		t.Error(err)
	}
	// The next start goes on after the last line.
	raw, err := os.ReadFile(filepath.Join(dir, lastFile))
	if err != nil || !strings.Contains(string(raw), "abc") {
		t.Errorf("%s, %v", raw, err)
	}
}

func TestSplitter(t *testing.T) {
	var got []string
	s := &splitter{f: func(_ time.Time, text string) { got = append(got, text) }}
	stamp := "2026-12-26T00:00:00.5Z "
	for _, part := range []string{stamp + "one\n" + stamp, "two\r\n", stamp + strings.Repeat("x", longestLine), "more\n" + stamp + "three\n", "no time\n", stamp + "four"} {
		_, _ = s.Write([]byte(part))
	}
	s.end()
	if len(got) != 5 || got[0] != "one" || got[1] != "two" || len(got[2]) >= longestLine || got[3] != "three" || got[4] != "four" {
		t.Errorf("got %d lines: %.80q", len(got), got)
	}
}

func TestJournalEntries(t *testing.T) {
	for raw, want := range map[string]logs.Entry{
		`{"__REALTIME_TIMESTAMP":"1766700000000001","_SYSTEMD_UNIT":"docker.service","PRIORITY":"6","MESSAGE":"started"}`:           {Service: "docker", Level: logs.Info, Text: "started"},
		`{"__REALTIME_TIMESTAMP":"1766700000000001","SYSLOG_IDENTIFIER":"kernel","PRIORITY":"3","MESSAGE":"Out of memory: Killed"}`: {Service: "kernel", Level: logs.Error, Text: "Out of memory: Killed"},
		`{"__REALTIME_TIMESTAMP":"1766700000000001","_SYSTEMD_UNIT":"a.service","PRIORITY":"6","MESSAGE":[104,105]}`:                {Service: "a", Level: logs.Info, Text: "hi"},
	} {
		got, ok := journalEntry([]byte(raw))
		if want.Time = time.UnixMicro(1766700000000001).UTC(); !ok || got != want {
			t.Errorf("got %+v, want %+v", got, want)
		}
	}
	for _, raw := range []string{`{"__REALTIME_TIMESTAMP":"1","CONTAINER_ID":"abc","MESSAGE":"x"}`, `{"MESSAGE":"x"}`, `{`, `{"__REALTIME_TIMESTAMP":"1","MESSAGE":" "}`} {
		if e, ok := journalEntry([]byte(raw)); ok {
			t.Errorf("%s gave %+v", raw, e)
		}
	}
}
