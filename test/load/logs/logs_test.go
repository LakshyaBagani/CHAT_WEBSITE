package logs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestLevels(t *testing.T) {
	for text, want := range map[string]Level{
		`{"time":"2026-12-25T20:45:54Z","level":"WARN","msg":"telemetry export failed"}`:                                      Warn,
		`{"level":"info","ts":1798231416.3,"logger":"livekit.room","msg":"closing idle room with an ERROR"}`:                  Info,
		`{"time":"2026-12-26T01:00:00Z","method":"POST","path":"/v1/media","status":503,"flags":"UpstreamOverflow"}`:          Error,
		`{"time":"2026-12-26T01:00:00Z","method":"GET","path":"/v1/me","status":401,"flags":null}`:                            Info,
		`{"time":"2026-12-26T01:00:00Z","method":"GET","path":"/v1/me","status":429,"flags":null}`:                            Warn,
		`{"time":"2026-12-26T01:00:00Z","method":"GET","path":"/v1/me","status":200,"duration_ms":4000}`:                      Warn,
		`{"time":"2026-12-26T01:00:00Z","method":"GET","path":"/v1/me","status":0,"flags":"DownstreamConnectionTermination"}`: Error,
		`{broken ERROR`: Error,
		`INFO  [ScheduledTasks:1] 2026-12-25T20:34:55,125 UncommittedTableData.java:566 - Scheduling`:                  Info,
		`WARN  [ReadStage-2] 2026-12-25T20:34:55,125 ReadCommand.java:566 - Read 0 live rows and 1001 tombstone cells`: Warn,
		`[2026-12-25 20:26:44,122] ERROR [ReplicaManager broker=1] Error processing append`:                            Error,
		`2026-12-25 20:46:02,892 [myid:] - INFO  [NIOWorkerThread-11:o.a.z.s.NIOServerCnxn@532] - Processing ruok`:     Info,
		`2026-12-25 20:43:06.102 UTC [30] LOG:  checkpoint starting: time`:                                             Info,
		`2026-12-25 20:43:06.102 UTC [30] FATAL:  sorry, too many clients already`:                                     Error,
		`1:M 25 Dec 2026 20:29:12.249 # Event loop cycle off-CPU`:                                                      Warn,
		`1:M 25 Dec 2026 20:29:12.249 * Background saving started`:                                                     Info,
		`[2026-12-25 14:19:22.048][1][error][filter] [source/x.cc:52] fetch failed`:                                    Error,
		`[2026-12-25 14:19:22.049][1][warning][main] There is no configured limit`:                                     Warn,
		`2026-12-25T12:46:21.092+0000 INFO Total auth threads: 2`:                                                      Info,
		`panic: runtime error: index out of range`:                                                                     Error,
		`just words about errors`: Info,
	} {
		if got := LevelOf(text, ""); got != want {
			t.Errorf("%s: got %s, want %s", text, got, want)
		}
	}
	// The lines of a stack belong to the line before.
	for _, text := range []string{"\tat org.apache.Foo.bar(Foo.java:12)", "Caused by: java.io.IOException: INFO", "goroutine 7 [running]:", "main.main()"} {
		if got := LevelOf(text, Error); got != Error {
			t.Errorf("%q: got %s", text, got)
		}
	}
	if !Error.AtLeast(Warn) || Info.AtLeast(Warn) || !Warn.AtLeast(Warn) || Level("bad").Known() {
		t.Error("the order of the levels is wrong")
	}
}

func TestKinds(t *testing.T) {
	kind := func(text string) string { return Entry{Text: text}.Kind() }
	same := [][2]string{
		{`{"level":"ERROR","msg":"slow query","operation":"append","err":"timeout after 1001 ms on 10.0.1.4:9042","trace_id":"a"}`,
			`{"level":"ERROR","msg":"slow query","operation":"append","err":"timeout after 2222 ms on 10.0.1.9:9042","trace_id":"b"}`},
		{`[2026-12-25 20:26:44,122] INFO in-flight request 10883 for 01a2aef0-9c59-7582-a5be-de7f28389479`,
			`[2026-12-25 21:00:01,009] INFO in-flight request 7 for 01a2aef0-0000-7582-a5be-de7f28389470`},
		{`1:M 25 Dec 2026 20:29:12.249 # took 34070us`, `1:M 26 Dec 2026 01:02:03.004 # took 1us`},
	}
	for _, c := range same {
		if kind(c[0]) != kind(c[1]) {
			t.Errorf("%q and %q", kind(c[0]), kind(c[1]))
		}
	}
	if a, b := kind(`{"method":"GET","path":"/v1/*","status":503}`), kind(`{"method":"GET","path":"/v1/*","status":429}`); a == b {
		t.Errorf("two problems have the kind %q", a)
	}
	if n := len(kind(strings.Repeat("ä long line ", 100))); n > longestKind+4 {
		t.Errorf("%d bytes", n)
	}
}

func collect(t *testing.T, dir string, q Query) (texts []string) {
	t.Helper()
	for e, err := range Search(context.Background(), dir, q) {
		if err != nil {
			t.Fatal(err)
		}
		texts = append(texts, e.Text)
	}
	return texts
}

func TestStoreAndSearch(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 12, 26, 1, 0, 0, 0, time.UTC)
	entry := func(second int, cluster, host, service string, l Level) Entry {
		return Entry{Time: start.Add(time.Duration(second) * time.Second), Cluster: cluster, Host: host, Service: service, Level: l, Text: fmt.Sprintf("%s %s %d", host, service, second)}
	}
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Add([]Entry{
		entry(1, "app", "app-1", "chat", Info), entry(4, "app", "app-1", "chat", Error), entry(2, "app", "app-2", "chat", Warn),
		entry(3, "cassandra", "cassandra-1", "cassandra", Warn), entry(5, "app", "app-1", "../../etc", Info),
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	check := func(name string, q Query, want ...string) {
		t.Helper()
		if got := collect(t, dir, q); strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("%s: got %q, want %q", name, got, want)
		}
	}
	all := []string{"app-1 chat 1", "app-2 chat 2", "cassandra-1 cassandra 3", "app-1 chat 4", "app-1 ../../etc 5"}
	check("while it is written", Query{}, all...)
	check("a machine", Query{Hosts: []string{"app-2"}}, all[1])
	check("a cluster and a level", Query{Clusters: []string{"app"}, Level: Warn}, all[1], all[3])
	check("a time", Query{From: start.Add(2 * time.Second), To: start.Add(4 * time.Second)}, all[1], all[2])
	check("a text", Query{Text: regexp.MustCompile("chat"), Not: regexp.MustCompile("app-2")}, all[0], all[3])
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	check("after the end", Query{}, all...)

	// A second start keeps the files of the first, also if the last is broken.
	path := filepath.Join(dir, "app", "app-1", "chat.1"+ending)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw[:len(raw)-6], 0o600); err != nil {
		t.Fatal(err)
	}
	if s, err = Open(dir); err != nil {
		t.Fatal(err)
	}
	if err := s.Add([]Entry{entry(9, "app", "app-1", "chat", Info)}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := collect(t, dir, Query{Services: []string{"chat"}}); got[len(got)-1] != "app-1 chat 9" {
		t.Errorf("got %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "..", "etc")); err == nil {
		t.Error("a name has left the folder")
	}
}
