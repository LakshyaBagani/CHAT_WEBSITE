package golden

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/cassandra"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/metrics"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/telemetry"
)

const recording = "testdata/default-off.golden.gz"

var (
	update = flag.Bool("update", false, "write the recording again")
	full   = flag.Bool("full", false, "write long parts in full, to find a difference")
	target = flag.String("target", recording, "where -update writes; compressed if the name ends with .gz")
)

// TestDefaultOff fails when the service does anything else than before, while all
// switches are off. To see all of the difference:
//
//	go test ./internal/golden -update -target /tmp/now.txt
//	gzip -dc internal/golden/testdata/default-off.golden.gz | diff - /tmp/now.txt
//
// Only the code from before the switches may write the recording itself.
func TestDefaultOff(t *testing.T) {
	got := record(t)
	if *update {
		write(t, *target, got)
		return
	}
	if want := read(t, recording); got != want {
		t.Error(difference(want, got))
	}
}

func read(t *testing.T, path string) string {
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	text, err := io.ReadAll(z)
	if err != nil {
		t.Fatal(err)
	}
	return string(text)
}

func write(t *testing.T, path, text string) {
	var b bytes.Buffer
	if strings.HasSuffix(path, ".gz") {
		z, _ := gzip.NewWriterLevel(&b, gzip.BestCompression) // fails only for an unknown level
		_, err := io.WriteString(z, text)
		if err = errors.Join(err, z.Close()); err != nil {
			t.Fatal(err)
		}
	} else {
		b.WriteString(text)
	}
	if err := os.WriteFile(path, b.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

// difference names the parts that differ, with the first lines that do.
func difference(want, got string) string {
	const parts, shown = 5, 4
	wants, gots := strings.Split(want, "\n\n== "), strings.Split(got, "\n\n== ")
	var b strings.Builder
	n := 0
	for i := range max(len(wants), len(gots)) {
		var w, g []string
		if i < len(wants) {
			w = strings.Split(wants[i], "\n")
		}
		if i < len(gots) {
			g = strings.Split(gots[i], "\n")
		}
		if slices.Equal(w, g) {
			continue
		}
		if n++; n > parts {
			continue
		}
		first := 0
		for first < min(len(w), len(g)) && w[first] == g[first] {
			first++
		}
		title := "the statements"
		if i > 0 {
			title = slices.Concat(w, g)[0]
		}
		fmt.Fprintf(&b, "\nin %q from its line %d:\n", title, first+1)
		for _, side := range []struct {
			name  string
			lines []string
		}{{"want", w}, {" got", g}} {
			for _, l := range side.lines[min(first, len(side.lines)):min(first+shown, len(side.lines))] {
				fmt.Fprintf(&b, "%s %s\n", side.name, l)
			}
		}
	}
	return fmt.Sprintf("%d of %d parts are different%s", n, len(wants), b.String())
}

// record runs the script and returns what happened.
func record(t *testing.T) string {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	tel, err := telemetry.New(context.Background(), telemetry.Options{Service: "chat", Instance: "golden"}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	n := newNames(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)) // when the time in a bubble starts
	server := newCQLServer(t, n)
	t.Cleanup(server.close)
	registry := prometheus.NewRegistry()
	m := metrics.New(registry)
	noMeasure := func(context.Context, string, string) func(error) { return func(error) {} }
	db, err := cassandra.Open([]string{server.l.Addr().String()}, "chat", 64, noMeasure, m)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	e := environment{names: n, out: newOutside(t), cql: server, db: db, tel: tel, metrics: m, gatherer: registry}
	var got string
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t, e)
		w.script()
		w.end()
		w.step("what is left", func() { w.note("the tables", w.dump()...) })
		got = w.recording.String()
	})
	var head strings.Builder
	fmt.Fprintf(&head, "options of a statement, if none are written: %s\n", usualOptions)
	for _, name := range slices.Sorted(maps.Keys(server.prepared)) {
		fmt.Fprintf(&head, "statement %s: %q\n", name, server.prepared[name])
	}
	return head.String() + got
}

// dump writes all rows.
func (w *world) dump() (lines []string) {
	w.cql.mu.Lock()
	defer w.cql.mu.Unlock()
	t := &w.cql.tables
	t.now = time.Now()
	for _, id := range slices.Sorted(maps.Keys(t.users)) {
		r, user := t.users[id], w.names.uuid([]byte(id))
		v := values{of: &statement{values: staticColumns}}
		for _, c := range staticColumns {
			v.raw = append(v.raw, r.static[c.name])
		}
		lines = append(lines, user+" static "+w.names.values(v))
		for _, kind := range []string{"dev", "id", "last", "msg", "task"} {
			for _, k := range t.keys(r, kind) {
				row := r.rows[rowKey{kind, k}]
				ttl := "none"
				if !row.expires.IsZero() {
					ttl = row.expires.Sub(t.now).Truncate(time.Second).String()
				}
				lines = append(lines, fmt.Sprintf("%s %s %s, time left %s, %s", user, kind, k, ttl, w.names.body(kind, row.body)))
			}
		}
	}
	for _, slot := range slices.Sorted(maps.Keys(t.hints)) {
		for _, id := range slices.Sorted(maps.Keys(t.hints[slot])) {
			lines = append(lines, fmt.Sprintf("hints in slot %d for %s: %v", slot, w.names.uuid([]byte(id)), slices.Sorted(maps.Keys(t.hints[slot][id]))))
		}
	}
	return lines
}
