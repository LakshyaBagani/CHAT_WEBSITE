package logs

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Query says which entries are wanted. Empty fields allow everything.
type Query struct {
	From, To time.Time
	Clusters []string
	Hosts    []string
	Services []string
	Level    Level // or worse
	Text     *regexp.Regexp
	Not      *regexp.Regexp
}

func (q Query) wants(e Entry) bool {
	return (q.From.IsZero() || !e.Time.Before(q.From)) && (q.To.IsZero() || e.Time.Before(q.To)) &&
		(q.Level == "" || e.Level.AtLeast(q.Level)) && (q.Text == nil || q.Text.MatchString(e.Text)) && (q.Not == nil || !q.Not.MatchString(e.Text))
}

func allowed(list []string, value string) bool {
	return len(list) == 0 || slices.ContainsFunc(list, func(s string) bool { return name(s) == value })
}

// files lists the files that can hold what is wanted.
func (q Query) files(dir string) (paths []string, err error) {
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ending) {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		parts := strings.Split(rel, string(filepath.Separator))
		if len(parts) != 3 {
			return nil
		}
		service, _, _ := strings.Cut(parts[2], ".")
		if allowed(q.Clusters, parts[0]) && allowed(q.Hosts, parts[1]) && allowed(q.Services, service) {
			paths = append(paths, path)
		}
		return nil
	})
	return paths, err
}

// Search yields the entries of a store in the order of their time.
func Search(ctx context.Context, dir string, q Query) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		paths, err := q.files(dir)
		if err != nil {
			yield(Entry{}, fmt.Errorf("logs: %w", err))
			return
		}
		// Each file is nearly in order, so the next entry is the earliest of the
		// first ones.
		type source struct {
			next func() (Entry, error, bool)
			head Entry
		}
		var sources []*source
		for _, path := range paths {
			next, stop := iter.Pull2(q.read(path))
			defer stop()
			s := &source{next: next}
			e, err, ok := next()
			if err != nil && !yield(Entry{}, err) {
				return
			}
			if ok && err == nil {
				s.head = e
				sources = append(sources, s)
			}
		}
		for len(sources) > 0 && ctx.Err() == nil {
			first := 0
			for i, s := range sources {
				if s.head.Time.Before(sources[first].head.Time) {
					first = i
				}
			}
			s := sources[first]
			if !yield(s.head, nil) {
				return
			}
			e, err, ok := s.next()
			if err != nil && !yield(Entry{}, err) {
				return
			}
			if !ok || err != nil {
				sources = slices.Delete(sources, first, first+1)
				continue
			}
			s.head = e
		}
		if err := ctx.Err(); err != nil {
			yield(Entry{}, err)
		}
	}
}

// ErrBroken means that a file ends in the middle, for example because its
// writer was killed. What comes before is good.
var ErrBroken = errors.New("the file is not complete")

func (q Query) read(path string) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		raw, err := os.Open(path)
		if err != nil {
			yield(Entry{}, err)
			return
		}
		defer func() { _ = raw.Close() }()
		zip, err := zstd.NewReader(raw, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
		if err != nil {
			yield(Entry{}, fmt.Errorf("%s: %w", path, err))
			return
		}
		defer zip.Close()
		lines := bufio.NewReaderSize(zip, 64<<10)
		for {
			line, err := lines.ReadBytes('\n')
			if err == io.EOF && len(line) == 0 {
				return
			}
			if err != nil {
				if !errors.Is(err, io.ErrUnexpectedEOF) { // that one is normal while it is written
					yield(Entry{}, fmt.Errorf("%s: %w: %w", path, ErrBroken, err))
				}
				return
			}
			var e Entry
			if err := json.Unmarshal(line, &e); err != nil {
				yield(Entry{}, fmt.Errorf("%s: %w", path, err))
				return
			}
			if q.wants(e) && !yield(e, nil) {
				return
			}
		}
	}
}

// String is the entry as a line to read.
func (e Entry) String() string {
	return fmt.Sprintf("%s %-5s %s/%s %s", e.Time.UTC().Format("15:04:05.000"), e.Level, e.Host, e.Service, e.Text)
}
