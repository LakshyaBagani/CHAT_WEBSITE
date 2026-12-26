package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/LakshyaBagani/CHAT_WEBSITE/test/load/logs"
)

// Place is a position in the spool: a file and a byte in it.
type Place struct {
	File int
	Byte int64
}

// String is the form for URLs.
func (p Place) String() string { return fmt.Sprintf("%d:%d", p.File, p.Byte) }

// ParsePlace reads what String has written. "" is the beginning.
func ParsePlace(s string) (p Place, err error) {
	if s == "" {
		return Place{}, nil
	}
	file, at, _ := strings.Cut(s, ":")
	if p.File, err = strconv.Atoi(file); err == nil {
		p.Byte, err = strconv.ParseInt(at, 10, 64)
	}
	if err != nil || p.File < 0 || p.Byte < 0 {
		return Place{}, fmt.Errorf("%q is not a place in the logs", s)
	}
	return p, nil
}

// spool keeps the lines of this machine on its disk until the monitor has
// fetched them, and longer. The oldest files go when there are too many.
type spool struct {
	dir   string
	each  int64 // bytes of a file
	files int   // that are kept

	mu      sync.Mutex
	names   []int // the numbers of the files, the oldest first
	out     *os.File
	written int64 // in the newest file
	lines   int64
	dropped int64 // files that nobody can read any more
}

const (
	spoolEach  = 32 << 20
	spoolFiles = 128 // 4 GB
)

func newSpool(dir string, each int64, files int) (*spool, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	s := &spool{dir: dir, each: each, files: files}
	list, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, f := range list {
		if n, err := strconv.Atoi(strings.TrimSuffix(f.Name(), ".jsonl")); err == nil {
			s.names = append(s.names, n)
		}
	}
	slices.Sort(s.names)
	return s, s.next()
}

func (s *spool) path(n int) string { return filepath.Join(s.dir, fmt.Sprintf("%06d.jsonl", n)) }

// next begins a new file. It needs mu.
func (s *spool) next() error {
	n := 1
	if len(s.names) > 0 {
		n = s.names[len(s.names)-1] + 1
	}
	out, err := os.OpenFile(s.path(n), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if s.out != nil {
		_ = s.out.Close()
	}
	s.out, s.written, s.names = out, 0, append(s.names, n)
	for len(s.names) > s.files {
		if err := os.Remove(s.path(s.names[0])); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		s.names = s.names[1:]
		s.dropped++
	}
	return nil
}

func (s *spool) add(e logs.Entry) error {
	line, err := json.Marshal(e)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.written > 0 && s.written+int64(len(line)) > s.each {
		if err := s.next(); err != nil {
			return err
		}
	}
	n, err := s.out.Write(append(line, '\n')) // one write, so that readers see whole lines
	s.written += int64(n)
	s.lines++
	return err
}

// read copies whole lines from a place on, and says where to go on. It copies at
// most so many bytes. Half a line at the end of an old file, from a machine that
// died, is left out.
func (s *spool) read(w io.Writer, from Place, most int64) (Place, error) {
	s.mu.Lock()
	names, written := slices.Clone(s.names), s.written
	s.mu.Unlock()
	last := names[len(names)-1]
	i := slices.IndexFunc(names, func(n int) bool { return n >= from.File })
	if i < 0 {
		return Place{}, errors.New("this place is not there yet")
	}
	if names[i] != from.File {
		from = Place{File: names[i]} // the older ones are gone
	}
	for copied := int64(0); ; {
		end := written
		if from.File != last {
			info, err := os.Stat(s.path(from.File))
			if err != nil {
				return from, err
			}
			end = info.Size()
		}
		if rest := end - from.Byte; rest > 0 {
			n, err := s.copy(w, from, min(rest, most))
			if err != nil {
				return from, err
			}
			from.Byte += n
			copied += n
			switch {
			case n == rest:
			case rest > most: // there is more, for the next time
				if copied == 0 {
					return from, errors.New("the limit is too small for a line")
				}
				return from, nil
			case from.File == last: // cannot be, because only whole lines are written
				return from, nil
			}
			most -= n
		}
		if from.File == last || most <= 0 {
			return from, nil
		}
		i++
		from = Place{File: names[i]}
	}
}

// copy sends the whole lines that lie in the next n bytes.
func (s *spool) copy(w io.Writer, from Place, n int64) (int64, error) {
	f, err := os.Open(s.path(from.File))
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	body := make([]byte, n)
	got, err := f.ReadAt(body, from.Byte)
	if err != nil && err != io.EOF {
		return 0, err
	}
	sent, err := w.Write(body[:bytes.LastIndexByte(body[:got], '\n')+1])
	return int64(sent), err
}

func (s *spool) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.out.Close()
}
