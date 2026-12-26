package logs

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Store writes entries into files: one for each service on each machine, in
// folders for the machine and its cluster. The files can be read while they are
// written. Its methods can be used at the same time.
type Store struct {
	dir string

	mu    sync.Mutex
	files map[string]*file
}

type file struct {
	raw   *os.File
	zip   *zstd.Encoder
	dirty bool
}

// Open makes a store in a folder. What is there already stays.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("logs: %w", err)
	}
	return &Store{dir: dir, files: map[string]*file{}}, nil
}

const ending = ".jsonl.zst"

var unsafe = regexp.MustCompile(`[^A-Za-z0-9_-]+`)

// name makes a part of a path from a name that came from elsewhere.
func name(s string) string {
	if s = unsafe.ReplaceAllString(s, "_"); s == "" {
		return "unknown"
	}
	return s[:min(len(s), 80)]
}

// Add writes entries. They are safe on the disk after Flush.
func (s *Store) Add(entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		key := filepath.Join(name(e.Cluster), name(e.Host), name(e.Service))
		f := s.files[key]
		if f == nil {
			var err error
			if f, err = s.create(key); err != nil {
				return fmt.Errorf("logs: %w", err)
			}
			s.files[key] = f
		}
		line, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("logs: %w", err)
		}
		if _, err := f.zip.Write(append(line, '\n')); err != nil {
			return fmt.Errorf("logs: %w", err)
		}
		f.dirty = true
	}
	return nil
}

// create opens a new file. After a restart there is one with this name, and its
// end can be broken.
func (s *Store) create(key string) (*file, error) {
	if err := os.MkdirAll(filepath.Join(s.dir, filepath.Dir(key)), 0o700); err != nil {
		return nil, err
	}
	for n := 1; ; n++ {
		raw, err := os.OpenFile(filepath.Join(s.dir, fmt.Sprintf("%s.%d%s", key, n, ending)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		zip, err := zstd.NewWriter(raw, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<19), zstd.WithLowerEncoderMem(true))
		if err != nil {
			return nil, errors.Join(err, raw.Close())
		}
		return &file{raw: raw, zip: zip}, nil
	}
}

// Flush writes everything to the disk. While the disk works, entries can be added.
// It must not run at the same time as Close.
func (s *Store) Flush() error {
	var errs []error
	var files []*os.File
	s.mu.Lock()
	for _, f := range s.files {
		if f.dirty {
			errs = append(errs, f.zip.Flush())
			files = append(files, f.raw)
			f.dirty = false
		}
	}
	s.mu.Unlock()
	for _, f := range files {
		errs = append(errs, f.Sync())
	}
	return errors.Join(errs...)
}

// Close completes the files.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	for key, f := range s.files {
		errs = append(errs, f.zip.Close(), f.raw.Sync(), f.raw.Close())
		delete(s.files, key)
	}
	return errors.Join(errs...)
}
