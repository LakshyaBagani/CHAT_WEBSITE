// Package evidence keeps what the workers have seen in files that show if
// something is missing: every record has a place in a numbered block, every
// block has a checksum, and a closed file says how much it holds.
package evidence

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Kind says what happened.
type Kind uint8

// The kinds of records.
const (
	Planned  Kind = iota + 1 // User wants to write to Other or Group, at Due; Extra is what
	Ack                      // the server has confirmed it; Extra is its time
	Refused                  // the server will never take it
	Received                 // User got message Seq of Other; Extra is saved_at
	Unsent                   // still without an answer at the end
	Ticked                   // at the end User knows that Other has got his messages up to Seq, and has read them up to Prev
	LastSeen                 // when User, who has written something, was connected for the last time
	Absent                   // at the end User could not connect, or did not get everything
)

// Flags of Received.
const (
	Repeated uint8 = 1 << iota // the server sent the same entry again; the app shows it once
	CatchUp                    // came after the device was away
	WrongID                    // not an id of this run
	Overdue                    // the device was connected when it was saved, but got it only later
)

// Record is one event. Its size is fixed, so that a hundred million of them can
// be read in minutes.
type Record struct {
	Kind  Kind
	Flags uint8
	Tries uint8
	Stage uint8
	User  uint32
	Other uint32
	Seq   uint32
	Prev  uint32 // the message before in this chat, 0 for none
	Group uint32 // number of the group plus one, 0 for a direct chat
	Due   int64  // microseconds: when it was planned, or first sent
	At    int64  // microseconds: when it happened
	// Milliseconds of the server. In Planned it is what the message holds, see
	// talk.Mark, or 0 in a run that does not imitate a day.
	Extra int64
}

const (
	size       = 48
	perBlock   = 4096
	perFile    = 4_000_000
	magic      = "CHATLOAD"
	version    = 1
	headerSize = 8 + 4 + 4 + 4 + 2
	endOfFile  = 0xffffffff
)

func (r Record) put(b []byte) {
	b[0], b[1], b[2], b[3] = byte(r.Kind), r.Flags, r.Tries, r.Stage
	le := binary.LittleEndian
	le.PutUint32(b[4:], r.User)
	le.PutUint32(b[8:], r.Other)
	le.PutUint32(b[12:], r.Seq)
	le.PutUint32(b[16:], r.Prev)
	le.PutUint32(b[20:], r.Group)
	le.PutUint64(b[24:], uint64(r.Due))
	le.PutUint64(b[32:], uint64(r.At))
	le.PutUint64(b[40:], uint64(r.Extra))
}

func get(b []byte) Record {
	le := binary.LittleEndian
	return Record{
		Kind: Kind(b[0]), Flags: b[1], Tries: b[2], Stage: b[3],
		User: le.Uint32(b[4:]), Other: le.Uint32(b[8:]), Seq: le.Uint32(b[12:]), Prev: le.Uint32(b[16:]), Group: le.Uint32(b[20:]),
		Due: int64(le.Uint64(b[24:])), At: int64(le.Uint64(b[32:])), Extra: int64(le.Uint64(b[40:])),
	}
}

// Writer writes the files of one worker. It is safe for concurrent use. An
// error stays: Close returns it, and Err shows it earlier.
type Writer struct {
	dir    string
	run    uint16
	worker int

	mu      sync.Mutex
	file    *os.File
	number  int // of the file
	inFile  int
	block   []byte
	blocks  uint32
	total   int64
	encoder *zstd.Encoder
	full    chan []byte // blocks for the goroutine that writes
	done    chan struct{}
	closed  bool

	// Not guarded by mu: Add holds that while it waits for room, and only the
	// goroutine that writes can make room.
	err atomic.Pointer[error]
}

const waitingBlocks = 256

// NewWriter starts a writer. Close ends it.
func NewWriter(dir string, run uint16, worker int) (*Writer, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("evidence: %w", err)
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		return nil, fmt.Errorf("evidence: %w", err)
	}
	w := &Writer{dir: dir, run: run, worker: worker, encoder: encoder, full: make(chan []byte, waitingBlocks), done: make(chan struct{})}
	if err := w.open(); err != nil {
		return nil, err
	}
	go w.write()
	return w, nil
}

// Name is the name of a file.
func Name(worker, number int) string { return fmt.Sprintf("events-%03d-%04d.bin", worker, number) }

// open belongs to the goroutine that writes, except for the first file.
func (w *Writer) open() error {
	f, err := os.OpenFile(filepath.Join(w.dir, Name(w.worker, w.number)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("evidence: %w", err)
	}
	head := make([]byte, headerSize)
	copy(head, magic)
	binary.LittleEndian.PutUint32(head[8:], version)
	binary.LittleEndian.PutUint32(head[12:], uint32(w.worker))
	binary.LittleEndian.PutUint32(head[16:], uint32(w.number))
	binary.LittleEndian.PutUint16(head[20:], w.run)
	if _, err := f.Write(head); err != nil {
		_ = f.Close()
		return fmt.Errorf("evidence: %w", err)
	}
	w.file, w.inFile, w.blocks = f, 0, 0
	return nil
}

// Add writes a record. If the disk is too slow, it waits: a record is never
// thrown away.
func (w *Writer) Add(r Record) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		w.fail(errors.New("evidence: a record came after the end"))
		return
	}
	if w.block == nil {
		w.block = make([]byte, 0, perBlock*size)
	}
	n := len(w.block)
	w.block = w.block[:n+size]
	r.put(w.block[n:])
	w.total++
	if len(w.block) == cap(w.block) {
		w.full <- w.block
		w.block = nil
	}
}

func (w *Writer) fail(err error) { w.err.CompareAndSwap(nil, &err) }

func (w *Writer) write() {
	defer close(w.done)
	for block := range w.full {
		if err := w.writeBlock(block); err != nil {
			w.fail(err)
			for range w.full { // so that nobody waits for ever
			}
			return
		}
	}
	if err := w.finish(); err != nil {
		w.fail(err)
	}
}

func (w *Writer) writeBlock(block []byte) error {
	if w.inFile >= perFile {
		if err := w.finish(); err != nil {
			return err
		}
		w.number++
		if err := w.open(); err != nil {
			return err
		}
	}
	packed := w.encoder.EncodeAll(block, nil)
	head := make([]byte, 16)
	binary.LittleEndian.PutUint32(head, w.blocks)
	binary.LittleEndian.PutUint32(head[4:], uint32(len(block)/size))
	binary.LittleEndian.PutUint32(head[8:], uint32(len(packed)))
	binary.LittleEndian.PutUint32(head[12:], crc32.ChecksumIEEE(packed))
	if _, err := w.file.Write(append(head, packed...)); err != nil {
		return fmt.Errorf("evidence: %w", err)
	}
	w.blocks++
	w.inFile += len(block) / size
	return nil
}

// finish writes the end mark: without it, the file is not complete.
func (w *Writer) finish() error {
	end := make([]byte, 16)
	binary.LittleEndian.PutUint32(end, endOfFile)
	binary.LittleEndian.PutUint32(end[4:], w.blocks)
	binary.LittleEndian.PutUint64(end[8:], uint64(w.inFile))
	if _, err := w.file.Write(end); err != nil {
		return fmt.Errorf("evidence: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("evidence: %w", err)
	}
	if err := w.file.Close(); err != nil {
		return fmt.Errorf("evidence: %w", err)
	}
	return nil
}

// Err is the first error, if there was one.
func (w *Writer) Err() error {
	if err := w.err.Load(); err != nil {
		return *err
	}
	return nil
}

// Summary says what a worker has written. The audit compares it with the files.
type Summary struct {
	Worker  int   `json:"worker"`
	Files   int   `json:"files"`
	Records int64 `json:"records"`
}

// Close writes what is left and waits until it is on the disk.
func (w *Writer) Close() (Summary, error) {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		if len(w.block) > 0 {
			w.full <- w.block
			w.block = nil
		}
		close(w.full)
	}
	w.mu.Unlock()
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	return Summary{w.worker, w.number + 1, w.total}, w.Err()
}

// ErrDamaged means that a file cannot prove that it is complete.
var ErrDamaged = errors.New("evidence is damaged")

// ReadFile calls f for each record of a file.
func ReadFile(path string, run uint16, f func(Record) error) (worker, number int, records int64, err error) {
	bad := func(what string) error { return fmt.Errorf("%w: %s: %s", ErrDamaged, filepath.Base(path), what) }
	file, err := os.Open(path)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("evidence: %w", err)
	}
	defer func() { _ = file.Close() }()
	in := bufio.NewReaderSize(file, 1<<20)
	head := make([]byte, headerSize)
	if _, err := io.ReadFull(in, head); err != nil || !bytes.HasPrefix(head, []byte(magic)) || binary.LittleEndian.Uint32(head[8:]) != version {
		return 0, 0, 0, bad("not a file of this tool")
	}
	worker, number = int(binary.LittleEndian.Uint32(head[12:])), int(binary.LittleEndian.Uint32(head[16:]))
	if binary.LittleEndian.Uint16(head[20:]) != run {
		return worker, number, 0, bad("it belongs to another run")
	}
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(1<<24))
	if err != nil {
		return worker, number, 0, fmt.Errorf("evidence: %w", err)
	}
	defer decoder.Close()
	mark := make([]byte, 16)
	var packed, block []byte
	for next := uint32(0); ; next++ {
		if _, err := io.ReadFull(in, mark); err != nil {
			return worker, number, records, bad("the end is missing")
		}
		index, count, length := binary.LittleEndian.Uint32(mark), binary.LittleEndian.Uint32(mark[4:]), binary.LittleEndian.Uint32(mark[8:])
		if index == endOfFile {
			if count != next || int64(binary.LittleEndian.Uint64(mark[8:])) != records {
				return worker, number, records, bad("blocks are missing")
			}
			if _, err := in.Read(make([]byte, 1)); err != io.EOF {
				return worker, number, records, bad("data after the end")
			}
			return worker, number, records, nil
		}
		if index != next || count > perBlock || length > 2*perBlock*size {
			return worker, number, records, bad("a block is missing")
		}
		packed = slices.Grow(packed[:0], int(length))[:length]
		if _, err := io.ReadFull(in, packed); err != nil {
			return worker, number, records, bad("a block is cut off")
		}
		if crc32.ChecksumIEEE(packed) != binary.LittleEndian.Uint32(mark[12:]) {
			return worker, number, records, bad("a checksum is wrong")
		}
		if block, err = decoder.DecodeAll(packed, block[:0]); err != nil || len(block) != int(count)*size {
			return worker, number, records, bad("a block cannot be read")
		}
		for b := block; len(b) > 0; b = b[size:] {
			if err := f(get(b)); err != nil {
				return worker, number, records, err
			}
			records++
		}
	}
}

// Files lists the evidence in a folder and its subfolders.
func Files(dir string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasPrefix(d.Name(), "events-") && strings.HasSuffix(d.Name(), ".bin") {
			files = append(files, path)
		}
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("evidence: %w", err)
	}
	return files, nil
}

// Micros is a time as the records hold it.
func Micros(t time.Time) int64 { return t.UnixMicro() }
