package bkstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/chat/internal/userlog"
)

const (
	filterBits = 10  // for each key: one of a hundred ids that are not there costs a read
	farRows    = 256 // from this many numbers on, one mark deletes them all
)

// Index keeps the rows of all ranges of this process on the local disk, so that
// memory does not grow with them. It is only a copy: the ledgers have everything, and
// a range builds its part again each time that it opens. So the index is empty after a
// start, has no log of its own, and may be lost at any time.
//
// Writes go to memory, and the library writes them out in the background. So a range
// can write while it holds its mutex. Reads can wait for the disk, so they never do.
type Index struct {
	db   *pebble.DB
	last atomic.Uint32 // number of the last term

	mu     sync.Mutex
	closed bool
	busy   sync.WaitGroup // those who read
}

// IndexSizes are what an index may keep in memory.
type IndexSizes struct {
	Cache int64 // blocks of its files
	// Table is for the newest rows, and there can be a few of these. Rows have random
	// ids, so each table that is full goes into files all over the index, and most of
	// it is written again. Larger tables do that less often.
	Table int64
}

// OpenIndex makes an empty index in a folder below dir, which only one process may use.
func OpenIndex(dir string, sizes IndexSizes, log *slog.Logger) (*Index, error) {
	return openIndex(dir, sizes, &pebble.Options{Logger: indexLog{log}})
}

func openIndex(dir string, sizes IndexSizes, o *pebble.Options) (*Index, error) {
	dir = filepath.Join(dir, "bkstore-rows")
	if err := os.RemoveAll(dir); err != nil { // of the last run of this process
		return nil, fmt.Errorf("index: %w", err)
	}
	cache := pebble.NewCache(sizes.Cache)
	defer cache.Unref() // the database has its own reference
	o.Cache, o.DisableWAL, o.MemTableSize, o.FormatMajorVersion = cache, true, uint64(sizes.Table), pebble.FormatNewest
	o.MemTableStopWritesThreshold = 4 // writers hold the mutex of a range, so they should not wait for a slow disk
	o.FS = vfs.Default                // plain files, without a goroutine for each that looks for slow disks
	for i := range o.Levels {
		o.Levels[i].FilterPolicy = bloom.FilterPolicy(filterBits)
	}
	db, err := pebble.Open(dir, o)
	if err != nil {
		return nil, fmt.Errorf("index: open: %w", err)
	}
	return &Index{db: db}, nil
}

// Close waits for reads that are not over, and closes the files. All ranges that use
// the index must be closed.
func (x *Index) Close() error {
	x.mu.Lock()
	closed := x.closed
	x.closed = true
	x.mu.Unlock()
	if closed {
		return nil
	}
	x.busy.Wait()
	if err := x.db.Close(); err != nil {
		return fmt.Errorf("index: close: %w", err)
	}
	return nil
}

// Watch registers how much memory and disk the index has.
func (x *Index) Watch(reg prometheus.Registerer) {
	gauge := func(name, help string, f func(m *pebble.Metrics) float64) {
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "chat_bk_index_" + name, Help: help}, func() float64 {
			if !x.enter() {
				return 0
			}
			defer x.busy.Done()
			return f(x.db.Metrics())
		}))
	}
	gauge("cache_bytes", "Blocks of the index in memory.", func(m *pebble.Metrics) float64 { return float64(m.BlockCache.Size) })
	gauge("memtable_bytes", "Rows that are not in a file yet.", func(m *pebble.Metrics) float64 { return float64(m.MemTable.Size) })
	gauge("disk_bytes", "Files of the index.", func(m *pebble.Metrics) float64 { return float64(m.DiskSpaceUsage()) })
	gauge("written_bytes", "Bytes written to the disk since the start.", func(m *pebble.Metrics) float64 {
		total := m.Total()
		return float64(total.TableBytesFlushed + total.TableBytesCompacted)
	})
}

func (x *Index) enter() bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return false
	}
	x.busy.Add(1)
	return true
}

type indexLog struct{ *slog.Logger }

func (l indexLog) Infof(string, ...any) {}
func (l indexLog) Errorf(format string, args ...any) {
	l.Warn("index: " + fmt.Sprintf(format, args...))
}
func (l indexLog) Fatalf(format string, args ...any) { panic("index: " + fmt.Sprintf(format, args...)) }

// ---- the part of one term

// table is the part of the index that belongs to one term of a range. Nobody else
// reads or writes it.
type table struct {
	x      *Index
	prefix [4]byte
}

func (x *Index) table() *table {
	t := &table{x: x}
	binary.BigEndian.PutUint32(t.prefix[:], x.last.Add(1))
	return t
}

// drop deletes everything, once the term is over.
func (t *table) drop() error {
	if !t.x.enter() {
		return nil // the files go anyway
	}
	defer t.x.busy.Done()
	return t.x.db.DeleteRange(t.prefix[:], after(t.prefix[:]), pebble.NoSync)
}

// after returns the first key behind all that begin with prefix.
func after(prefix []byte) []byte {
	next := slices.Clone(prefix)
	for i := len(next) - 1; i >= 0; i-- {
		if next[i]++; next[i] != 0 {
			return next[:i+1]
		}
	}
	return next
}

// kindCodes are the kinds in the keys of the index. The index never outlives the
// process, so they may change.
var kindCodes = map[userlog.Kind]byte{
	userlog.KindDevice: 1, userlog.KindHidden: 2, userlog.KindID: 3, userlog.KindLast: 4, userlog.KindMessage: 5, userlog.KindTask: 6,
	kindEntry: 7, kindPlainTask: 8, kindPlainID: 9,
}

var kindsByCode = func() (list [16]userlog.Kind) {
	for kind, code := range kindCodes {
		list[code] = kind
	}
	return list
}()

// packed marks the kind of a key that is a UUID in 16 bytes instead of 36 letters.
const packed = 0x80

const keyHead = 4 + 16 + 1 // term, user, kind

// key returns the key of a row: term, user, kind, and the key within the kind.
func (t *table) key(id userlog.UserID, kind userlog.Kind, key string) ([]byte, error) {
	code := kindCodes[kind]
	if code == 0 {
		return nil, fmt.Errorf("%w: a row of kind %q", errCorrupt, kind)
	}
	b := append(append(make([]byte, 0, keyHead+len(key)), t.prefix[:]...), id[:]...)
	if kind == userlog.KindID || kind == kindPlainID { // nobody asks for them in order
		if u, err := uuid.Parse(key); err == nil && u.String() == key {
			return append(append(b, code|packed), u[:]...), nil
		}
	}
	return append(append(b, code), key...), nil
}

func splitKey(b []byte) (id userlog.UserID, kind userlog.Kind, key string, err error) {
	if len(b) < keyHead {
		return id, "", "", fmt.Errorf("%w: a key of the index", errCorrupt)
	}
	copy(id[:], b[4:])
	code, rest := b[keyHead-1], b[keyHead:]
	if kind = kindsByCode[code&0xf]; kind == "" {
		return id, "", "", fmt.Errorf("%w: a kind in the index", errCorrupt)
	}
	if code&packed == 0 {
		return id, kind, string(rest), nil
	}
	u, err := uuid.FromBytes(rest)
	if err != nil {
		return id, "", "", fmt.Errorf("%w: an id in the index", errCorrupt)
	}
	return id, kind, u.String(), nil
}

// packRow makes the value of a row: when it goes, the key and the place of its
// content, and its body.
func packRow(r *row) []byte {
	b := make([]byte, 0, len(r.body)+40)
	b = binary.AppendVarint(b, r.expires)
	if x := r.content; x == nil {
		b = append(b, 0)
	} else {
		b = append(append(b, 1), x.key[:]...)
		for _, n := range []int64{int64(x.at.ledger), x.at.entry, int64(x.at.index), int64(x.size)} {
			b = binary.AppendVarint(b, n)
		}
	}
	return append(b, r.body...)
}

// unpackRow makes a row that shares nothing with b.
func unpackRow(b []byte) (*row, error) {
	damaged := fmt.Errorf("%w: a row in the index", errCorrupt)
	number := func() (n int64) {
		n, size := binary.Varint(b)
		if size <= 0 {
			b = nil
			return 0
		}
		b = b[size:]
		return n
	}
	r := &row{expires: number()}
	if len(b) == 0 {
		return nil, damaged
	}
	with := b[0] == 1
	if b = b[1:]; with {
		x := &content{saved: true}
		if len(b) < len(x.key) {
			return nil, damaged
		}
		copy(x.key[:], b)
		b = b[len(x.key):]
		x.at = place{LedgerID(number()), number(), int32(number())}
		x.size = int(number())
		if b == nil {
			return nil, damaged
		}
		r.content = x
	}
	r.body = slices.Clone(b)
	return r, nil
}

// ---- changes

// rowBatch collects changes of rows, which come into the index together.
type rowBatch struct {
	t *table
	b *pebble.Batch
}

func (t *table) batch() *rowBatch { return &rowBatch{t: t, b: t.x.db.NewBatch()} }

func (b *rowBatch) put(id userlog.UserID, kind userlog.Kind, key string, r *row) error {
	k, err := b.t.key(id, kind, key)
	if err != nil {
		return err
	}
	return b.b.Set(k, packRow(r), nil)
}

func (b *rowBatch) remove(id userlog.UserID, kind userlog.Kind, key string) error {
	k, err := b.t.key(id, kind, key)
	if err != nil {
		return err
	}
	return b.b.Delete(k, nil)
}

// removeSpan deletes the rows of a kind with keys from the first up to the last one.
func (b *rowBatch) removeSpan(id userlog.UserID, kind userlog.Kind, first, last string) error {
	from, err := b.t.key(id, kind, first)
	if err != nil {
		return err
	}
	to, err := b.t.key(id, kind, last)
	if err != nil {
		return err
	}
	return b.b.DeleteRange(from, append(to, 0), nil)
}

// removeKind deletes all rows of a kind.
func (b *rowBatch) removeKind(id userlog.UserID, kind userlog.Kind) error {
	from, err := b.t.key(id, kind, "")
	if err != nil {
		return err
	}
	if err := b.b.DeleteRange(from, after(from), nil); err != nil {
		return err
	}
	from[keyHead-1] |= packed
	return b.b.DeleteRange(from, after(from), nil)
}

// commit puts the changes into the index, all or none.
func (b *rowBatch) commit() error {
	if err := errors.Join(b.b.Commit(pebble.NoSync), b.b.Close()); err != nil {
		return fmt.Errorf("index: write: %w", err)
	}
	return nil
}

// cancel throws the changes away.
func (b *rowBatch) cancel() { _ = b.b.Close() }

// ---- reading

// rowView is what the index had at one moment. It must be closed.
type rowView struct {
	t *table
	s *pebble.Snapshot
}

func (t *table) view() (*rowView, error) {
	if !t.x.enter() {
		return nil, ErrClosed
	}
	return &rowView{t: t, s: t.x.db.NewSnapshot()}, nil
}

func (v *rowView) close() {
	_ = v.s.Close() // it only fails if it was closed before
	v.t.x.busy.Done()
}

func (v *rowView) get(id userlog.UserID, kind userlog.Kind, key string) (*row, error) {
	k, err := v.t.key(id, kind, key)
	if err != nil {
		return nil, err
	}
	value, done, err := v.s.Get(k)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("index: read: %w", err)
	}
	r, err := unpackRow(value)
	return r, errors.Join(err, done.Close())
}

// walk calls f for the rows between two keys, in order or from the end, until f does
// not want more.
func (v *rowView) walk(from, to []byte, backward bool, f func(id userlog.UserID, kind userlog.Kind, key string, r *row) (more bool, err error)) (err error) {
	i, err := v.s.NewIter(&pebble.IterOptions{LowerBound: from, UpperBound: to})
	if err != nil {
		return fmt.Errorf("index: read: %w", err)
	}
	defer func() { err = errors.Join(err, i.Close()) }()
	step, ok := i.Next, false
	if backward {
		step, ok = i.Prev, i.Last()
	} else {
		ok = i.First()
	}
	for ; ok; ok = step() {
		id, kind, key, err := splitKey(i.Key())
		if err != nil {
			return err
		}
		value, err := i.ValueAndErr()
		if err != nil {
			return fmt.Errorf("index: read: %w", err)
		}
		r, err := unpackRow(value)
		if err != nil {
			return err
		}
		if more, err := f(id, kind, key, r); err != nil || !more {
			return err
		}
	}
	return i.Error()
}
